package laravelnats

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"

	laravel "go.laravel.com"
	"go.laravel.com/date"
	"go.laravel.com/db"
	"go.laravel.com/schema"
)

// outboxTable is the table that keeps the messages of committed
// transactions until they are published.
const outboxTable = "nats_outbox"

const outboxInterval = 10 * time.Second
const outboxLease = time.Minute

// Bound the errors retained while draining a large backlog.
const outboxBatch = 100

// outboxAttempts is how many times the relay tries a row before it reports
// it and deletes it. With the delays of outboxDelay, that takes about 12
// hours.
const outboxAttempts = 20

// outboxDelay is how long the relay waits before it tries a row again
// after its attempts failed. The wait doubles from 20 seconds up to an
// hour.
func outboxDelay(attempts int) time.Duration {
	return min(outboxInterval<<attempts, time.Hour)
}

// outboxMigration creates the outbox table.
var outboxMigration = db.Migration{
	Name: "2026_12_15_000000_create_nats_outbox_table",
	Run: func(ctx context.Context) error {
		return schema.Create(ctx, outboxTable, func(table *schema.Blueprint) {
			table.ID()
			// A subject or a MessageID may be longer than a string column.
			table.Text("subject")
			table.Text("msg_id")
			table.LongText("data")
			table.Boolean("durable").Default(false)
			table.Integer("attempts").Default(0)
			table.Timestamp("available_at").Index()
			table.Timestamp("created_at")
		})
	},
}

var outboxHeadersMigration = db.Migration{
	Name: "2026_12_20_000000_add_headers_to_nats_outbox_table",
	Run: func(ctx context.Context) error {
		return schema.Alter(ctx, outboxTable, func(table *schema.Blueprint) {
			table.LongText("headers").Nullable()
		})
	},
}

var outboxBase64Migration = db.Migration{
	Name: "2026_12_23_000000_add_base64_to_nats_outbox_table",
	Run: func(ctx context.Context) error {
		return schema.Alter(ctx, outboxTable, func(table *schema.Blueprint) {
			table.Boolean("base64").Default(false)
		})
	},
}

// outboxRow is a message that waits in the outbox.
type outboxRow struct {
	ID            int64   `db:"id"`
	Subject       string  `db:"subject"`
	MsgID         string  `db:"msg_id"`
	Headers       *string `db:"headers"`
	Data          string  `db:"data"`
	Base64        bool    `db:"base64"`
	Durable       bool    `db:"durable"`
	Attempts      int     `db:"attempts"`
	reservedUntil time.Time
}

// store writes the message to the outbox in ctx's transaction, and
// publishes it once the transaction commits. When that publish fails, the
// row stays, and the relay publishes it later. A message without an ID gets
// one, so a stream drops the copy that a repeated publish sends. The row
// keeps durable, so the relay publishes it the way it was asked.
func (c *conn) store(ctx context.Context, msg *nats.Msg, durable bool) error {
	subject := msg.Subject
	if err := checkSubject(subject); err != nil {
		return err
	}
	id := msg.Header.Get(nats.MsgIdHdr)
	if id == "" {
		id = nuid.Next()
	}
	var headers *string
	msg.Header.Del(nats.MsgIdHdr)
	if len(msg.Header) > 0 {
		encoded, err := json.Marshal(msg.Header)
		if err != nil {
			return fmt.Errorf("laravelnats: encode headers for %s: %w", subject, err)
		}
		headers = new(string(encoded))
	}
	// A text column can't hold every body of a [Raw]: Postgres and MySQL
	// refuse invalid UTF-8, and Postgres refuses a zero byte too.
	data := string(msg.Data)
	binary := !utf8.ValidString(data) || strings.ContainsRune(data, 0)
	if binary {
		data = base64.StdEncoding.EncodeToString(msg.Data)
	}
	now := date.Now(ctx)
	err := db.Table(outboxTable).Insert(ctx, db.Values{
		"subject":      subject,
		"msg_id":       id,
		"headers":      headers,
		"data":         data,
		"base64":       binary,
		"durable":      durable,
		"available_at": now.Truncate(time.Second),
		"created_at":   now,
	})
	if err != nil {
		return fmt.Errorf("laravelnats: write the message to %s to the outbox: %w", subject, err)
	}

	return db.AfterCommit(ctx, func(ctx context.Context) error {
		wake := func() { laravel.Background(db.Concurrent(ctx), c.relay) }
		if c.startRelay(wake) {
			wake()
		}
		return nil
	})
}

// A commit can arrive after the running relay's last query but before it exits.
func (c *conn) startRelay(wake func()) bool {
	c.outboxMu.Lock()
	defer c.outboxMu.Unlock()
	if c.relaying {
		if wake != nil {
			c.relayPending = wake
		}
		return false
	}
	c.relaying = true
	return true
}

// Reserve only the next message. The transaction releases its locks before
// the network call, and a crash leaves the row eligible after the lease.
func reserveOutboxRow(ctx context.Context, due time.Time) (*outboxRow, error) {
	var row *outboxRow
	err := db.Transaction(ctx, func(ctx context.Context) error {
		rows, err := db.Table(outboxTable).
			Select("id", "subject", "msg_id", "headers", "data", "base64", "durable", "attempts").
			Where("available_at", "<=", due).OrderBy("id").Limit(1).
			SkipLocked().Get[outboxRow](ctx)
		if err != nil || len(rows) == 0 {
			return err
		}
		row = &rows[0]
		row.reservedUntil = date.Now(ctx).Add(outboxLease).Truncate(time.Second)
		_, err = db.Table(outboxTable).Where("id", "=", row.ID).Update(ctx, db.Values{"available_at": row.reservedUntil})
		return err
	})
	return row, err
}

// A late publisher must not delete or reschedule a newer reservation.
func (row outboxRow) reservation() *db.Query {
	return db.Table(outboxTable).Where("id", "=", row.ID).Where("available_at", "=", row.reservedUntil)
}

// Only retryable publish failures count against the message's retry budget.
// Report permanent rejections and let the caller remove the row.
func (c *conn) flush(ctx context.Context, row outboxRow) error {
	msg := nats.NewMsg(row.Subject)
	msg.Data = []byte(row.Data)
	if row.Base64 {
		data, err := base64.StdEncoding.DecodeString(row.Data)
		if err != nil {
			laravel.Report(ctx, fmt.Errorf("laravelnats: drop the outbox message %d to %s, whose data doesn't decode: %w", row.ID, row.Subject, err))
			return nil
		}
		msg.Data = data
	}
	if row.Headers != nil {
		if err := json.Unmarshal([]byte(*row.Headers), &msg.Header); err != nil {
			laravel.Report(ctx, fmt.Errorf("laravelnats: drop the outbox message %d to %s, whose headers don't decode: %w", row.ID, row.Subject, err))
			return nil
		}
	}
	msg.Header.Set(nats.MsgIdHdr, row.MsgID)
	publish, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	_, err := c.send(publish, msg, row.Durable)
	if err == nil && !row.Durable {
		// A core publish only buffers the message, so the row stays until
		// the server has read it.
		nc, _ := c.get()
		err = nc.FlushWithContext(publish)
	}
	if errors.Is(err, nats.ErrMaxPayload) || errors.Is(err, nats.ErrBadSubject) || errors.Is(err, ErrConflict) {
		laravel.Report(ctx, fmt.Errorf("laravelnats: drop the outbox message %d to %s, which can never publish: %w", row.ID, row.Subject, err))
		return nil
	}
	return err
}

func (row outboxRow) remove(ctx context.Context) error {
	if _, err := row.reservation().Delete(ctx); err != nil {
		return fmt.Errorf("laravelnats: delete the outbox message %d: %w", row.ID, err)
	}

	return nil
}

// Commits and ticks share one drain. Combine overlapping wakeups into one
// more pass, even if the last query just found the table empty.
func (c *conn) relay(ctx context.Context) error {
	defer func() {
		c.outboxMu.Lock()
		wake := c.relayPending
		c.relaying = wake != nil
		c.relayPending = nil
		c.outboxMu.Unlock()
		if wake != nil {
			wake()
		}
	}()
	nc, err := c.get()
	if err != nil {
		return err
	}
	// A one-off command has no next tick. Drain all due rows, including
	// those behind failed publishes, without chasing new arrivals.
	due := date.Now(ctx)
	var failed []error
	for {
		if !nc.IsConnected() {
			return errors.Join(append(failed, nats.ErrDisconnected)...)
		}
		row, err := reserveOutboxRow(ctx, due)
		if err != nil {
			return errors.Join(append(failed, fmt.Errorf("laravelnats: reserve outbox message: %w", err))...)
		}
		if row == nil {
			return errors.Join(failed...)
		}
		if err := c.flush(ctx, *row); err != nil {
			if len(failed) == outboxBatch {
				laravel.Report(ctx, errors.Join(failed...))
				failed = failed[:0]
			}
			failed = append(failed, fmt.Errorf("laravelnats: publish the outbox message %d to %s: %w", row.ID, row.Subject, err))
			if !nc.IsConnected() || ctx.Err() != nil {
				return errors.Join(failed...)
			}
			if err := c.retryLater(ctx, *row, err); err != nil {
				return errors.Join(append(failed, err)...)
			}
		} else if err := row.remove(ctx); err != nil {
			return errors.Join(append(failed, err)...)
		}
	}
}

// retryLater counts the failed attempt of row, which failed with cause, and
// delays its next attempt. After outboxAttempts, it reports the row and
// deletes it.
func (c *conn) retryLater(ctx context.Context, row outboxRow, cause error) error {
	attempts := row.Attempts + 1
	if attempts >= outboxAttempts {
		laravel.Report(ctx, fmt.Errorf("laravelnats: drop the outbox message %d to %s after %d attempts: %w", row.ID, row.Subject, attempts, cause))
		return row.remove(ctx)
	}
	_, err := row.reservation().Update(ctx, db.Values{
		"attempts":     attempts,
		"available_at": date.Now(ctx).Add(outboxDelay(attempts)),
	})
	if err != nil {
		return fmt.Errorf("laravelnats: delay the outbox message %d: %w", row.ID, err)
	}

	return nil
}

// outboxTick runs the relay in each process that runs ticks.
func (c *conn) outboxTick() laravel.Tick {
	return laravel.Tick{
		Name:        "laravelnats:outbox",
		Every:       outboxInterval,
		Jitter:      outboxInterval / 5,
		Immediately: true,
		Run: func(ctx context.Context) error {
			if c.startRelay(nil) {
				return c.relay(ctx)
			}
			return nil
		},
	}
}
