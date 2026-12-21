package laravelnats

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"time"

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

// outboxGrace is how old a row must be before the relay publishes it, so
// the relay doesn't race the publish that follows the commit.
const outboxGrace = 10 * time.Second

// outboxBatch is how many rows the relay publishes in each run.
const outboxBatch = 100

// outboxAttempts is how many times the relay tries a row before it reports
// it and deletes it. With the delays of outboxDelay, that takes about 12
// hours.
const outboxAttempts = 20

// outboxDelay is how long the relay waits before it tries a row again
// after its attempts failed. The wait doubles from 20 seconds up to an
// hour.
func outboxDelay(attempts int) time.Duration {
	return min(outboxGrace<<attempts, time.Hour)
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

// outboxRow is a message that waits in the outbox.
type outboxRow struct {
	ID       int64   `db:"id"`
	Subject  string  `db:"subject"`
	MsgID    string  `db:"msg_id"`
	Headers  *string `db:"headers"`
	Data     string  `db:"data"`
	Durable  bool    `db:"durable"`
	Attempts int     `db:"attempts"`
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
	row := outboxRow{Subject: subject, MsgID: id, Data: string(msg.Data), Durable: durable}
	msg.Header.Del(nats.MsgIdHdr)
	if len(msg.Header) > 0 {
		headers, err := json.Marshal(msg.Header)
		if err != nil {
			return fmt.Errorf("laravelnats: encode headers for %s: %w", subject, err)
		}
		row.Headers = new(string(headers))
	}
	now := date.Now(ctx)
	var err error
	row.ID, err = db.Table(outboxTable).InsertGetID(ctx, db.Values{
		"subject":      subject,
		"msg_id":       id,
		"headers":      row.Headers,
		"data":         row.Data,
		"durable":      durable,
		"available_at": now.Add(outboxGrace),
		"created_at":   now,
	})
	if err != nil {
		return fmt.Errorf("laravelnats: write the message to %s to the outbox: %w", subject, err)
	}

	return db.AfterCommit(ctx, func(ctx context.Context) error {
		if err := c.claim(ctx, row); err != nil {
			slog.WarnContext(ctx, "a committed NATS message wasn't published, so the outbox will try again", "subject", subject, "error", err)
		}
		return nil
	})
}

// claim locks row and publishes it, unless a relay has taken it or already
// published it, such as when the transaction took longer than outboxGrace.
func (c *conn) claim(ctx context.Context, row outboxRow) error {
	return db.Transaction(ctx, func(ctx context.Context) error {
		rows, err := db.Table(outboxTable).Select("id").Where("id", "=", row.ID).SkipLocked().Get[outboxRow](ctx)
		if err != nil || len(rows) == 0 {
			return err
		}
		return c.flush(ctx, row)
	})
}

// flush publishes row and deletes it. A row that is larger than the
// server allows, has a subject that no message can have, or has headers
// that don't decode can never publish, and neither can a row that a
// stream rejects with [ErrConflict], so flush reports it and deletes it.
func (c *conn) flush(ctx context.Context, row outboxRow) error {
	msg := nats.NewMsg(row.Subject)
	msg.Data = []byte(row.Data)
	if row.Headers != nil {
		if err := json.Unmarshal([]byte(*row.Headers), &msg.Header); err != nil {
			laravel.Report(ctx, fmt.Errorf("laravelnats: drop the outbox message %d to %s, whose headers don't decode: %w", row.ID, row.Subject, err))
			return deleteOutboxRow(ctx, row.ID)
		}
	}
	msg.Header.Set(nats.MsgIdHdr, row.MsgID)
	_, err := c.send(ctx, msg, row.Durable)
	if err == nil && !row.Durable {
		// A core publish only buffers the message, so the row stays until
		// the server has read it.
		nc, _ := c.get()
		err = nc.Flush()
	}
	if errors.Is(err, nats.ErrMaxPayload) || errors.Is(err, nats.ErrBadSubject) || errors.Is(err, ErrConflict) {
		laravel.Report(ctx, fmt.Errorf("laravelnats: drop the outbox message %d to %s, which can never publish: %w", row.ID, row.Subject, err))
	} else if err != nil {
		return err
	}
	return deleteOutboxRow(ctx, row.ID)
}

func deleteOutboxRow(ctx context.Context, id int64) error {
	if _, err := db.Table(outboxTable).Where("id", "=", id).Delete(ctx); err != nil {
		return fmt.Errorf("laravelnats: delete the outbox message %d: %w", id, err)
	}

	return nil
}

// relay publishes the rows that are due, such as the rows of a process
// that crashed between the commit and the publish. It locks the rows it
// takes, so processes that relay at once take different rows. A row that
// fails waits longer before each next attempt, and the relay goes on to
// the rows behind it. It stops early only when NATS itself is unreachable.
// It keeps the deletes of the rows it published.
func (c *conn) relay(ctx context.Context) error {
	nc, err := c.get()
	if err != nil {
		return err
	}
	var failed []error
	err = db.Transaction(ctx, func(ctx context.Context) error {
		rows, err := db.Table(outboxTable).
			Select("id", "subject", "msg_id", "headers", "data", "durable", "attempts").
			Where("available_at", "<=", date.Now(ctx)).
			OrderBy("id").
			Limit(outboxBatch).
			SkipLocked().
			Get[outboxRow](ctx)
		if err != nil {
			return fmt.Errorf("laravelnats: read the outbox: %w", err)
		}
		for _, row := range rows {
			err := c.flush(ctx, row)
			if err == nil {
				continue
			}
			failed = append(failed, fmt.Errorf("laravelnats: publish the outbox message %d to %s: %w", row.ID, row.Subject, err))
			// The rows behind would fail the same way, and this row isn't
			// at fault, so it keeps its attempts.
			if !nc.IsConnected() {
				break
			}
			if err := c.retryLater(ctx, row, err); err != nil {
				return err
			}
		}
		return nil
	})

	return errors.Join(append(failed, err)...)
}

// retryLater counts the failed attempt of row, which failed with cause, and
// delays its next attempt. After outboxAttempts, it reports the row and
// deletes it.
func (c *conn) retryLater(ctx context.Context, row outboxRow, cause error) error {
	query := db.Table(outboxTable).Where("id", "=", row.ID)
	attempts := row.Attempts + 1
	if attempts >= outboxAttempts {
		laravel.Report(ctx, fmt.Errorf("laravelnats: drop the outbox message %d to %s after %d attempts: %w", row.ID, row.Subject, attempts, cause))
		if _, err := query.Delete(ctx); err != nil {
			return fmt.Errorf("laravelnats: delete the outbox message %d: %w", row.ID, err)
		}
		return nil
	}
	_, err := query.Update(ctx, db.Values{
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
		Every:       outboxGrace,
		Jitter:      outboxGrace / 5,
		Immediately: true,
		Run:         c.relay,
	}
}
