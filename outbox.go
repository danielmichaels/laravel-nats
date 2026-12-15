package laravelnats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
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

// outboxMigration creates the outbox table.
var outboxMigration = db.Migration{
	Name: "2026_12_15_000000_create_nats_outbox_table",
	Run: func(ctx context.Context) error {
		return schema.Create(ctx, outboxTable, func(table *schema.Blueprint) {
			table.ID()
			// A subject or a PublishID may be longer than a string column.
			table.Text("subject")
			table.Text("msg_id")
			table.LongText("data")
			table.Boolean("durable").Default(false)
			table.Timestamp("created_at")
		})
	},
}

// outboxRow is a message that waits in the outbox.
type outboxRow struct {
	ID      int64  `db:"id"`
	Subject string `db:"subject"`
	MsgID   string `db:"msg_id"`
	Data    string `db:"data"`
	Durable bool   `db:"durable"`
}

// store writes the message to the outbox in ctx's transaction, and
// publishes it once the transaction commits. When that publish fails, the
// row stays, and the relay publishes it later. A message without an ID gets
// one, so a stream drops the copy that a repeated publish sends. The row
// keeps durable, so the relay publishes it the way it was asked.
func (c *conn) store(ctx context.Context, subject, id string, data []byte, durable bool) error {
	if err := checkSubject(subject); err != nil {
		return err
	}
	if id == "" {
		id = nuid.Next()
	}
	row := outboxRow{Subject: subject, MsgID: id, Data: string(data), Durable: durable}
	var err error
	row.ID, err = db.Table(outboxTable).InsertGetID(ctx, db.Values{
		"subject":    subject,
		"msg_id":     id,
		"data":       row.Data,
		"durable":    durable,
		"created_at": date.Now(ctx),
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
// server allows, or has a subject that no message can have, can never
// publish, so flush reports it and deletes it.
func (c *conn) flush(ctx context.Context, row outboxRow) error {
	err := c.send(ctx, row.Subject, row.MsgID, []byte(row.Data), row.Durable)
	if err == nil && !row.Durable {
		// A core publish only buffers the message, so the row stays until
		// the server has read it.
		nc, _ := c.get()
		err = nc.Flush()
	}
	if errors.Is(err, nats.ErrMaxPayload) || errors.Is(err, nats.ErrBadSubject) {
		laravel.Report(ctx, fmt.Errorf("laravelnats: drop the outbox message %d to %s, which can never publish: %w", row.ID, row.Subject, err))
	} else if err != nil {
		return err
	}
	if _, err := db.Table(outboxTable).Where("id", "=", row.ID).Delete(ctx); err != nil {
		return fmt.Errorf("laravelnats: delete the published outbox message %d: %w", row.ID, err)
	}

	return nil
}

// relay publishes the rows that are older than outboxGrace, such as the
// rows of a process that crashed between the commit and the publish. It
// locks the rows it takes, so processes that relay at once take different
// rows. A row that fails stays for the next run, and the relay goes on to
// the rows behind it, unless NATS can't take messages now. It keeps the
// deletes of the rows it published.
func (c *conn) relay(ctx context.Context) error {
	var failed []error
	err := db.Transaction(ctx, func(ctx context.Context) error {
		rows, err := db.Table(outboxTable).
			Select("id", "subject", "msg_id", "data", "durable").
			Where("created_at", "<", date.Now(ctx).Add(-outboxGrace)).
			OrderBy("id").
			Limit(outboxBatch).
			SkipLocked().
			Get[outboxRow](ctx)
		if err != nil {
			return fmt.Errorf("laravelnats: read the outbox: %w", err)
		}
		for _, row := range rows {
			if err := c.flush(ctx, row); err != nil {
				failed = append(failed, fmt.Errorf("laravelnats: publish the outbox message %d to %s: %w", row.ID, row.Subject, err))
				if unreachable(err) {
					break
				}
			}
		}
		return nil
	})

	return errors.Join(append(failed, err)...)
}

// unreachable reports whether err means that NATS, or the stream that
// stores a subject, can't take messages now, so the rows behind the one
// that failed would fail the same way.
func unreachable(err error) bool {
	return errors.Is(err, nats.ErrNoServers) || errors.Is(err, nats.ErrConnectionClosed) ||
		errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, jetstream.ErrNoStreamResponse)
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
