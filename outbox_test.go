package laravelnats

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	laravel "go.laravel.com"
	"go.laravel.com/db"
	"go.laravel.com/db/postgres"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/event"
	"go.laravel.com/laraveltest"
)

// postgresURL is the PostgreSQL database that the outbox tests use as well
// as SQLite, from LARAVEL_NATS_TEST_POSTGRES_URL.
var postgresURL = os.Getenv("LARAVEL_NATS_TEST_POSTGRES_URL")

// outboxApp returns an application with the outbox on, that connects to
// NATS at natsURL and to the database at databaseURL.
func outboxApp(t *testing.T, natsURL, databaseURL string, options ...laraveltest.Option) *laraveltest.Client {
	t.Helper()

	return laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install(publishInTests)},
		Drivers:  []db.Driver{sqlite.Driver, postgres.Driver},
	}, append([]laraveltest.Option{laraveltest.Env(map[string]string{
		"NATS_URL":     natsURL,
		"NATS_OUTBOX":  "true",
		"DATABASE_URL": databaseURL,
	})}, options...)...)
}

// A committed event reaches NATS even when NATS is down at the commit, and
// a rolled back one never does.
func TestTheOutboxPublishesCommittedEventsOnly(t *testing.T) {
	for name, databaseURL := range map[string]string{"sqlite": "sqlite::memory:", "postgres": postgresURL} {
		t.Run(name, func(t *testing.T) {
			if databaseURL == "" {
				t.Skip("LARAVEL_NATS_TEST_POSTGRES_URL isn't set")
			}
			testCommittedEventsOnly(t, databaseURL)
		})
	}
}

func testCommittedEventsOnly(t *testing.T, databaseURL string) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	client := outboxApp(t, "nats://127.0.0.1:"+strconv.Itoa(port), databaseURL, laraveltest.RefreshDatabase)
	ctx := client.Context()
	order := func(id int64, commit bool) {
		t.Helper()
		err := db.Transaction(ctx, func(ctx context.Context) error {
			if err := event.Dispatch(ctx, orderCreated{OrderID: id}); err != nil {
				return err
			}
			if !commit {
				return errors.New("rolled back")
			}
			return nil
		})
		if commit && err != nil {
			t.Fatal(err)
		}
	}
	rows := func() int {
		t.Helper()
		n, err := db.Table(outboxTable).Count(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	order(1, true)
	order(2, false)
	if n := rows(); n != 1 {
		t.Fatalf("the outbox has %d rows while NATS is down, want only the committed order", n)
	}

	s := runServer(t, func(o *server.Options) { o.Port = port })
	got := subscribe(t, s, "orders.created")
	if err := client.Tick("laravelnats:outbox"); err != nil {
		t.Fatal(err)
	}
	if n := rows(); n != 1 {
		t.Errorf("the relay published a row that is newer than %v, want it left for the publish after the commit", outboxGrace)
	}
	client.Travel(outboxGrace + time.Second)
	if err := client.Tick("laravelnats:outbox"); err != nil {
		t.Fatal(err)
	}
	order(3, true)

	for _, want := range []string{"order-created-1", "order-created-3"} {
		select {
		case msg := <-got:
			if id := msg.Header.Get(nats.MsgIdHdr); id != want {
				t.Errorf("got the message %s, want %s", id, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("didn't get %s", want)
		}
	}
	select {
	case msg := <-got:
		t.Errorf("got the extra message %s, want none for the rolled back order", msg.Header.Get(nats.MsgIdHdr))
	case <-time.After(100 * time.Millisecond):
	}
	if n := rows(); n != 0 {
		t.Errorf("the outbox has %d rows after every message was published, want 0", n)
	}
}

// Two processes that relay at once publish each row once, because each
// locks the rows it takes.
func TestRelaysAtOncePublishEachRowOnce(t *testing.T) {
	if postgresURL == "" {
		t.Skip("LARAVEL_NATS_TEST_POSTGRES_URL isn't set")
	}
	s := runServer(t)
	first := outboxApp(t, s.ClientURL(), postgresURL)
	second := outboxApp(t, s.ClientURL(), postgresURL)
	first.Command("migrate").AssertSuccessful()
	ctx := first.Context()
	if _, err := db.Table(outboxTable).Delete(ctx); err != nil {
		t.Fatal(err)
	}
	const total = 2 * outboxBatch
	rows := make([]db.Values, total)
	for i := range rows {
		rows[i] = db.Values{
			"subject":    "orders.created",
			"msg_id":     strconv.Itoa(i),
			"data":       "{}",
			"created_at": time.Now().Add(-time.Minute),
		}
	}
	if err := db.Table(outboxTable).Insert(ctx, rows...); err != nil {
		t.Fatal(err)
	}
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	got := make(chan *nats.Msg, 2*total)
	if _, err := nc.ChanSubscribe("orders.created", got); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}

	errs := make(chan error, 2)
	for _, client := range []*laraveltest.Client{first, second} {
		go func() { errs <- client.Tick("laravelnats:outbox") }()
	}
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}

	seen := map[string]int{}
	for done := false; !done; {
		select {
		case msg := <-got:
			seen[msg.Header.Get(nats.MsgIdHdr)]++
		case <-time.After(500 * time.Millisecond):
			done = true
		}
	}
	for id, n := range seen {
		if n > 1 {
			t.Errorf("the message %s was published %d times, want once", id, n)
		}
	}
	if len(seen) != total {
		t.Errorf("got %d different messages, want %d", len(seen), total)
	}
}
