package laravelnats

import (
	"context"
	"errors"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	laravel "go.laravel.com"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/event"
	"go.laravel.com/laraveltest"
)

// A committed event reaches NATS even when NATS is down at the commit, and
// a rolled back one never does.
func TestTheOutboxPublishesCommittedEventsOnly(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install(publishInTests)},
		Drivers:  []db.Driver{sqlite.Driver},
	}, laraveltest.Env(map[string]string{
		"NATS_URL":     "nats://127.0.0.1:" + strconv.Itoa(port),
		"NATS_OUTBOX":  "true",
		"DATABASE_URL": "sqlite::memory:",
	}), laraveltest.RefreshDatabase)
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
