package laravelnats

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	laravel "go.laravel.com"
	"go.laravel.com/db"
	"go.laravel.com/db/mysql"
	"go.laravel.com/db/postgres"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/event"
	"go.laravel.com/laraveltest"
)

// servers are the database servers that the outbox tests use as well as
// SQLite. A test skips a server whose variable isn't set.
var servers = []struct{ name, variable string }{
	{"postgres", "LARAVEL_NATS_TEST_POSTGRES_URL"},
	{"mysql", "LARAVEL_NATS_TEST_MYSQL_URL"},
	{"mariadb", "LARAVEL_NATS_TEST_MARIADB_URL"},
}

// eachServer runs test once for each database server in servers.
func eachServer(t *testing.T, test func(t *testing.T, databaseURL string)) {
	for _, server := range servers {
		t.Run(server.name, func(t *testing.T) {
			databaseURL := os.Getenv(server.variable)
			if databaseURL == "" {
				t.Skip(server.variable + " isn't set")
			}
			test(t, databaseURL)
		})
	}
}

// outboxApp returns an application with the outbox on, that connects to
// NATS at natsURL and to the database at databaseURL.
func outboxApp(t *testing.T, natsURL, databaseURL string, options ...laraveltest.Option) *laraveltest.Client {
	t.Helper()

	return laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install(publishInTests)},
		Drivers:  []db.Driver{sqlite.Driver, postgres.Driver, mysql.Driver},
	}, append([]laraveltest.Option{laraveltest.Env(map[string]string{
		"NATS_URL":     natsURL,
		"NATS_OUTBOX":  "true",
		"DATABASE_URL": databaseURL,
	})}, options...)...)
}

func waitForRelay(t *testing.T, ctx context.Context) {
	t.Helper()
	c := laravel.ServicesOf[*conn](ctx)
	waitFor(t, func() bool {
		c.outboxMu.Lock()
		defer c.outboxMu.Unlock()
		return !c.relaying
	})
}

// A committed event reaches NATS even when NATS is down at the commit, and
// a rolled back one never does.
func TestTheOutboxPublishesCommittedEventsOnly(t *testing.T) {
	t.Run("sqlite", func(t *testing.T) { testCommittedEventsOnly(t, "sqlite::memory:") })
	eachServer(t, testCommittedEventsOnly)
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
	waitForRelay(t, ctx)
	order(2, false)
	if n := rows(); n != 1 {
		t.Fatalf("the outbox has %d rows while NATS is down, want only the committed order", n)
	}

	s := runServer(t, func(o *server.Options) { o.Port = port })
	got := subscribe(t, s, "orders.created")
	if err := client.Tick("laravelnats:outbox"); err != nil {
		t.Fatal(err)
	}
	order(3, true)
	waitForRelay(t, ctx)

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

func TestOutboxReleasesTheDatabaseBeforeWaitingForAnAck(t *testing.T) {
	s := runServer(t)
	url := "sqlite://" + filepath.Join(t.TempDir(), "app.sqlite")
	app := outboxApp(t, s.ClientURL(), url)
	app.Command("migrate").AssertSuccessful()
	other := outboxApp(t, s.ClientURL(), url)
	ctx := app.Context()
	got := subscribe(t, s, "orders.paid")
	if err := db.Transaction(ctx, func(ctx context.Context) error {
		return PublishDurable(ctx, "orders.paid", 42, WithMessageID("paid-42"))
	}); err != nil {
		t.Fatal(err)
	}

	// No stream answers. Hold the acknowledgement while another writer
	// commits and a second process looks for abandoned messages.
	var first *nats.Msg
	select {
	case first = <-got:
	case <-time.After(5 * time.Second):
		t.Fatal("no publish after commit")
	}
	if err := db.Table(outboxTable).Insert(other.Context(), outboxRowValues("audit.login", "audit", "{}", false)); err != nil {
		t.Fatal(err)
	}
	if err := other.Tick("laravelnats:outbox"); err != nil {
		t.Fatal(err)
	}
	if n, err := db.Table(outboxTable).Where("attempts", "=", 0).Count(ctx); err != nil || n != 1 {
		t.Fatalf("want just the in-flight message, got %d rows: %v", n, err)
	}
	other.Travel(outboxLease + time.Second)
	retried := make(chan error, 1)
	go func() { retried <- other.Tick("laravelnats:outbox") }()
	select {
	case retry := <-got:
		if err := retry.Respond([]byte(`{"error":{"code":503,"description":"unavailable"}}`)); err != nil {
			t.Fatal(err)
		}
	case err := <-retried:
		t.Fatalf("expired reservation not retried: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("no retry after reservation expired")
	}
	if err := <-retried; err == nil {
		t.Fatal("expected a failed retry")
	}
	if err := first.Respond([]byte(`{"stream":"ORDERS","seq":1}`)); err != nil {
		t.Fatal(err)
	}
	waitForRelay(t, ctx)
	if n, err := db.Table(outboxTable).Where("attempts", "=", 1).Count(ctx); err != nil || n != 1 {
		t.Fatalf("late ack changed the new reservation: %d rows, %v", n, err)
	}
}

// Two processes that relay at once reserve different rows.
func TestRelaysAtOncePublishEachRowOnce(t *testing.T) {
	t.Run("sqlite", func(t *testing.T) { testRelaysAtOnce(t, "sqlite://"+filepath.Join(t.TempDir(), "app.sqlite")) })
	eachServer(t, testRelaysAtOnce)
}

func testRelaysAtOnce(t *testing.T, databaseURL string) {
	s := runServer(t)
	first := outboxApp(t, s.ClientURL(), databaseURL)
	second := outboxApp(t, s.ClientURL(), databaseURL)
	first.Command("migrate").AssertSuccessful()
	ctx := first.Context()
	if _, err := db.Table(outboxTable).Delete(ctx); err != nil {
		t.Fatal(err)
	}
	const total = 2*outboxBatch + 1
	rows := make([]db.Values, total)
	for i := range rows {
		rows[i] = db.Values{
			"subject":      "orders.created",
			"msg_id":       strconv.Itoa(i),
			"data":         "{}",
			"available_at": time.Now().Add(-time.Minute),
			"created_at":   time.Now().Add(-time.Minute),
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

func TestOutboxPreservesHeadersThroughCommitAndRetry(t *testing.T) {
	s := runServer(t)
	client := outboxApp(t, s.ClientURL(), "sqlite::memory:", laraveltest.RefreshDatabase)
	ctx := client.Context()
	got := subscribe(t, s, "orders.created")
	if err := db.Transaction(ctx, func(ctx context.Context) error {
		return Publish(ctx, "orders.created", 1, WithHeader("X-Trace", "core"))
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-got:
		if msg.Header.Get("X-Trace") != "core" || msg.Header.Get(nats.MsgIdHdr) == "" {
			t.Fatalf("missing trace or generated ID: %v", msg.Header)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no message after commit")
	}
	waitForRelay(t, ctx)
	if err := db.Transaction(ctx, func(ctx context.Context) error {
		for _, opt := range []PublishDurableOption{
			WithExpectLastSequence(0), WithExpectLastSequencePerSubject(0),
			WithExpectLastSequenceForSubject(0, "orders.created"), WithExpectLastMsgID("previous"),
			WithAck(new(jetstream.PubAck)),
		} {
			if err := PublishDurable(ctx, "orders.paid", 1, opt); !errors.Is(err, nats.ErrInvalidArg) {
				t.Errorf("outbox expectation returned %v, want invalid argument", err)
			}
		}
		return PublishDurable(ctx, "orders.paid", 2,
			WithHeaders(nats.Header{"X-Trace": {"retry"}}), WithMessageID("paid-2"), WithExpectStream("ORDERS"))
	}); err != nil {
		t.Fatal(err)
	}
	waitForRelay(t, ctx)
	nc, err := Connection(ctx)
	if err != nil {
		t.Fatal(err)
	}
	js, _ := jetstream.New(nc)
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.paid"}})
	if err != nil {
		t.Fatal(err)
	}
	client.Travel(outboxDelay(1) + time.Second)
	if err := client.Tick("laravelnats:outbox"); err != nil {
		t.Fatal(err)
	}
	msg, err := stream.GetMsg(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Header.Get("X-Trace") != "retry" || msg.Header.Get(nats.MsgIdHdr) != "paid-2" || string(msg.Data) != "2" {
		t.Fatalf("unexpected replay: %s, %v", msg.Data, msg.Header)
	}
}

// A row that can never publish doesn't hold back the rows behind it.
func TestTheRelayMovesPastARowThatCantPublish(t *testing.T) {
	s := runServer(t)
	client := outboxApp(t, s.ClientURL(), "sqlite::memory:", laraveltest.RefreshDatabase)
	ctx := client.Context()
	got := subscribe(t, s, "orders.created")
	if err := db.Table(outboxTable).Insert(ctx, outboxRowValues("orders bad", "bad", "{}", false), outboxRowValues("orders.created", "good", "{}", false)); err != nil {
		t.Fatal(err)
	}

	_ = client.Tick("laravelnats:outbox")
	select {
	case msg := <-got:
		if id := msg.Header.Get(nats.MsgIdHdr); id != "good" {
			t.Errorf("got the message %s, want good", id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the row behind the bad one wasn't published")
	}
	if n, err := db.Table(outboxTable).Count(ctx); err != nil || n != 0 {
		t.Errorf("the outbox has %d rows (%v), want 0, because a bad subject can never publish", n, err)
	}
	err := db.Transaction(ctx, func(ctx context.Context) error { return Publish(ctx, "orders bad", order{N: 1}) })
	if !errors.Is(err, nats.ErrBadSubject) {
		t.Errorf("a publish to a bad subject in a transaction returned %v, want nats.ErrBadSubject", err)
	}
}

// Another process can publish the row before the commit callback runs.
func TestARowIsPublishedOnceWhenARelayTakesItAfterTheCommit(t *testing.T) {
	t.Run("sqlite", func(t *testing.T) {
		testRelayAfterCommit(t, "sqlite://"+filepath.Join(t.TempDir(), "app.sqlite"))
	})
	eachServer(t, testRelayAfterCommit)
}

func testRelayAfterCommit(t *testing.T, databaseURL string) {
	s := runServer(t)
	app := outboxApp(t, s.ClientURL(), databaseURL)
	relay := outboxApp(t, s.ClientURL(), databaseURL)
	app.Command("migrate").AssertSuccessful()
	ctx := app.Context()
	if _, err := db.Table(outboxTable).Delete(ctx); err != nil {
		t.Fatal(err)
	}
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	got := make(chan *nats.Msg, 8)
	if _, err := nc.ChanSubscribe("orders.created", got); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}

	err = db.Transaction(ctx, func(ctx context.Context) error {
		if err := db.AfterCommit(ctx, func(context.Context) error { return relay.Tick("laravelnats:outbox") }); err != nil {
			return err
		}
		return event.Dispatch(ctx, orderCreated{OrderID: 1})
	})
	if err != nil {
		t.Fatal(err)
	}

	waitForRelay(t, ctx)
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	if n := len(got); n != 1 {
		t.Errorf("the message was published %d times, want once", n)
	}
}

// The caller gets an error for a transaction that the database committed, and
// the relay still publishes its message.
func TestTheOutboxPublishesWhenTheCommitReplyIsLost(t *testing.T) {
	eachServer(t, func(t *testing.T, databaseURL string) {
		s := runServer(t)
		direct := outboxApp(t, s.ClientURL(), databaseURL)
		direct.Command("migrate").AssertSuccessful()
		if _, err := db.Table(outboxTable).Delete(direct.Context()); err != nil {
			t.Fatal(err)
		}
		app := outboxApp(t, s.ClientURL(), loseFirstCommitReply(t, databaseURL))
		got := subscribe(t, s, "orders.created")

		err := db.Transaction(app.Context(), func(ctx context.Context) error {
			return event.Dispatch(ctx, orderCreated{OrderID: 1})
		})
		if err == nil {
			t.Fatal("the transaction returned no error, want one for the lost commit reply")
		}
		if n, err := db.Table(outboxTable).Count(direct.Context()); err != nil || n != 1 {
			t.Fatalf("the outbox has %d rows (%v) after the transaction returned an error, want the committed one", n, err)
		}

		if err := app.Tick("laravelnats:outbox"); err != nil {
			t.Fatal(err)
		}
		select {
		case msg := <-got:
			if id := msg.Header.Get(nats.MsgIdHdr); id != "order-created-1" {
				t.Errorf("got the message %s, want order-created-1", id)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the committed message wasn't published")
		}
		select {
		case <-got:
			t.Error("the message was published twice, want once")
		case <-time.After(100 * time.Millisecond):
		}
		if n, err := db.Table(outboxTable).Count(direct.Context()); err != nil || n != 0 {
			t.Errorf("the outbox has %d rows (%v) after the publish, want 0", n, err)
		}
	})
}

// loseFirstCommitReply returns the URL of a proxy to the database. The proxy
// waits for the reply to the first COMMIT, and then drops the client's
// connection instead of passing the reply on.
func loseFirstCommitReply(t *testing.T, databaseURL string) string {
	t.Helper()
	u, err := url.Parse(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	target := u.Host
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	u.Host = l.Addr().String()

	var lost atomic.Bool
	go func() {
		for {
			client, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer client.Close()
				database, err := net.Dial("tcp", target)
				if err != nil {
					return
				}
				defer database.Close()
				var losing atomic.Bool
				go func() {
					defer database.Close()
					_, _ = io.Copy(writerFunc(func(p []byte) (int, error) {
						if bytes.Contains(bytes.ToLower(p), []byte("commit")) && lost.CompareAndSwap(false, true) {
							losing.Store(true)
						}
						return database.Write(p)
					}), client)
				}()
				_, _ = io.Copy(writerFunc(func(p []byte) (int, error) {
					if losing.Load() {
						return 0, io.ErrClosedPipe
					}
					return client.Write(p)
				}), database)
			}()
		}
	}()

	return u.String()
}

type writerFunc func(p []byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// longEvent has a MessageID longer than a database's default string column.
type longEvent struct{}

func (longEvent) PublishOn() string { return "orders.created" }

func (longEvent) MessageID() string { return strings.Repeat("x", 300) }

func TestTheOutboxTakesALongMessageID(t *testing.T) {
	eachServer(t, func(t *testing.T, databaseURL string) {
		s := runServer(t)
		client := outboxApp(t, s.ClientURL(), databaseURL, laraveltest.RefreshDatabase)
		got := subscribe(t, s, "orders.created")
		err := db.Transaction(client.Context(), func(ctx context.Context) error { return event.Dispatch(ctx, longEvent{}) })
		if err != nil {
			t.Fatal(err)
		}
		waitForRelay(t, client.Context())
		select {
		case <-got:
		case <-time.After(5 * time.Second):
			t.Fatal("didn't get the message")
		}
	})
}

// outboxRowValues returns a row that was written a minute ago and is due.
func outboxRowValues(subject, id, data string, durable bool) db.Values {
	at := time.Now().Add(-time.Minute)
	return db.Values{"subject": subject, "msg_id": id, "data": data, "durable": durable, "available_at": at, "created_at": at}
}

// tooLarge is a message larger than the ORDERS streams of the tests take.
var tooLarge = `"` + strings.Repeat("x", 1000) + `"`

// Rows that a stream keeps rejecting wait longer after each attempt, so
// the rows behind them are published, and the relay drops them after
// outboxAttempts.
func TestRowsThatFailDontHoldBackTheRowsBehindThem(t *testing.T) {
	t.Run("sqlite", func(t *testing.T) { testRowsThatFail(t, "sqlite::memory:") })
	eachServer(t, testRowsThatFail)
}

func testRowsThatFail(t *testing.T, databaseURL string) {
	s := runServer(t)
	client := outboxApp(t, s.ClientURL(), databaseURL, laraveltest.RefreshDatabase)
	ctx := client.Context()
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.>"}, MaxMsgSize: 100}); err != nil {
		t.Fatal(err)
	}
	got := subscribe(t, s, "audit.login")
	rows := make([]db.Values, 0, outboxBatch+1)
	for i := range outboxBatch {
		rows = append(rows, outboxRowValues("orders.created", strconv.Itoa(i), tooLarge, true))
	}
	rows = append(rows, outboxRowValues("audit.login", "healthy", "{}", false))
	if err := db.Table(outboxTable).Insert(ctx, rows...); err != nil {
		t.Fatal(err)
	}
	count := func() int {
		t.Helper()
		n, err := db.Table(outboxTable).Count(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	if err := client.Tick("laravelnats:outbox"); !errors.Is(err, jetstream.ErrStreamMessageExceedsMaximum) {
		t.Fatalf("want the stream rejection, got %v", err)
	}
	select {
	case <-got:
	case <-time.After(time.Second):
		t.Fatalf("the row behind %d rows that fail wasn't published", outboxBatch)
	}
	for range outboxAttempts - 2 {
		client.Travel(time.Hour)
		_ = client.Tick("laravelnats:outbox")
	}
	if n := count(); n != outboxBatch {
		t.Fatalf("the outbox has %d rows after %d attempts, want the %d rows that fail", n, outboxAttempts-1, outboxBatch)
	}
	client.Travel(time.Hour)
	_ = client.Tick("laravelnats:outbox")
	if n := count(); n != 0 {
		t.Errorf("the outbox has %d rows after %d attempts, want 0", n, outboxAttempts)
	}
	client.AssertReported(jetstream.ErrStreamMessageExceedsMaximum)
}

// A durable event's row that no stream answers fails only itself, so the relay
// goes on to the rows behind it in the same run, and the row stays instead
// of going out as a core publish.
func TestAStreamThatDoesntAnswerDoesntEndTheRelayRun(t *testing.T) {
	s := runServer(t)
	client := outboxApp(t, s.ClientURL(), "sqlite::memory:", laraveltest.RefreshDatabase)
	ctx := client.Context()
	got := subscribe(t, s, "audit.login")
	if err := db.Transaction(ctx, func(ctx context.Context) error { return event.Dispatch(ctx, orderPaid{OrderID: 1}) }); err != nil {
		t.Fatal(err)
	}
	waitForRelay(t, ctx)
	if err := db.Table(outboxTable).Insert(ctx, outboxRowValues("audit.login", "healthy", "{}", false)); err != nil {
		t.Fatal(err)
	}
	client.Travel(outboxDelay(1) + time.Second)

	if err := client.Tick("laravelnats:outbox"); !errors.Is(err, jetstream.ErrNoStreamResponse) {
		t.Errorf("the relay returned %v, want jetstream.ErrNoStreamResponse", err)
	}
	select {
	case <-got:
	case <-time.After(time.Second):
		t.Fatal("the row behind the one for a stream that doesn't answer wasn't published in the same run")
	}
	if n, err := db.Table(outboxTable).Count(ctx); err != nil || n != 1 {
		t.Errorf("the outbox has %d rows (%v), want the row for the stream that doesn't answer", n, err)
	}
}

// Postgres and MySQL text columns refuse bytes that aren't valid UTF-8.
func TestTheOutboxKeepsTheBytesOfARawBody(t *testing.T) {
	t.Run("sqlite", func(t *testing.T) { testRawBodies(t, "sqlite::memory:") })
	eachServer(t, testRawBodies)
}

func testRawBodies(t *testing.T, databaseURL string) {
	s := runServer(t)
	client := outboxApp(t, s.ClientURL(), databaseURL, laraveltest.RefreshDatabase)
	got := subscribe(t, s, "sensors.7")
	for _, body := range []string{"\x00\xff\xfe", "zero\x00byte", "aGVsbG8=", ""} {
		err := db.Transaction(client.Context(), func(ctx context.Context) error {
			return Publish(ctx, "sensors.7", Raw(body))
		})
		if err != nil {
			t.Fatalf("publish %q: %v", body, err)
		}
		select {
		case msg := <-got:
			if string(msg.Data) != body {
				t.Errorf("got %q, want %q", msg.Data, body)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("didn't get %q", body)
		}
	}
}
