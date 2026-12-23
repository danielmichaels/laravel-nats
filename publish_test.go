package laravelnats

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	laravel "go.laravel.com"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/event"
	"go.laravel.com/laraveltest"
)

type orderCreated struct {
	OrderID int64  `json:"order_id"`
	Secret  string `json:"-"`
}

func (orderCreated) PublishOn() string { return "orders.created" }

func (e orderCreated) MessageID() string { return "order-created-" + strconv.FormatInt(e.OrderID, 10) }

type orderPaid struct {
	OrderID int64 `json:"order_id"`
}

func (orderPaid) PublishDurableOn() string { return "orders.paid" }

func (e orderPaid) MessageID() string { return "order-paid-" + strconv.FormatInt(e.OrderID, 10) }

type parcel struct {
	ID string `json:"id" nats:"id"`
}

// parcelShipped fills one token from the parcel that it embeds.
type parcelShipped struct {
	parcel
	Depot int64 `json:"-" nats:"depot"`
}

func (parcelShipped) PublishOn() string { return "parcels.{depot}.{id}.shipped" }

type parcelStored struct{ parcel }

func (*parcelStored) PublishDurableOn() string { return "parcels.{id}.stored" }

type parcelLost struct {
	ID string `json:"id"`
}

func (parcelLost) PublishOn() string { return "parcels.{id}.lost" }

func publishInTests(cfg *Config) { cfg.PublishInTests = true }

func eventSubjects(subjects ...string) func(*Config) {
	return func(cfg *Config) {
		cfg.ConfigureEvents = func(s *jetstream.StreamConfig) { s.Subjects = subjects }
	}
}

// subscribe returns the messages that a client outside the application
// receives on subject.
func subscribe(t *testing.T, s *server.Server, subject string) chan *nats.Msg {
	t.Helper()
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	got := make(chan *nats.Msg, 8)
	if _, err := nc.ChanSubscribe(subject, got); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}

	return got
}

func TestPublishRejectsInvalidHeadersBeforeConnecting(t *testing.T) {
	ctx := newApp(t, map[string]string{"NATS_URL": "nats://127.0.0.1:1"}, publishInTests).Context()
	for _, opts := range [][]PublishOption{
		{WithHeader("X-Trace", "one\r\nX-Other: two")},
		{WithMessageID("")},
		{WithMessageID(" \t")},
		{WithMessageID("one"), WithHeaders(nats.Header{nats.MsgIdHdr: {"two"}})},
	} {
		if err := Publish(ctx, "audit.login", 1, opts...); !errors.Is(err, nats.ErrBadHeaderMsg) {
			t.Errorf("%v: got %v, want invalid header", opts, err)
		}
	}
}

func TestSubscribersReceivePublishHeaders(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("payments.>"))
	got := make(chan Message, 2)
	read := func(ctx context.Context, _ int) error {
		m, _ := MessageFrom(ctx)
		got <- m
		return nil
	}
	listen(t, s, client, Subscribe("audit.login", read), Subscribe("payments.received", read).Durable("payments"))
	headers := nats.Header{"X-Tag": {"second", "third"}, "X-Trace": {"trace"}}
	tag, copied, id := WithHeader("X-Tag", "first"), WithHeaders(headers), WithMessageID("msg-1")
	headers["X-Tag"][0] = "changed"
	delete(headers, "X-Trace")
	for subject, publish := range map[string]func() error{
		"audit.login":       func() error { return Publish(client.Context(), "audit.login", 1, tag, copied, id) },
		"payments.received": func() error { return PublishDurable(client.Context(), "payments.received", 1, tag, copied, id) },
	} {
		if err := publish(); err != nil {
			t.Fatal(err)
		}
		select {
		case m := <-got:
			h := m.Header
			if !slices.Equal(h.Values("X-Tag"), []string{"first", "second", "third"}) || h.Get("X-Trace") != "trace" || h.Get(nats.MsgIdHdr) != "msg-1" {
				t.Errorf("%s: got headers %v", subject, h)
			}
			if durable := subject == "payments.received"; m.Subject != subject || (m.Metadata != nil) != durable {
				t.Errorf("%s: got subject %s, metadata %v", subject, m.Subject, m.Metadata)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no message on %s", subject)
		}
	}
}

func TestDurablePublishExpectations(t *testing.T) {
	s := runServer(t)
	ctx := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests).Context()
	nc, err := Connection(ctx)
	if err != nil {
		t.Fatal(err)
	}
	js, _ := jetstream.New(nc)
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.>"}}); err != nil {
		t.Fatal(err)
	}
	if err := PublishDurable(ctx, "orders.a", 1, WithExpectStream("ORDERS"), WithExpectLastSequence(0), WithMessageID("a")); err != nil {
		t.Fatal(err)
	}
	if err := PublishDurable(ctx, "orders.b", 2, WithExpectLastSequencePerSubject(0), WithExpectLastMsgID("a"), WithMessageID("b")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{
		jetstream.ExpectedStreamHeader, jetstream.ExpectedLastMsgIDHeader,
		jetstream.ExpectedLastSeqHeader, jetstream.ExpectedLastSubjSeqHeader, jetstream.ExpectedLastSubjSeqSubjHeader,
	} {
		if err := Publish(ctx, "orders.a", 3, WithHeader(name, "1")); !errors.Is(err, nats.ErrInvalidArg) {
			t.Errorf("a core publish with %s returned %v", name, err)
		}
	}
	for name, opt := range map[string]PublishDurableOption{
		"stream":        WithExpectStream("OTHER"),
		"sequence":      WithExpectLastSequence(1),
		"subject":       WithExpectLastSequencePerSubject(2),
		"other subject": WithExpectLastSequenceForSubject(1, "orders.b"),
		"message ID":    WithExpectLastMsgID("a"),
	} {
		err := PublishDurable(ctx, "orders.a", 3, opt)
		var apiErr *jetstream.APIError
		if !errors.Is(err, ErrConflict) || !errors.As(err, &apiErr) {
			t.Errorf("%s: got %v, want conflict with JetStream error", name, err)
		}
	}
	if err := PublishDurable(ctx, "orders.a", 3, WithExpectLastSequence(2), WithExpectLastSequenceForSubject(2, "orders.b")); err != nil {
		t.Fatal(err)
	}
	for _, subject := range []string{"orders.a", "orders.c"} {
		seq, err := LastSequence(ctx, subject)
		if err != nil {
			t.Fatal(err)
		}
		var ack jetstream.PubAck
		for range 2 {
			if err := PublishDurable(ctx, subject, 4, WithExpectLastSequencePerSubject(seq), WithAck(&ack)); err != nil {
				t.Fatalf("%s after sequence %d: %v", subject, seq, err)
			}
			seq = ack.Sequence
		}
		if last, err := LastSequence(ctx, subject); err != nil || last != ack.Sequence || ack.Stream != "ORDERS" {
			t.Errorf("%s: got last sequence %d, %v, want %d from %+v", subject, last, err, ack.Sequence, ack)
		}
	}
	if _, err := LastSequence(ctx, "invoices.a"); !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Errorf("LastSequence without a stream returned %v", err)
	}
}

func TestManagedStreamHonoursPublishExpectations(t *testing.T) {
	s := runServer(t)
	ctx := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("orders.>")).Context()
	if seq, err := LastSequence(ctx, "orders.a"); seq != 0 || err != nil {
		t.Fatalf("before the stream exists: got %d, %v, want 0", seq, err)
	}
	if err := PublishDurable(ctx, "orders.a", 1, WithExpectStream("OTHER")); !errors.Is(err, ErrConflict) {
		t.Fatalf("got %v, want managed stream conflict", err)
	}
	if err := PublishDurable(ctx, "orders.a", 2, WithExpectStream("LARAVEL_EVENTS"), WithExpectLastSequence(0)); err != nil {
		t.Fatal(err)
	}
}

func TestADispatchedEventReachesAnotherNATSClient(t *testing.T) {
	for name, jetStream := range map[string]bool{"jetstream": true, "core only": false} {
		t.Run(name, func(t *testing.T) {
			s := runServer(t, func(o *server.Options) { o.JetStream = jetStream })
			got := subscribe(t, s, "orders.created")
			client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)

			if err := event.Dispatch(client.Context(), orderCreated{OrderID: 4, Secret: "x"}); err != nil {
				t.Fatal(err)
			}
			select {
			case msg := <-got:
				if string(msg.Data) != `{"order_id":4}` || msg.Header.Get("Nats-Msg-Id") != "order-created-4" {
					t.Errorf("got %s with ID %q, want the event's JSON with ID order-created-4", msg.Data, msg.Header.Get("Nats-Msg-Id"))
				}
			case <-time.After(5 * time.Second):
				t.Fatal("no message arrived")
			}
		})
	}
}

func TestAPublishFillsItsSubjectFromTheMessage(t *testing.T) {
	s := runServer(t)
	ctx := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("parcels.*.stored")).Context()
	for _, e := range []any{(*parcelShipped)(nil), (*parcelStored)(nil)} {
		if err := event.Dispatch(ctx, e); !errors.Is(err, nats.ErrBadSubject) {
			t.Errorf("dispatching nil %T returned %v, want nats.ErrBadSubject", e, err)
		}
	}
	got := subscribe(t, s, "parcels.>")
	seven := parcel{ID: "7"}
	for want, publish := range map[string]func() error{
		"parcels.3.7.shipped": func() error { return event.Dispatch(ctx, parcelShipped{seven, 3}) },
		"parcels.7.stored":    func() error { return event.Dispatch(ctx, &parcelStored{seven}) },
		"parcels.7.weighed":   func() error { return Publish(ctx, "parcels.{id}.weighed", seven) },
		"parcels.8.stored":    func() error { return PublishDurable(ctx, "parcels.{id}.stored", &parcel{ID: "8"}) },
	} {
		if err := publish(); err != nil {
			t.Fatalf("%s: %v", want, err)
		}
		select {
		case m := <-got:
			if m.Subject != want {
				t.Errorf("published to %s, want %s", m.Subject, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no message on %s", want)
		}
	}
	for _, id := range []string{"", "7.eu", "7 8", "*"} {
		if err := event.Dispatch(ctx, parcelShipped{parcel{ID: id}, 3}); !errors.Is(err, nats.ErrBadSubject) {
			t.Errorf("an event with the ID %q returned %v, want nats.ErrBadSubject", id, err)
		}
	}
	if err := event.Dispatch(ctx, parcelLost{ID: "7"}); !errors.Is(err, nats.ErrBadSubject) || !strings.Contains(err.Error(), "parcelLost") {
		t.Errorf("an event without a tagged field returned %v, want nats.ErrBadSubject that names the event", err)
	}
	if err := Publish(ctx, "parcels.{id", seven); !errors.Is(err, nats.ErrBadSubject) {
		t.Errorf("a malformed pattern returned %v, want nats.ErrBadSubject", err)
	}
}

func TestAStreamKeepsOneCopyOfARepeatedEvent(t *testing.T) {
	s := runServer(t)
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, _ := jetstream.New(nc)
	stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.>"}})
	if err != nil {
		t.Fatal(err)
	}
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)

	for _, id := range []int64{1, 1, 2} {
		if err := event.Dispatch(client.Context(), orderPaid{OrderID: id}); err != nil {
			t.Fatal(err)
		}
	}
	info, err := stream.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != 2 {
		t.Errorf("the stream has %d messages right after the dispatches, want 2", info.State.Msgs)
	}
}

func TestTestsDontPublishUnlessTheyAsk(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()})

	if err := event.Dispatch(client.Context(), orderCreated{OrderID: 1}); err != nil {
		t.Fatal(err)
	}
	if err := Publish(client.Context(), "orders.direct", 1); err != nil {
		t.Fatal(err)
	}
	if err := PublishDurable(client.Context(), "orders.direct", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := LastSequence(client.Context(), "orders.direct"); err == nil {
		t.Error("LastSequence succeeded in a test that didn't ask to publish, want an error")
	}
	if err := Publish(client.Context(), "orders.direct", 1, WithHeader("bad name", "x")); err == nil {
		t.Error("an invalid header passed in a test that didn't ask to publish, want the error that production gets")
	}
	if _, err := Request[int](client.Context(), "orders.price", 1); err == nil {
		t.Error("Request succeeded in a test that didn't ask to publish, want an error")
	}
	if _, err := RequestMany[int](client.Context(), "orders.price", 1); err == nil {
		t.Error("RequestMany succeeded in a test that didn't ask to publish, want an error")
	}
	if err := event.Dispatch(client.Context(), parcelShipped{parcel{ID: "7.eu"}, 3}); !errors.Is(err, nats.ErrBadSubject) {
		t.Errorf("an event that can't fill its subject returned %v, want the error that production gets", err)
	}
	for _, subject := range []string{"", "orders.{id}", "orders direct"} {
		if err := Publish(client.Context(), subject, 1); !errors.Is(err, nats.ErrBadSubject) {
			t.Errorf("Publish to %q returned %v, want the error that production gets", subject, err)
		}
	}
	if err := PublishDurable(client.Context(), "orders.direct", make(chan int)); err == nil {
		t.Error("a value that can't be encoded passed in a test that didn't ask to publish, want the error that production gets")
	}
	if err := event.Dispatch(client.Context(), tenantEvent{}); err != nil {
		t.Errorf("an event that returns no subject failed: %v", err)
	}
	if n := s.NumClients(); n != 0 {
		t.Errorf("the server has %d connections, want none from a test that didn't ask to publish", n)
	}
}

// A durable publish fails when no stream stores the subject, instead of
// sending the message without storing it.
func TestADurablePublishFailsWithoutAStream(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)

	if err := PublishDurable(client.Context(), "orders.direct", order{N: 1}); !errors.Is(err, jetstream.ErrNoStreamResponse) {
		t.Errorf("PublishDurable without a stream returned %v, want jetstream.ErrNoStreamResponse", err)
	}
	if err := event.Dispatch(client.Context(), orderPaid{OrderID: 1}); !errors.Is(err, jetstream.ErrNoStreamResponse) {
		t.Errorf("a durable event without a stream returned %v, want jetstream.ErrNoStreamResponse", err)
	}
}

// An event that names a subject both ways fails the dispatch instead of
// picking one.
func TestAnEventCantBeBothCoreAndDurable(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)

	if err := event.Dispatch(client.Context(), bothWays{}); err == nil {
		t.Error("an event with PublishOn and PublishDurableOn was dispatched, want an error")
	}
}

type bothWays struct{}

func (bothWays) PublishOn() string { return "orders.created" }

func (bothWays) PublishDurableOn() string { return "orders.paid" }

// An event that can never publish fails inside the transaction that
// dispatches it, so the transaction doesn't commit without the event.
func TestAnEventThatCantPublishFailsBeforeTheCommit(t *testing.T) {
	s := runServer(t)
	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install(publishInTests)},
		Drivers:  []db.Driver{sqlite.Driver},
	}, laraveltest.Env(map[string]string{"NATS_URL": s.ClientURL(), "DATABASE_URL": "sqlite::memory:"}))
	err := db.Transaction(client.Context(), func(ctx context.Context) error { return event.Dispatch(ctx, bothWays{}) })
	if err == nil || !strings.Contains(err.Error(), "keep one") || errors.As(err, new(*db.AfterCommitError)) {
		t.Errorf("got %v, want an error that asks to keep one method before the commit", err)
	}
	err = db.Transaction(client.Context(), func(ctx context.Context) error {
		return event.Dispatch(ctx, parcelShipped{parcel{ID: "7.eu"}, 3})
	})
	if !errors.Is(err, nats.ErrBadSubject) {
		t.Errorf("an event that can't fill its subject returned %v, want nats.ErrBadSubject before the commit", err)
	}
}

func TestAnEventKeepsItsMessageUntilCommit(t *testing.T) {
	s := runServer(t)
	got := subscribe(t, s, "regions.>")
	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install(publishInTests)},
		Drivers:  []db.Driver{sqlite.Driver},
		Listeners: []laravel.Listener{laravel.ListenAtDispatch(func(_ context.Context, e *regionMoved) error {
			e.Region = "bad.id"
			return nil
		})},
	}, laraveltest.Env(map[string]string{"NATS_URL": s.ClientURL(), "DATABASE_URL": "sqlite::memory:"}))
	dispatch := func(ctx context.Context) error { return event.Dispatch(ctx, &regionMoved{"eu"}) }
	rollback := errors.New("rollback")
	if err := db.Transaction(client.Context(), func(ctx context.Context) error {
		if err := event.Dispatch(ctx, &regionMoved{"us"}); err != nil {
			return err
		}
		return rollback
	}); !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	if err := db.Transaction(client.Context(), dispatch); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-got:
		if m.Subject != "regions.eu.moved" || string(m.Data) != `{"region":"eu"}` {
			t.Fatalf("got %s on %s, want the committed event as dispatched", m.Data, m.Subject)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no message after commit")
	}
}

func TestEventsStreamUsesTheServerDefaultsUnlessMaxAgeIsSet(t *testing.T) {
	for name, want := range map[string]struct{ maxAge, duplicates time.Duration }{
		"default": {0, 2 * time.Minute},
		"short":   {time.Minute, time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			s := runServer(t)
			client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, func(cfg *Config) {
				cfg.EventsSubjects = []string{"payments.>"}
				if want.maxAge > 0 {
					cfg.ConfigureEvents = func(s *jetstream.StreamConfig) { s.MaxAge = want.maxAge }
				}
			})
			if err := PublishDurable(client.Context(), "payments.received", order{N: 1}); err != nil {
				t.Fatal(err)
			}
			nc, err := Connection(client.Context())
			if err != nil {
				t.Fatal(err)
			}
			js, err := jetstream.New(nc)
			if err != nil {
				t.Fatal(err)
			}
			stream, err := js.Stream(t.Context(), "LARAVEL_EVENTS")
			if err != nil {
				t.Fatal(err)
			}
			got := stream.CachedInfo().Config
			if got.MaxAge != want.maxAge || got.Duplicates != want.duplicates {
				t.Errorf("got max age %v and duplicate window %v, want %v and %v", got.MaxAge, got.Duplicates, want.maxAge, want.duplicates)
			}
		})
	}
}

func TestADurablePublishCreatesTheEventsStreamAgainAfterItIsDeleted(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("payments.>"))
	ctx := client.Context()
	if err := PublishDurable(ctx, "payments.received", order{N: 1}); err != nil {
		t.Fatal(err)
	}
	nc, err := Connection(ctx)
	if err != nil {
		t.Fatal(err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	if err := js.DeleteStream(t.Context(), "LARAVEL_EVENTS"); err != nil {
		t.Fatal(err)
	}

	for n := range 2 {
		if err := PublishDurable(ctx, "payments.received", order{N: n + 2}); err != nil {
			t.Fatalf("publish %d after the stream was deleted: %v", n+1, err)
		}
	}
	stream, err := js.Stream(t.Context(), "LARAVEL_EVENTS")
	if err != nil {
		t.Fatalf("the events stream wasn't created again: %v", err)
	}
	info, err := stream.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != 2 {
		t.Errorf("the events stream has %d messages, want both publishes after it was deleted", info.State.Msgs)
	}
}

func TestACorePublishDoesntNeedJetStream(t *testing.T) {
	s := runServer(t, func(o *server.Options) { o.JetStream = false })
	got := subscribe(t, s, "payments.received")
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("payments.>"))

	if err := Publish(client.Context(), "payments.received", order{N: 1}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-got:
	case <-time.After(5 * time.Second):
		t.Fatal("didn't get the message")
	}
	if err := PublishDurable(client.Context(), "payments.received", order{N: 1}); err == nil {
		t.Error("a durable publish worked without JetStream, want an error")
	}
}

// When another stream takes the events stream's subjects, a durable publish
// fails and stores nothing in it.
func TestADurablePublishRefusesAStreamThatReplacedTheEventsStream(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("payments.>"))
	ctx := client.Context()
	if err := PublishDurable(ctx, "payments.received", order{N: 1}); err != nil {
		t.Fatal(err)
	}
	js, err := jetstream.New(mustConnect(t, s.ClientURL()))
	if err != nil {
		t.Fatal(err)
	}
	if err := js.DeleteStream(t.Context(), "LARAVEL_EVENTS"); err != nil {
		t.Fatal(err)
	}
	other, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "OTHER", Subjects: []string{"payments.>"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishDurable(ctx, "payments.received", order{N: 2}); err == nil {
		t.Error("the publish succeeded on another stream")
	}
	info, err := other.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != 0 {
		t.Errorf("the other stream has %d messages, want none", info.State.Msgs)
	}
}

// The application may reorder and add the subjects of its events stream.
func TestTheEventsStreamTakesNewSubjects(t *testing.T) {
	s := runServer(t)
	js, err := jetstream.New(mustConnect(t, s.ClientURL()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "LARAVEL_EVENTS", Subjects: []string{"orders.>", "users.>"}}); err != nil {
		t.Fatal(err)
	}
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("users.>", "orders.>", "billing.>"))
	if err := PublishDurable(client.Context(), "billing.paid", order{N: 1}); err != nil {
		t.Fatalf("a publish to a new subject of the events stream returned %v", err)
	}
	stream, err := js.Stream(t.Context(), "LARAVEL_EVENTS")
	if err != nil {
		t.Fatal(err)
	}
	if got := stream.CachedInfo().State.Msgs; got != 1 {
		t.Errorf("the events stream has %d messages, want 1", got)
	}
}

// An older version of the application restarts during a rolling deploy, or
// another application uses the same stream.
func TestTheEventsStreamKeepsSubjectsThatTheAppDoesntDeclare(t *testing.T) {
	s := runServer(t)
	env := map[string]string{"NATS_URL": s.ClientURL()}
	shop := newApp(t, env, publishInTests, eventSubjects("orders.>"))
	billing := newApp(t, env, publishInTests, eventSubjects("invoices.>"))
	if err := PublishDurable(shop.Context(), "orders.new", order{N: 1}); err != nil {
		t.Fatal(err)
	}
	if err := PublishDurable(billing.Context(), "invoices.new", order{N: 1}); err != nil {
		t.Fatal(err)
	}
	narrow := newApp(t, env, publishInTests, eventSubjects("orders.new"))
	if err := PublishDurable(narrow.Context(), "orders.new", order{N: 1}); err != nil {
		t.Fatal(err)
	}
	js, err := jetstream.New(mustConnect(t, s.ClientURL()))
	if err != nil {
		t.Fatal(err)
	}
	for _, subject := range []string{"orders.old", "invoices.new"} {
		if _, err := js.Publish(t.Context(), subject, []byte(`{"n":2}`)); err != nil {
			t.Errorf("the stream stopped storing %s: %v", subject, err)
		}
	}
}
