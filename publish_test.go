package laravelnats

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go.laravel.com/event"
)

type orderCreated struct {
	OrderID int64  `json:"order_id"`
	Secret  string `json:"-"`
}

func (orderCreated) PublishOn() string { return "orders.created" }

func (e orderCreated) PublishID() string { return "order-created-" + strconv.FormatInt(e.OrderID, 10) }

type orderPaid struct {
	OrderID int64 `json:"order_id"`
}

func (orderPaid) PublishDurableOn() string { return "orders.paid" }

func (e orderPaid) PublishID() string { return "order-paid-" + strconv.FormatInt(e.OrderID, 10) }

func publishInTests(cfg *Config) { cfg.PublishInTests = true }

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
	if _, err := Request[int](client.Context(), "orders.price", 1); err == nil {
		t.Error("Request succeeded in a test that didn't ask to publish, want an error")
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

func TestNATSEventsMaxAgeSetsHowLongTheStreamKeepsMessages(t *testing.T) {
	for value, want := range map[string]time.Duration{"": 7 * 24 * time.Hour, "30d": 30 * 24 * time.Hour, "90m": 90 * time.Minute, "1m": time.Minute, "0": 0} {
		t.Run(value, func(t *testing.T) {
			s := runServer(t)
			env := map[string]string{"NATS_URL": s.ClientURL(), "NATS_EVENTS_SUBJECTS": "payments.>"}
			if value != "" {
				env["NATS_EVENTS_MAX_AGE"] = value
			}
			client := newApp(t, env, publishInTests)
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
			if got := stream.CachedInfo().Config.MaxAge; got != want {
				t.Errorf("the stream keeps messages for %v, want %v", got, want)
			}
		})
	}
}

// After the events stream is deleted, a durable publish to a subject of
// NATS_EVENTS_SUBJECTS creates the stream again and stores the message.
func TestADurablePublishCreatesTheEventsStreamAgainAfterItIsDeleted(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL(), "NATS_EVENTS_SUBJECTS": "payments.>"}, publishInTests)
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

// A core publish never needs JetStream, even to a subject of
// NATS_EVENTS_SUBJECTS, and a durable publish fails without it.
func TestACorePublishDoesntNeedJetStream(t *testing.T) {
	s := runServer(t, func(o *server.Options) { o.JetStream = false })
	got := subscribe(t, s, "payments.received")
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL(), "NATS_EVENTS_SUBJECTS": "payments.>"}, publishInTests)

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
