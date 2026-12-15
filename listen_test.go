package laravelnats

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/laraveltest"
)

type order struct {
	N int `json:"n"`
}

// listen runs nats:listen for subs in client's application until the
// returned stop is called, as SIGTERM would.
func listen(t *testing.T, s *server.Server, client *laraveltest.Client, subs ...Subscription) (stop func() error) {
	t.Helper()
	l, err := newListen(laravel.ServicesOf[*conn](client.Context()), "My App", subs)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(client.Context())
	done := make(chan error, 1)
	before := s.NumSubscriptions()
	go func() { done <- l.Run(ctx, console.New(nil, io.Discard, io.Discard)) }()
	waitFor(t, func() bool { return s.NumSubscriptions() >= before+uint32(len(subs)) })

	var err2 error
	var stopped atomic.Bool
	stop = func() error {
		if stopped.CompareAndSwap(false, true) {
			cancel()
			err2 = <-done
		}
		return err2
	}
	t.Cleanup(func() { _ = stop() })

	return stop
}

// send publishes each message to subject from a client outside the
// application.
func send(t *testing.T, s *server.Server, subject string, messages ...string) {
	t.Helper()
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	for _, m := range messages {
		if err := nc.Publish(subject, []byte(m)); err != nil {
			t.Fatal(err)
		}
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
}

func waitFor(t *testing.T, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !done(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
	}
}

// Two processes of one app split a subscription's messages, and both get
// every message of a fanout subscription.
func TestProcessesSplitMessagesUnlessTheSubscriptionFansOut(t *testing.T) {
	s := runServer(t)
	var shared, fanout atomic.Int64
	subs := []Subscription{
		Subscribe("orders.created", func(context.Context, order) error { shared.Add(1); return nil }),
		Subscribe("orders.created", func(context.Context, order) error { fanout.Add(1); return nil }).Fanout(),
	}
	for range 2 {
		listen(t, s, newApp(t, map[string]string{"NATS_URL": s.ClientURL()}), subs...)
	}

	messages := make([]string, 20)
	for i := range messages {
		messages[i] = `{"n":1}`
	}
	send(t, s, "orders.created", messages...)
	waitFor(t, func() bool { return shared.Load() >= 20 && fanout.Load() >= 40 })
	time.Sleep(100 * time.Millisecond)
	if shared.Load() != 20 || fanout.Load() != 40 {
		t.Errorf("handled %d shared and %d fanout messages, want 20 and 40", shared.Load(), fanout.Load())
	}
}

func TestStoppingWaitsForARunningHandler(t *testing.T) {
	s := runServer(t)
	started := make(chan struct{})
	var finished atomic.Bool
	var ctxErr error
	stop := listen(t, s, newApp(t, map[string]string{"NATS_URL": s.ClientURL()}),
		Subscribe("orders.created", func(ctx context.Context, _ order) error {
			close(started)
			time.Sleep(300 * time.Millisecond)
			ctxErr = ctx.Err()
			finished.Store(true)
			return nil
		}))

	send(t, s, "orders.created", `{"n":1}`)
	<-started
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if !finished.Load() || ctxErr != nil {
		t.Errorf("nats:listen returned with the handler finished %v and its context ended by %v, want it finished with a live context", finished.Load(), ctxErr)
	}
}

func TestConcurrencyRunsHandlersAtOnce(t *testing.T) {
	s := runServer(t)
	var running atomic.Int64
	var together atomic.Int64
	listen(t, s, newApp(t, map[string]string{"NATS_URL": s.ClientURL()}),
		Subscribe("orders.created", func(context.Context, order) error {
			running.Add(1)
			for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
				if running.Load() == 2 {
					together.Add(1)
					break
				}
			}
			return nil
		}).Concurrency(2))

	send(t, s, "orders.created", `{"n":1}`, `{"n":2}`)
	waitFor(t, func() bool { return together.Load() == 2 })
}

func TestABadMessageOrAPanicDoesntStopTheListener(t *testing.T) {
	s := runServer(t)
	var handled atomic.Int64
	listen(t, s, newApp(t, map[string]string{"NATS_URL": s.ClientURL()}),
		Subscribe("orders.created", func(_ context.Context, o order) error {
			switch o.N {
			case 1:
				panic("boom")
			case 2:
				return errors.New("failed")
			}
			handled.Store(int64(o.N))
			return nil
		}))

	send(t, s, "orders.created", `not json`, `{"n":1}`, `{"n":2}`, `{"n":3}`)
	waitFor(t, func() bool { return handled.Load() == 3 })
}

// tenantEvent publishes to its tenant's subject, which its zero value
// doesn't have.
type tenantEvent struct {
	Tenant string `json:"tenant"`
}

func (e tenantEvent) PublishOn() string {
	if e.Tenant == "" {
		return ""
	}
	return "tenants." + e.Tenant
}

func TestAMessageBecomesAnEventUnlessItWouldLoop(t *testing.T) {
	s := runServer(t)
	var dispatched atomic.Int64
	var tenant atomic.Value
	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install()},
		Listeners: []laravel.Listener{laravel.Listen(func(_ context.Context, e tenantEvent) error {
			dispatched.Add(1)
			tenant.Store(e.Tenant)
			return nil
		})},
	}, laraveltest.Env(map[string]string{"NATS_URL": s.ClientURL()}))
	listen(t, s, client, Event[tenantEvent]("tenants.*"))

	send(t, s, "tenants.a", `{"tenant":"a"}`, `{"tenant":""}`)
	waitFor(t, func() bool { return dispatched.Load() > 0 })
	time.Sleep(50 * time.Millisecond)
	if dispatched.Load() != 1 || tenant.Load() != "" {
		t.Errorf("dispatched %d events, the last for tenant %q, want only the one that doesn't publish back", dispatched.Load(), tenant.Load())
	}
}

func TestAnEventThatPublishesToItsOwnSubscriptionIsRefused(t *testing.T) {
	if _, err := newListen(nil, "app", []Subscription{Event[orderCreated]("orders.>")}); err == nil {
		t.Error("Event[orderCreated] on orders.> is allowed, want an error because orderCreated publishes to orders.created")
	}
	if _, err := newListen(nil, "app", []Subscription{Event[orderCreated]("orders.processed")}); err != nil {
		t.Error(err)
	}
}

func TestSubscriptionsToOneSubjectNeedTheirOwnGroups(t *testing.T) {
	h := func(context.Context, order) error { return nil }
	if _, err := newListen(nil, "app", []Subscription{Subscribe("a", h), Subscribe("a", h)}); err == nil {
		t.Error("two subscriptions to a in one group are allowed, want an error")
	}
	if _, err := newListen(nil, "app", []Subscription{Subscribe("a", h), Subscribe("a", h).Queue("audit"), Subscribe("a", h).Fanout()}); err != nil {
		t.Error(err)
	}
}
