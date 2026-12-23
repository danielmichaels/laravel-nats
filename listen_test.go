package laravelnats

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/laraveltest"
	"go.laravel.com/web"
)

type order struct {
	N int `json:"n"`
}

// listen runs nats:listen for subs in client's application until the
// returned stop is called, as SIGTERM would.
func listen(t *testing.T, _ *server.Server, client *laraveltest.Client, subs ...Subscription) (stop func() error) {
	t.Helper()

	return listenWith(t, client, subs, nil)
}

// listenWith runs nats:listen with args for subs and services in client's
// application until the returned stop is called.
func listenWith(t *testing.T, client *laraveltest.Client, subs []Subscription, services []Service, args ...string) (stop func() error) {
	t.Helper()
	l, err := newListen(laravel.ServicesOf[*conn](client.Context()), subs, services)
	if err != nil {
		t.Fatal(err)
	}
	flags := flag.NewFlagSet("nats:listen", flag.ContinueOnError)
	l.Flags(flags)
	if err := flags.Parse(args); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(client.Context())
	done := make(chan error, 1)
	ready := &readyWriter{ready: make(chan struct{})}
	go func() { done <- l.Run(ctx, console.New(nil, io.Discard, ready)) }()
	select {
	case <-ready.ready:
	case err := <-done:
		cancel()
		t.Fatalf("nats:listen stopped before it listened: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("nats:listen didn't start listening")
	}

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

// readyWriter closes ready when nats:listen says it listens.
type readyWriter struct {
	once  sync.Once
	ready chan struct{}
}

func (w *readyWriter) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "Listening") {
		w.once.Do(func() { close(w.ready) })
	}
	return len(p), nil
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

func TestLiveSubscriptionsFanOutUnlessTheyJoinAQueue(t *testing.T) {
	s := runServer(t)
	var shared, fanout atomic.Int64
	subs := []Subscription{
		Subscribe("orders.created", func(context.Context, order) error { shared.Add(1); return nil }).Queue("billing"),
		Subscribe("orders.created", func(context.Context, order) error { fanout.Add(1); return nil }),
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

func TestStoppingEndsEverySubscriptionWhileOneStillDrains(t *testing.T) {
	s := runServer(t)
	started, release := make(chan struct{}, 2), make(chan struct{})
	stop := listen(t, s, newApp(t, map[string]string{"NATS_URL": s.ClientURL()}),
		Subscribe("slow", func(context.Context, order) error { started <- struct{}{}; <-release; return nil }),
		Subscribe("other", func(context.Context, order) error { return nil }))
	send(t, s, "slow", `{"n":1}`, `{"n":2}`)
	<-started

	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()
	defer func() {
		close(release)
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	}()
	nc := connect(t, s)
	waitFor(t, func() bool {
		_, err := nc.Request("other", []byte(`{"n":1}`), 50*time.Millisecond)
		return errors.Is(err, nats.ErrNoResponders)
	})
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
	var reports reportLog
	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install()},
		Errors:   web.Errors{Report: reports.add},
	}, laraveltest.Env(map[string]string{"NATS_URL": s.ClientURL()}))
	listen(t, s, client,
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

	var panicked *web.PanicError
	for _, err := range reports.all() {
		if errors.As(err, &panicked) {
			break
		}
	}
	if panicked == nil {
		t.Fatalf("got reports %v, want the panic", reports.all())
	}
	// Laravel reports the first frame, on lines 2 and 3, as the location.
	if lines := strings.Split(string(panicked.Stack), "\n"); len(lines) < 3 || !strings.Contains(lines[2], "listen_test.go") {
		t.Errorf("the panic's stack doesn't start in the handler:\n%s", panicked.Stack)
	}
}

func TestAStrictSubscriptionRejectsUnknownFields(t *testing.T) {
	s := runServer(t)
	var lax, strict atomic.Int64
	listen(t, s, newApp(t, map[string]string{"NATS_URL": s.ClientURL()}),
		Subscribe("orders.lax", func(_ context.Context, o order) error { lax.Add(int64(o.N)); return nil }),
		Subscribe("orders.strict", func(_ context.Context, o order) error { strict.Add(int64(o.N)); return nil }).Strict())

	send(t, s, "orders.lax", `{"n":1,"note":"x"}`)
	send(t, s, "orders.strict", `{"n":1,"note":"x"}`, `{"n":2}`)
	waitFor(t, func() bool { return lax.Load() == 1 && strict.Load() >= 2 })
	time.Sleep(50 * time.Millisecond)
	if strict.Load() != 2 {
		t.Errorf("the strict subscription handled a sum of %d, want 2 because it rejects the message with an unknown field", strict.Load())
	}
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

type regionMoved struct {
	Region string `json:"region" nats:"region"`
}

func (regionMoved) PublishOn() string { return "regions.{region}.moved" }

func TestAnEventWithANamedTokenCantTriggerItself(t *testing.T) {
	for _, subject := range []string{"regions.>", "regions.*.moved", "regions.{area}.moved"} {
		if _, err := newListen(nil, []Subscription{Event[regionMoved](subject)}, nil); err == nil {
			t.Errorf("Event[regionMoved] on %s is allowed, want an error because it receives every regionMoved", subject)
		}
	}

	s := runServer(t)
	got := make(chan string, 4)
	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install()},
		Listeners: []laravel.Listener{laravel.Listen(func(_ context.Context, e regionMoved) error {
			got <- e.Region
			return nil
		})},
	}, laraveltest.Env(map[string]string{"NATS_URL": s.ClientURL()}))
	listen(t, s, client, Event[regionMoved]("regions.eu.*"))
	send(t, s, "regions.eu.planned", `{"region":"eu"}`, `{"region":"eu.west"}`, `{"region":"us"}`)
	select {
	case region := <-got:
		if region != "us" {
			t.Errorf("dispatched region %q, want only us, which publishes outside regions.eu.*", region)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no event dispatched")
	}
}

func TestAnEventThatPublishesToItsOwnSubscriptionIsRefused(t *testing.T) {
	if _, err := newListen(nil, []Subscription{Event[orderCreated]("orders.>")}, nil); err == nil {
		t.Error("Event[orderCreated] on orders.> is allowed, want an error because orderCreated publishes to orders.created")
	}
	if _, err := newListen(nil, []Subscription{Event[*orderCreated]("orders.>")}, nil); err == nil {
		t.Error("Event[*orderCreated] on orders.> is allowed, want an error because orderCreated publishes to orders.created")
	}
	if _, err := newListen(nil, []Subscription{Event[orderCreated]("orders.processed")}, nil); err != nil {
		t.Error(err)
	}
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, eventSubjects("orders.>"))
	sub := Event[orderCreated]("orders.paid").Durable("ledger")
	for _, configure := range []func(*jetstream.ConsumerConfig){
		func(c *jetstream.ConsumerConfig) { c.FilterSubject = "orders.*" },
		func(c *jetstream.ConsumerConfig) { c.FilterSubjects = []string{"orders.paid", "orders.created"} },
	} {
		if err := listenerFailure(t, client, sub.Configure(configure)); !strings.Contains(err.Error(), "publishes to orders.created") {
			t.Fatal(err)
		}
	}
	safe := Event[orderCreated]("orders.*").Durable("ledger").Configure(func(c *jetstream.ConsumerConfig) {
		c.FilterSubjects = []string{"orders.paid", "orders.shipped"}
	})
	listen(t, s, client, safe)
}

func TestEventChecksFiltersResolvedAtListenerStartup(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, eventSubjects("orders.>"))
	all := Event[orderCreated]("orders.paid").Durable("all").Configure(func(c *jetstream.ConsumerConfig) {
		c.FilterSubject = ""
	})
	if err := listenerFailure(t, client, all); !strings.Contains(err.Error(), "publishes to orders.created") {
		t.Fatal(err)
	}
	js, err := jetstream.New(connect(t, s))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateConsumer(t.Context(), "LARAVEL_EVENTS", jetstream.ConsumerConfig{
		Durable: "paid", FilterSubject: "orders.paid", AckPolicy: jetstream.AckExplicitPolicy,
	}); err != nil {
		t.Fatal(err)
	}
	listen(t, s, client, Event[orderCreated]("orders.*").Bind("LARAVEL_EVENTS", "paid"))
}

func TestEventOnlyLoopsOnSubjectsTheStreamStores(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("regions.*.planned", "regions.ca.moved"))
	listen(t, s, client, Event[regionMoved]("regions.>").Durable("moves"))
	got := subscribe(t, s, "regions.*.moved")
	send(t, s, "regions.eu.planned", `{"region":"ca"}`, `{"region":"eu"}`)
	select {
	case msg := <-got:
		if msg.Subject != "regions.eu.moved" {
			t.Fatalf("published to %s, want only the subject outside the stream", msg.Subject)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no event outside the stream")
	}
}

func TestEventChecksTheConsumerFiltersBeforeDispatch(t *testing.T) {
	s := runServer(t)
	got := make(chan string, 2)
	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install(eventSubjects("tenants.>"))},
		Listeners: []laravel.Listener{laravel.Listen(func(_ context.Context, e tenantEvent) error {
			got <- e.Tenant
			return nil
		})},
	}, laraveltest.Env(map[string]string{"NATS_URL": s.ClientURL()}))
	listen(t, s, client, Event[tenantEvent]("tenants.c").Durable("tenant").Configure(func(c *jetstream.ConsumerConfig) {
		c.FilterSubjects = []string{"tenants.a", "tenants.b"}
	}))
	send(t, s, "tenants.a", `{"tenant":"b"}`, `{"tenant":"c"}`)
	select {
	case tenant := <-got:
		if tenant != "c" {
			t.Fatalf("dispatched tenant %s, want only c", tenant)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no event dispatched")
	}
}

func TestEventFollowsLiveConsumerFilterChanges(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("regions.>"))
	listen(t, s, client, Event[*regionMoved]("regions.eu.*").Durable("moves"))
	js, err := jetstream.New(connect(t, s))
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := js.Consumer(t.Context(), "LARAVEL_EVENTS", "moves")
	if err != nil {
		t.Fatal(err)
	}
	cfg := consumer.CachedInfo().Config
	cfg.FilterSubject = ""
	cfg.FilterSubjects = []string{"regions.us.*", "regions.ca.*"}
	if _, err := js.UpdateConsumer(t.Context(), "LARAVEL_EVENTS", cfg); err != nil {
		t.Fatal(err)
	}

	got := subscribe(t, s, "regions.*.moved")
	send(t, s, "regions.us.planned", `{"region":"ca"}`, `{"region":"eu"}`, `{"region":"jp"}`)
	for _, want := range []string{"regions.eu.moved", "regions.jp.moved"} {
		select {
		case msg := <-got:
			if msg.Subject != want {
				t.Fatalf("published to %s, want %s after the filter change", msg.Subject, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("no message on %s", want)
		}
	}
}

func TestOnlyPlainSubscriptionsCanRepeatWithoutAGroup(t *testing.T) {
	h := func(context.Context, order) error { return nil }
	reply := Reply("a", func(_ context.Context, o order) (order, error) { return o, nil })
	if _, err := newListen(nil, []Subscription{reply, reply.Queue("q")}, nil); err == nil {
		t.Error("a default reply and an explicit q reply would compete for requests")
	}
	if _, err := newListen(nil, []Subscription{Subscribe("a", h), Subscribe("a", h), Subscribe("a", h).Queue("audit")}, nil); err != nil {
		t.Error(err)
	}
	grouped := Subscribe("a", h).Queue("billing")
	if _, err := newListen(nil, []Subscription{grouped}, []Service{{Name: "billing", Subscriptions: []Subscription{grouped}}}); err == nil {
		t.Error("a subscription and a service's subscription to a in one group are allowed, want an error because nats:listen runs both")
	}
}

// A process that runs only the billing service shares billing's messages
// with a process that runs everything, and gets no other messages.
func TestAServiceProcessSharesItsMessagesWithProcessesThatRunEverything(t *testing.T) {
	s := runServer(t)
	type counts struct{ orders, invoices, fanout atomic.Int64 }
	process := func(c *counts) ([]Subscription, []Service) {
		return []Subscription{
			Subscribe("orders.created", func(context.Context, order) error { c.orders.Add(1); return nil }),
		}, []Service{{Name: "billing", Subscriptions: []Subscription{
			Subscribe("billing.invoice", func(context.Context, order) error { c.invoices.Add(1); return nil }).Queue("billing").Concurrency(4),
			Subscribe("billing.invoice", func(context.Context, order) error { c.fanout.Add(1); return nil }),
		}}}
	}
	var everything, billing counts
	subs, services := process(&everything)
	listenWith(t, newApp(t, map[string]string{"NATS_URL": s.ClientURL()}), subs, services)
	subs, services = process(&billing)
	listenWith(t, newApp(t, map[string]string{"NATS_URL": s.ClientURL()}), subs, services, "--service=billing")

	messages := make([]string, 40)
	for i := range messages {
		messages[i] = `{"n":1}`
	}
	send(t, s, "orders.created", messages...)
	send(t, s, "billing.invoice", messages...)
	waitFor(t, func() bool {
		return everything.orders.Load()+billing.orders.Load() >= 40 &&
			everything.invoices.Load()+billing.invoices.Load() >= 40 &&
			everything.fanout.Load()+billing.fanout.Load() >= 80
	})
	time.Sleep(100 * time.Millisecond)
	if everything.orders.Load() != 40 || billing.orders.Load() != 0 {
		t.Errorf("handled %d and %d orders, want 40 in the process that runs everything and 0 in the billing process", everything.orders.Load(), billing.orders.Load())
	}
	if everything.invoices.Load()+billing.invoices.Load() != 40 || everything.invoices.Load() == 0 || billing.invoices.Load() == 0 {
		t.Errorf("handled %d and %d invoices, want 40 shared by both processes", everything.invoices.Load(), billing.invoices.Load())
	}
	if everything.fanout.Load() != 40 || billing.fanout.Load() != 40 {
		t.Errorf("fanned out %d and %d invoices, want 40 to each process", everything.fanout.Load(), billing.fanout.Load())
	}
}

func TestListenerDoesNotAnnounceADeniedSubscription(t *testing.T) {
	s := runServer(t, func(o *server.Options) {
		o.Users = []*server.User{{Username: "warehouse", Password: "secret", Permissions: &server.Permissions{
			Subscribe: &server.SubjectPermission{Deny: []string{"tax.quote"}},
		}}}
	})
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL(), "NATS_USER": "warehouse", "NATS_PASSWORD": "secret"})
	h := func(context.Context, int) error { return nil }
	l, err := newListen(laravel.ServicesOf[*conn](client.Context()), []Subscription{Subscribe("tax.quote", h), Subscribe("orders", h)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(client.Context(), 2*time.Second)
	defer cancel()
	var output strings.Builder
	err = l.Run(ctx, console.New(nil, io.Discard, &output))
	if !errors.Is(err, nats.ErrPermissionViolation) || !strings.Contains(err.Error(), "tax.quote") || strings.Contains(output.String(), "Listening") {
		t.Fatalf("listener returned %v and printed %q", err, output.String())
	}
	listen(t, s, client, Subscribe("orders", h))
}

func TestListeningToAnUnknownServiceFails(t *testing.T) {
	h := func(context.Context, order) error { return nil }
	l, err := newListen(nil, nil, []Service{{Name: "billing", Subscriptions: []Subscription{Subscribe("a", h)}}})
	if err != nil {
		t.Fatal(err)
	}
	flags := flag.NewFlagSet("nats:listen", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	l.Flags(flags)
	if err := flags.Parse([]string{"--service=shipping"}); err == nil || !strings.Contains(err.Error(), "billing") {
		t.Errorf("--service=shipping gives %v, want an error that lists billing", err)
	}
	for _, services := range [][]Service{
		{{Name: "billing pay", Subscriptions: []Subscription{Subscribe("a", h)}}},
		{{Name: "billing"}},
		{{Name: "billing", Subscriptions: []Subscription{Subscribe("a", h)}}, {Name: "billing", Subscriptions: []Subscription{Subscribe("b", h)}}},
		{{Name: "billing", Subscriptions: []Subscription{Subscribe("a", h)}, Middleware: []Middleware{nil}}},
		{{Name: "billing", Subscriptions: []Subscription{Subscribe("a", h)}, Version: "v1.0.0"}},
		{{Name: "billing", Subscriptions: []Subscription{Subscribe("a", h)}, Description: "Invoices"}},
	} {
		if _, err := newListen(nil, nil, services); err == nil {
			t.Errorf("the services %+v are allowed, want an error", services)
		}
	}
}

func TestADurableSubscriptionGetsMessagesSentWhileItWasStopped(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("payments.>"))
	var got atomic.Int64
	sub := Subscribe("payments.received", func(_ context.Context, o order) error { got.Add(int64(o.N)); return nil }).Durable("payments")
	if err := listen(t, s, client, sub)(); err != nil {
		t.Fatal(err)
	}

	if err := PublishDurable(client.Context(), "payments.received", order{N: 5}); err != nil {
		t.Fatal(err)
	}
	services := []Service{{Name: "billing", Subscriptions: []Subscription{sub}}}
	listenWith(t, client, nil, services, "--service=billing")
	waitFor(t, func() bool { return got.Load() == 5 })
}

var badDecodes atomic.Int64

type badOrder struct{}

func (*badOrder) UnmarshalJSON([]byte) error {
	badDecodes.Add(1)
	return errors.New("bad message")
}

func fastRetries(c *jetstream.ConsumerConfig) {
	c.MaxDeliver, c.BackOff = 3, []time.Duration{100 * time.Millisecond}
}

func TestADurableSubscriptionRetriesFailuresButNotBadMessages(t *testing.T) {
	badDecodes.Store(0)
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, eventSubjects("payments.>"))
	var calls [4]atomic.Int64
	retry := Subscribe("payments.retry", func(_ context.Context, o order) error {
		n := calls[o.N].Add(1)
		switch {
		case o.N == 3:
			return fmt.Errorf("check: %w", Reject(errors.New("bad order")))
		case o.N == 2 || n < 2:
			return errors.New("failed")
		}
		return nil
	}).Durable("retry").Configure(fastRetries)
	bad := Subscribe("payments.bad", func(context.Context, badOrder) error { return nil }).Durable("bad").Configure(fastRetries)
	listen(t, s, client, retry, bad)

	send(t, s, "payments.bad", `{}`)
	send(t, s, "payments.retry", `{"n":1}`, `{"n":2}`, `{"n":3}`)
	waitFor(t, func() bool { return calls[1].Load() >= 2 && calls[2].Load() >= 3 })
	time.Sleep(200 * time.Millisecond)
	if calls[1].Load() != 2 || calls[2].Load() != 3 || calls[3].Load() != 1 || badDecodes.Load() != 1 {
		t.Errorf("handled the message that fails once %d times, the one that always fails %d times, the rejected one %d times, and decoded the bad one %d times, want 2, 3, 1, and 1",
			calls[1].Load(), calls[2].Load(), calls[3].Load(), badDecodes.Load())
	}
}

// One middleware guards the replies and the durable subscriptions of a
// service, so setting a reply header must not lose a durable message, and a
// permanent denial must keep its public code without a retry.
func TestServiceMiddlewareWorksForRepliesAndDurableMessages(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("jobs.>"))
	var tries [2]atomic.Int64
	middleware := func(ctx context.Context, next func(context.Context) error) error {
		ReplyHeaders(ctx).Set("X-Served-By", "billing")
		m, _ := MessageFrom(ctx)
		switch m.Subject {
		case "jobs.denied":
			tries[0].Add(1)
			fallthrough
		case "quote.denied":
			return Reject(&ReplyError{Code: "access_denied", Description: "Access denied"})
		}
		return next(ctx)
	}
	listenWith(t, client, nil, []Service{{Name: "billing", Middleware: []Middleware{middleware}, Subscriptions: []Subscription{
		Reply("quote.*", func(_ context.Context, n int) (int, error) { return n, nil }),
		Subscribe("jobs.*", func(context.Context, int) error { tries[1].Add(1); return nil }).Durable("jobs").Configure(fastRetries),
	}}})
	r, err := Request[int](client.Context(), "quote.allowed", 7)
	if err != nil || r.Value != 7 || r.Header.Get("X-Served-By") != "billing" {
		t.Errorf("got %+v, %v, want 7 with the middleware's header", r, err)
	}
	_, err = Request[int](client.Context(), "quote.denied", 7)
	if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "access_denied" || se.Description != "Access denied" {
		t.Errorf("got %v, want access_denied", err)
	}
	send(t, s, "jobs.denied", "1")
	send(t, s, "jobs.allowed", "1")
	waitFor(t, func() bool { return tries[1].Load() >= 1 })
	time.Sleep(300 * time.Millisecond)
	if tries[0].Load() != 1 || tries[1].Load() != 1 {
		t.Errorf("tried the denied message %d times and handled the allowed one %d times, want 1 and 1", tries[0].Load(), tries[1].Load())
	}
}

// reportLog records the errors that an application reports.
type reportLog struct {
	mu     sync.Mutex
	errors []error
}

func (r *reportLog) add(_ context.Context, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errors = append(r.errors, err)
}

func (r *reportLog) all() []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.errors)
}

// A middleware failure after the work succeeds must not retry the work. A
// handler failure that a middleware hides must still retry it.
func TestServiceMiddlewareSettlesDurableWorkOnce(t *testing.T) {
	s := runServer(t)
	var reports reportLog
	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install(eventSubjects("jobs.>"))},
		Errors:   web.Errors{Report: reports.add},
	}, laraveltest.Env(map[string]string{"APP_NAME": "app", "NATS_URL": s.ClientURL()}))
	late := errors.New("commit the audit row")
	middleware := func(ctx context.Context, next func(context.Context) error) error {
		m, _ := MessageFrom(ctx)
		if m.Metadata == nil {
			return Reject(errors.New("no metadata"))
		}
		if m.Subject == "jobs.denied" {
			return Reject(errors.New("denied"))
		}
		err := next(ctx)
		switch m.Subject {
		case "jobs.late":
			return late
		case "jobs.panic":
			panic("after the write")
		case "jobs.hidden":
			return nil
		}
		return err
	}
	var writes [4]atomic.Int64
	sub := Subscribe("jobs.*", func(_ context.Context, n int) error {
		if writes[n].Add(1) == 1 && n == 2 {
			return errors.New("database unavailable")
		}
		return nil
	}).Durable("ledger").Configure(fastRetries)
	listenWith(t, client, nil, []Service{{Name: "billing", Middleware: []Middleware{middleware}, Subscriptions: []Subscription{sub}}})

	send(t, s, "jobs.late", "0")
	send(t, s, "jobs.panic", "1")
	send(t, s, "jobs.hidden", "2")
	send(t, s, "jobs.denied", "3")
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := js.Consumer(t.Context(), "LARAVEL_EVENTS", "ledger")
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		info, err := consumer.Info(t.Context())
		return err == nil && info.NumAckPending == 0 && info.NumPending == 0 && info.AckFloor.Stream == 4 && writes[2].Load() == 2
	})
	time.Sleep(300 * time.Millisecond)
	if got := [4]int64{writes[0].Load(), writes[1].Load(), writes[2].Load(), writes[3].Load()}; got != [4]int64{1, 1, 2, 0} {
		t.Errorf("wrote %v, want the late and panic messages once, the hidden failure twice and the denied message never", got)
	}
	var lates, panics int
	all := reports.all()
	for _, err := range all {
		if errors.Is(err, late) {
			lates++
		}
		if strings.Contains(err.Error(), "after the write") {
			panics++
		}
	}
	if lates != 1 || panics != 1 || len(all) != 3 {
		t.Errorf("got reports %v, want the late error, the panic and the denial once each", all)
	}
}

// The server already waits BackOff[n] before it delivers again. A delayed
// nak on top of it would add the two waits.
func TestAConfiguredBackOffSetsTheWaitBetweenTries(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, eventSubjects("payments.>"))
	var mu sync.Mutex
	var tries []time.Time
	sub := Subscribe("payments.received", func(context.Context, order) error {
		mu.Lock()
		defer mu.Unlock()
		tries = append(tries, time.Now())
		return errors.New("failed")
	}).Durable("payments").Configure(func(c *jetstream.ConsumerConfig) {
		c.MaxDeliver, c.BackOff = 3, []time.Duration{100 * time.Millisecond, 600 * time.Millisecond}
	})
	listen(t, s, client, sub)

	send(t, s, "payments.received", `{"n":1}`)
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(tries) == 3 })
	mu.Lock()
	defer mu.Unlock()
	if wait := tries[2].Sub(tries[1]); wait < 500*time.Millisecond || wait > 900*time.Millisecond {
		t.Errorf("waited %s before the third try, want about 600ms", wait)
	}
}

// The server's BackOff would lower AckWait to the first wait, so a process
// that pauses for longer would lose its message to another one.
func TestTriesAndBackoffKeepTheAckWait(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, eventSubjects("payments.>"))
	var mu sync.Mutex
	var tries []time.Time
	listen(t, s, client, Subscribe("payments.received", func(context.Context, order) error {
		mu.Lock()
		defer mu.Unlock()
		tries = append(tries, time.Now())
		return errors.New("failed")
	}).Durable("payments").Tries(4).Backoff(50*time.Millisecond, 500*time.Millisecond))

	send(t, s, "payments.received", `{"n":1}`)
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(tries) == 4 })
	time.Sleep(1200 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(tries) != 4 {
		t.Fatalf("handled the message %d times, want 4", len(tries))
	}
	first, second, third := tries[1].Sub(tries[0]), tries[2].Sub(tries[1]), tries[3].Sub(tries[2])
	if first > 400*time.Millisecond || second < 450*time.Millisecond || third < 450*time.Millisecond {
		t.Errorf("waited %s, %s and %s, want about 50ms, 500ms and 500ms", first, second, third)
	}
	js, err := jetstream.New(connect(t, s))
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := js.Consumer(t.Context(), "LARAVEL_EVENTS", "payments")
	if err != nil {
		t.Fatal(err)
	}
	if got := consumer.CachedInfo().Config.AckWait; got != 30*time.Second {
		t.Errorf("the consumer waits %s for an acknowledgement, want 30s", got)
	}
}

func TestARawSubscriptionGetsTheBodyAsItArrived(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, eventSubjects("sensors.>"))
	const body = "\x00not json\xff"
	var live, durable atomic.Int64
	listen(t, s, client,
		Subscribe("sensors.{id}", func(ctx context.Context, data Raw) error {
			if string(data) == body && Param(ctx, "id") == "7" {
				live.Add(1)
			}
			return nil
		}).Queue("readings"),
		Subscribe("sensors.*", func(_ context.Context, data Raw) error {
			if string(data) != body {
				return Reject(errors.New("wrong body"))
			}
			if durable.Add(1) == 1 {
				return errors.New("failed")
			}
			return nil
		}).Durable("readings").Backoff(0))

	send(t, s, "sensors.7", body)
	waitFor(t, func() bool { return live.Load() == 1 && durable.Load() == 2 })
}

func TestOnlyMatchingDeliveriesHaveSubjectParameters(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, eventSubjects("orders.*", "users.*"))
	pattern := MustPattern[struct {
		Account int `nats:"account"`
	}]("orders.{account}")
	var handled atomic.Int64
	listen(t, s, client, Subscribe(pattern.String(), func(ctx context.Context, data Raw) error {
		m, _ := MessageFrom(ctx)
		p, err := pattern.Params(ctx)
		account := Param(ctx, "account")
		if m.Subject != string(data) {
			t.Errorf("got subject %q, want %q", m.Subject, data)
		}
		if m.Subject == "users.42" {
			if account != "" || err == nil {
				t.Errorf("unexpected account %q or params %v for users.42", account, p)
			}
		} else if account != "7" || err != nil || p.Account != 7 {
			t.Errorf("orders.7: account %q, params %v, error %v", account, p, err)
		}
		handled.Add(1)
		return nil
	}).Durable("ledger").Configure(func(c *jetstream.ConsumerConfig) {
		c.FilterSubjects = []string{"orders.*", "users.*"}
	}))
	send(t, s, "users.42", "users.42")
	send(t, s, "orders.7", "orders.7")
	waitFor(t, func() bool { return handled.Load() == 2 })
}

// As in JetStream, a consumer takes new filters and keeps its position.
func TestADurableTakesNewFiltersAndKeepsItsPosition(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, eventSubjects("orders.>"))
	var got atomic.Int64
	handle := func(_ context.Context, o order) error { got.Add(int64(o.N)); return nil }
	filtered := func(filters ...string) Subscription {
		return Subscribe("orders.*", handle).Durable("ledger").
			Configure(func(c *jetstream.ConsumerConfig) { c.FilterSubjects = filters })
	}
	deploy := func(sub Subscription, want int64) {
		t.Helper()
		stop := listen(t, s, client, sub)
		waitFor(t, func() bool { return got.Load() >= want })
		time.Sleep(100 * time.Millisecond)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if got.Load() != want {
			t.Fatalf("handled messages that add up to %d, want %d", got.Load(), want)
		}
	}

	deploy(filtered("orders.created", "orders.paid"), 0)
	send(t, s, "orders.shipped", `{"n":1}`)
	send(t, s, "orders.created", `{"n":2}`)
	send(t, s, "orders.paid", `{"n":4}`)
	deploy(filtered("orders.created", "orders.paid"), 6)

	send(t, s, "orders.shipped", `{"n":8}`)
	deploy(filtered("orders.created", "orders.paid", "orders.shipped"), 14)

	send(t, s, "orders.created", `{"n":16}`)
	send(t, s, "orders.shipped", `{"n":32}`)
	deploy(Subscribe("orders.shipped", handle).Durable("ledger"), 46)
}

func listenerFailure(t *testing.T, client *laraveltest.Client, subs ...Subscription) error {
	t.Helper()
	l, err := newListen(laravel.ServicesOf[*conn](client.Context()), subs, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(client.Context(), 2*time.Second)
	defer cancel()
	err = l.Run(ctx, console.New(nil, io.Discard, io.Discard))
	if err == nil || ctx.Err() != nil {
		t.Fatalf("expected startup failure, got %v", err)
	}
	return err
}

func TestConflictingDurablesFailBeforeCreatingConsumers(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, eventSubjects("payments.>"))
	h := func(context.Context, order) error { return nil }
	err := listenerFailure(t, client, Subscribe("payments.received", h).Durable("ledger"), Subscribe("payments.refunded", h).Durable("ledger"))
	if !strings.Contains(err.Error(), "ledger on stream LARAVEL_EVENTS") || consumers(t, s, "LARAVEL_EVENTS") != 0 {
		t.Fatalf("expected a conflict before creating ledger, got %v", err)
	}
}

func TestBindingPreservesTheNativeConsumerAndItsRetries(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()})
	js, err := jetstream.New(connect(t, s))
	if err != nil {
		t.Fatal(err)
	}
	stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "PAY", Subjects: []string{"pay.>"}})
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := stream.CreateConsumer(t.Context(), jetstream.ConsumerConfig{
		Durable: "ledger", FilterSubjects: []string{"pay.received"}, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: 150 * time.Millisecond, MaxDeliver: -1, MaxAckPending: 2, MaxRequestBatch: 1,
		MaxRequestMaxBytes: 256, Metadata: map[string]string{"team": "finance"},
	})
	if err != nil {
		t.Fatal(err)
	}
	before := consumer.CachedInfo().Config
	var calls atomic.Int64
	sub := Subscribe("pay.received", func(context.Context, order) error {
		if calls.Add(1) == 1 {
			return errors.New("retry")
		}
		return nil
	}).Concurrency(4)
	send(t, s, "pay.received", strings.Repeat(" ", 512)+`{"n":1}`, `{"n":2}`)
	stop := listen(t, s, client, sub.Bind("PAY", "ledger"))
	waitFor(t, func() bool {
		info, err := consumer.Info(t.Context())
		return err == nil && info.AckFloor.Stream == 2 && calls.Load() == 3
	})
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	info, err := consumer.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, info.Config) {
		t.Fatalf("Bind changed settings from %+v to %+v", before, info.Config)
	}
	if err := listen(t, s, client, sub.Durable("ledger"))(); err != nil {
		t.Fatal(err)
	}
	info, err = consumer.Info(t.Context())
	if err != nil || info.Config.MaxDeliver != 5 || info.AckFloor.Stream != 2 {
		t.Fatalf("Durable failed to manage the equivalent filter: %+v, %v", info, err)
	}
}

func TestBindStopsWhenTheOwnerDeletesOrRetargetsTheConsumer(t *testing.T) {
	for _, change := range []string{"delete", "retarget"} {
		t.Run(change, func(t *testing.T) {
			s := runServer(t)
			client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()})
			js, err := jetstream.New(connect(t, s))
			if err != nil {
				t.Fatal(err)
			}
			stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "PAY", Subjects: []string{"pay.>"}})
			if err != nil {
				t.Fatal(err)
			}
			cfg := jetstream.ConsumerConfig{Durable: "ledger", FilterSubject: "pay.received", AckPolicy: jetstream.AckExplicitPolicy}
			consumer, err := stream.CreateConsumer(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			sub := Subscribe("pay.received", func(context.Context, order) error {
				t.Error("handled a refund as a payment")
				return nil
			}).Bind("PAY", "ledger")
			l, err := newListen(laravel.ServicesOf[*conn](client.Context()), []Subscription{sub}, nil)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(client.Context(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- l.Run(ctx, console.New(nil, io.Discard, io.Discard)) }()
			waitFor(t, func() bool {
				info, err := consumer.Info(ctx)
				return err == nil && info.NumWaiting > 0
			})
			if change == "delete" {
				if err := stream.DeleteConsumer(ctx, "ledger"); err != nil {
					t.Fatal(err)
				}
			} else {
				cfg.FilterSubject = "pay.refunded"
				if _, err := stream.UpdateConsumer(ctx, cfg); err != nil {
					t.Fatal(err)
				}
				send(t, s, "pay.refunded", `{"n":1}`)
			}
			if err := <-done; err == nil || !strings.Contains(err.Error(), "lost bound consumer") {
				t.Fatalf("expected binding failure, got %v", err)
			}
			info, err := consumer.Info(ctx)
			if change == "delete" {
				if !errors.Is(err, jetstream.ErrConsumerNotFound) {
					t.Fatalf("expected ledger to stay deleted, got %v", err)
				}
			} else if err != nil || info.NumAckPending != 1 {
				t.Fatalf("expected an unacknowledged refund, got %+v, %v", info, err)
			}
		})
	}
}

func TestBindAndDurableRefuseNamedEphemeralConsumers(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()})
	js, err := jetstream.New(connect(t, s))
	if err != nil {
		t.Fatal(err)
	}
	stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "PAY", Subjects: []string{"pay.>"}})
	if err != nil {
		t.Fatal(err)
	}
	sub := Subscribe("pay.received", func(context.Context, order) error { return nil })
	if err := listenerFailure(t, client, sub.Bind("PAY", "missing")); !errors.Is(err, jetstream.ErrConsumerNotFound) {
		t.Fatal(err)
	}
	consumer, err := stream.CreateConsumer(t.Context(), jetstream.ConsumerConfig{Name: "tmp", FilterSubject: "pay.received", AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		t.Fatal(err)
	}
	before := consumer.CachedInfo().Config
	for _, candidate := range []Subscription{sub.Bind("PAY", "tmp"), sub.Durable("tmp")} {
		if err := listenerFailure(t, client, candidate); !strings.Contains(err.Error(), "ephemeral") {
			t.Fatal(err)
		}
	}
	info, err := consumer.Info(t.Context())
	if err != nil || !reflect.DeepEqual(before, info.Config) {
		t.Fatalf("ephemeral consumer changed: %+v, %v", info, err)
	}
}

func TestAppsWithTheSameDurableNameShareOneConsumer(t *testing.T) {
	s := runServer(t)
	var shop, billing atomic.Int64
	for name, got := range map[string]*atomic.Int64{"shop": &shop, "billing": &billing} {
		client := newApp(t, map[string]string{"NATS_URL": s.ClientURL(), "APP_NAME": name}, eventSubjects("payments.>"))
		listen(t, s, client, Subscribe("payments.received", func(context.Context, order) error { got.Add(1); return nil }).Durable("payments"))
	}

	send(t, s, "payments.received", `{"n":1}`, `{"n":2}`)
	waitFor(t, func() bool { return shop.Load()+billing.Load() >= 2 })
	if n := consumers(t, s, "LARAVEL_EVENTS"); n != 1 {
		t.Errorf("got %d consumers, want one shared by both apps", n)
	}
}

// A message that waits for a free slot isn't delivered again, because the
// process tells the server it holds the message while it waits.
func TestADurableMessageThatWaitsForASlotRunsOnce(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, eventSubjects("payments.>"))
	var calls [3]atomic.Int64
	sub := Subscribe("payments.received", func(_ context.Context, o order) error {
		calls[o.N].Add(1)
		// Message 2 waits for message 1 longer than the server's ack wait.
		// When message 1 finishes, the client asks for more messages while
		// message 2 runs, so a server that thinks message 2 was lost sends
		// it again.
		time.Sleep(map[int]time.Duration{1: 3 * time.Second, 2: 500 * time.Millisecond}[o.N])
		return nil
	}).Durable("payments").Configure(func(c *jetstream.ConsumerConfig) { c.AckWait = time.Second })
	listen(t, s, client, sub)

	send(t, s, "payments.received", `{"n":1}`, `{"n":2}`)
	waitFor(t, func() bool { return calls[2].Load() > 0 })
	time.Sleep(2 * time.Second)
	if calls[1].Load() != 1 || calls[2].Load() != 1 {
		t.Errorf("handled the slow message %d times and the one that waited for it %d times, want each once", calls[1].Load(), calls[2].Load())
	}
}

// awayDialer can't reach the server while away is set.
type awayDialer struct{ away atomic.Bool }

func (d *awayDialer) Dial(network, address string) (net.Conn, error) {
	if d.away.Load() {
		return nil, errors.New("away")
	}
	return net.Dial(network, address)
}

// consumers returns how many consumers the stream has.
func consumers(t *testing.T, s *server.Server, stream string) int {
	t.Helper()
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	info, err := js.Stream(context.Background(), stream)
	if err != nil {
		t.Fatal(err)
	}
	return info.CachedInfo().State.Consumers
}

// Each process of a durable fanout subscription gets every message that the
// stream keeps, including those stored before it starts, even while it is away longer than the server keeps its
// consumer, and deletes its consumer when it stops.
func TestADurableFanoutGivesEachProcessEveryMessage(t *testing.T) {
	s := runServer(t)
	env := map[string]string{"NATS_URL": s.ClientURL()}
	var got [2]atomic.Int64
	sub := func(i int) DurableSubscription {
		return Subscribe("prices.changed", func(_ context.Context, o order) error { got[i].Add(int64(o.N)); return nil }).Durable("prices").Fanout()
	}
	stopOther := listen(t, s, newApp(t, env, eventSubjects("prices.>")), sub(1))
	send(t, s, "prices.changed", `{"n":100}`)

	dialer := &awayDialer{}
	client := newApp(t, env, eventSubjects("prices.>"), func(cfg *Config) {
		cfg.NATSOptions = append(cfg.NATSOptions, nats.SetCustomDialer(dialer), nats.ReconnectWait(50*time.Millisecond))
	})
	away := sub(0)
	away.s.idle = time.Second
	listen(t, s, client, away)
	send(t, s, "prices.changed", `{"n":10}`)
	waitFor(t, func() bool { return got[0].Load() == 110 })

	nc, err := Connection(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	dialer.away.Store(true)
	if err := nc.ForceReconnect(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return consumers(t, s, "LARAVEL_EVENTS") == 1 })
	send(t, s, "prices.changed", `{"n":1}`, `{"n":2}`)
	dialer.away.Store(false)
	waitFor(t, func() bool { return got[0].Load() >= 113 && got[1].Load() >= 113 })
	time.Sleep(200 * time.Millisecond)
	if got[0].Load() != 113 || got[1].Load() != 113 {
		t.Errorf("the processes handled messages that add up to %d and %d, want 113 for each", got[0].Load(), got[1].Load())
	}

	if err := stopOther(); err != nil {
		t.Fatal(err)
	}
	if n := consumers(t, s, "LARAVEL_EVENTS"); n != 1 {
		t.Errorf("the stream has %d consumers after one process stopped, want 1", n)
	}
}

func TestAConfiguredFanoutConsumerIsCreatedAgain(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, eventSubjects("prices.>"))
	var got, calls atomic.Int64
	start := time.Now()
	listen(t, s, client, Subscribe("prices.changed", func(_ context.Context, o order) error { got.Add(int64(o.N)); return nil }).
		Durable("prices").Fanout().Configure(func(c *jetstream.ConsumerConfig) {
		calls.Add(1)
		c.DeliverPolicy, c.OptStartTime = jetstream.DeliverByStartTimePolicy, &start
	}))
	send(t, s, "prices.changed", `{"n":1}`)
	waitFor(t, func() bool { return got.Load() == 1 })

	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, _ := jetstream.New(nc)
	stream, err := js.Stream(context.Background(), "LARAVEL_EVENTS")
	if err != nil {
		t.Fatal(err)
	}
	for name := range stream.ConsumerNames(context.Background()).Name() {
		if err := stream.DeleteConsumer(context.Background(), name); err != nil {
			t.Fatal(err)
		}
	}
	send(t, s, "prices.changed", `{"n":2}`)
	waitFor(t, func() bool { return got.Load() == 3 })
	if calls.Load() != 1 {
		t.Errorf("Configure ran %d times, want once", calls.Load())
	}
}

// A stream created again counts from 1, so a fanout consumer that kept its
// old position would skip the first messages.
func TestDurablesReadAStreamThatWasDeletedAndCreatedAgain(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()})
	js, err := jetstream.New(connect(t, s))
	if err != nil {
		t.Fatal(err)
	}
	cfg := jetstream.StreamConfig{Name: "PRICES", Subjects: []string{"prices.>"}}
	if _, err := js.CreateStream(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	var shared, fanout atomic.Int64
	count := func(got *atomic.Int64) func(context.Context, order) error {
		return func(_ context.Context, o order) error { got.Add(int64(o.N)); return nil }
	}
	listen(t, s, client,
		Subscribe("prices.changed", count(&shared)).Durable("shared"),
		Subscribe("prices.changed", count(&fanout)).Durable("fanout").Fanout())
	send(t, s, "prices.changed", `{"n":1}`, `{"n":1}`, `{"n":1}`)
	waitFor(t, func() bool { return shared.Load() == 3 && fanout.Load() == 3 })

	if err := js.DeleteStream(t.Context(), "PRICES"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if _, err := js.CreateStream(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	send(t, s, "prices.changed", `{"n":10}`, `{"n":20}`)
	for deadline := time.Now().Add(15 * time.Second); shared.Load() != 33 || fanout.Load() != 33; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the handlers got messages that add up to %d and %d, want 33 for each", shared.Load(), fanout.Load())
		}
	}
}

// The client stops reading a consumer that the server deleted, even when
// another process has created it again before the listener checks.
func TestAListenerReadsAConsumerThatAnotherProcessCreatedAgain(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, eventSubjects("prices.>"))
	release := make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	var last atomic.Bool
	listen(t, s, client, Subscribe("prices.changed", func(_ context.Context, o order) error {
		<-release
		if o.N == 100 {
			last.Store(true)
		}
		return nil
	}).Concurrency(2).Durable("prices"))
	t.Cleanup(free)
	js, err := jetstream.New(connect(t, s))
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := js.Consumer(t.Context(), "LARAVEL_EVENTS", "prices")
	if err != nil {
		t.Fatal(err)
	}
	// The third message waits for a free handler, so the listener learns of
	// the deletion only after release.
	send(t, s, "prices.changed", `{"n":1}`, `{"n":2}`, `{"n":3}`)
	waitFor(t, func() bool {
		info, err := consumer.Info(t.Context())
		return err == nil && info.NumAckPending == 3 && info.NumWaiting == 1
	})
	if err := js.DeleteConsumer(t.Context(), "LARAVEL_EVENTS", "prices"); err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateConsumer(t.Context(), "LARAVEL_EVENTS", consumer.CachedInfo().Config); err != nil {
		t.Fatal(err)
	}
	free()
	send(t, s, "prices.changed", `{"n":100}`)
	waitFor(t, last.Load)
}

func startAt(t time.Time) func(*jetstream.ConsumerConfig) {
	return func(c *jetstream.ConsumerConfig) {
		c.DeliverPolicy, c.OptStartTime = jetstream.DeliverByStartTimePolicy, &t
	}
}

func TestADurableSubscriptionCanReplayStoredMessages(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("payments.>"))
	var existing, all, since atomic.Int64
	record := func(got *atomic.Int64) func(context.Context, order) error {
		return func(_ context.Context, o order) error { got.Add(int64(o.N)); return nil }
	}
	if err := listen(t, s, client, Subscribe("payments.received", record(&existing)).Durable("existing"))(); err != nil {
		t.Fatal(err)
	}
	if err := PublishDurable(client.Context(), "payments.received", order{N: 1}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	from := time.Now()
	if err := PublishDurable(client.Context(), "payments.received", order{N: 2}); err != nil {
		t.Fatal(err)
	}

	listen(t, s, client,
		Subscribe("payments.received", record(&existing)).Durable("existing"),
		Subscribe("payments.received", record(&all)).Durable("all"),
		Subscribe("payments.received", record(&since)).Durable("since").Configure(startAt(from)))
	waitFor(t, func() bool { return existing.Load() >= 3 && all.Load() >= 3 && since.Load() >= 2 })
	time.Sleep(100 * time.Millisecond)
	if existing.Load() != 3 || all.Load() != 3 || since.Load() != 2 {
		t.Errorf("the consumers handled messages that add up to %d, %d, and %d, want 3, 3, and 2", existing.Load(), all.Load(), since.Load())
	}
}

func TestInvalidNamesAndConsumerSettingsAreRefused(t *testing.T) {
	h := func(context.Context, order) error { return nil }
	for _, sub := range []Subscription{
		Subscribe("a", h).Queue(""),
		Subscribe("a", h).Durable(""),
		Subscribe("a", h).Durable("a").Configure(func(c *jetstream.ConsumerConfig) { c.DeliverSubject = "out" }),
		Subscribe("a", h).Bind("PAY", ""),
		Subscribe("a", h).Bind("", "a"),
		Subscribe("a", h).Durable("a").Tries(0),
		Subscribe("a", h).Durable("a").Backoff(),
		Subscribe("a", h).Durable("a").Backoff(time.Second, -time.Second),
		Subscribe("a", h).Durable("a").Configure(func(c *jetstream.ConsumerConfig) { c.MaxDeliver = -2 }),
		Subscribe("a", h).Durable("a").Configure(func(c *jetstream.ConsumerConfig) { c.HeadersOnly = true }),
		Subscribe("a", h).Durable("a").Configure(func(c *jetstream.ConsumerConfig) { c.AckWait = 2 * time.Nanosecond }),
		Subscribe("a", h).Durable("a").Configure(func(c *jetstream.ConsumerConfig) { c.BackOff = []time.Duration{time.Second, time.Nanosecond} }),
	} {
		if _, err := newListen(nil, []Subscription{sub}, nil); err == nil {
			t.Errorf("%+v is allowed, want an error", sub)
		}
	}

	for _, missing := range []Subscription{nil, (*LiveSubscription)(nil)} {
		subs := []Subscription{Subscribe("a", h), missing}
		if _, err := newListen(nil, subs, nil); err == nil || !strings.Contains(err.Error(), "Config.Subscriptions[1]") {
			t.Errorf("got %v, want an error that names Config.Subscriptions[1]", err)
		}
		if _, err := newListen(nil, nil, []Service{{Name: "billing", Subscriptions: subs}}); err == nil || !strings.Contains(err.Error(), "Config.Services[0].Subscriptions[1]") {
			t.Errorf("got %v, want an error that names Config.Services[0].Subscriptions[1]", err)
		}
	}
}

func TestEveryKindOfSubscriptionKeepsItsSettings(t *testing.T) {
	h := func(context.Context, order) error { return nil }
	reply := func(context.Context, order) (order, error) { return order{}, nil }
	for name, sub := range map[string]Subscription{
		"live":    Subscribe("a", h).Strict().Concurrency(3),
		"queue":   Subscribe("a", h).Queue("q").Strict().Concurrency(3),
		"durable": Subscribe("a", h).Durable("a").Strict().Concurrency(3),
		"bound":   Subscribe("a", h).Bind("PAY", "a").Strict().Concurrency(3),
		"reply":   Reply("a", reply).Strict().Concurrency(3),
	} {
		l, err := newListen(nil, []Subscription{sub}, nil)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if got := l.subscriptions[0]; !got.strict || got.concurrency != 3 {
			t.Errorf("%s has strict %v and concurrency %d, want true and 3", name, got.strict, got.concurrency)
		}
	}

	unlimited := Subscribe("a", h).Durable("a").Configure(func(c *jetstream.ConsumerConfig) { c.MaxDeliver = -1 })
	if _, err := newListen(nil, []Subscription{unlimited}, nil); err != nil {
		t.Errorf("unlimited retries are refused: %v", err)
	}
}

// logs records the messages that the default logger writes.
type logs struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *logs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

func TestASubscriptionThatFallsBehindLogsAWarning(t *testing.T) {
	written := &logs{}
	defaultLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(written, nil)))
	t.Cleanup(func() { slog.SetDefault(defaultLogger) })
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()})
	nc, err := Connection(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	defer close(release)
	sub, err := nc.Subscribe("orders.created", func(*nats.Msg) { <-release })
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.SetPendingLimits(1, -1); err != nil {
		t.Fatal(err)
	}

	send(t, s, "orders.created", `{"n":1}`, `{"n":2}`, `{"n":3}`, `{"n":4}`)
	waitFor(t, func() bool { return strings.Contains(written.String(), "fell behind") })
	if !strings.Contains(written.String(), "subject=orders.created") {
		t.Errorf("the warning is %q, want it to name the subject", written.String())
	}
}

// Processes that create a shared consumer at once with different replay
// times all start, with the start of the one that created it.
func TestProcessesThatCreateAReplayingConsumerAtOnceAllStart(t *testing.T) {
	s := runServer(t)
	// The test makes the stream, so the processes don't update it while
	// others create consumers, which races inside the embedded server.
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "PAYMENTS", Subjects: []string{"payments.>"}}); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"NATS_URL": s.ClientURL()}
	const processes = 4
	for round := range 5 {
		errs := make(chan error, processes)
		var stops sync.WaitGroup
		var cancels []context.CancelFunc
		for i := range processes {
			client := newApp(t, env)
			sub := Subscribe("payments.received", func(context.Context, order) error { return nil }).
				Durable(fmt.Sprintf("replay-%d", round)).Configure(startAt(time.Now().Add(-time.Duration(i+1) * time.Minute)))
			l, err := newListen(laravel.ServicesOf[*conn](client.Context()), []Subscription{sub}, nil)
			if err != nil {
				t.Fatal(err)
			}
			ready := &readyWriter{ready: make(chan struct{})}
			ctx, cancel := context.WithCancel(client.Context())
			cancels = append(cancels, cancel)
			stops.Go(func() {
				done := make(chan error, 1)
				go func() { done <- l.Run(ctx, console.New(nil, io.Discard, ready)) }()
				select {
				case <-ready.ready:
					errs <- nil
					<-done
				case err := <-done:
					errs <- err
				}
			})
		}
		for range processes {
			if err := <-errs; err != nil {
				t.Errorf("a process didn't start: %v", err)
			}
		}
		for _, cancel := range cancels {
			cancel()
		}
		stops.Wait()
	}
}

func TestAMessageThatFailsItsLastTryStaysInAWorkQueue(t *testing.T) {
	for _, mode := range []string{"bind", "durable"} {
		t.Run(mode, func(t *testing.T) {
			s := runServer(t)
			client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()})
			nc := connect(t, s)
			js, err := jetstream.New(nc)
			if err != nil {
				t.Fatal(err)
			}
			stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "PAY", Subjects: []string{"pay.>"}, Retention: jetstream.WorkQueuePolicy})
			if err != nil {
				t.Fatal(err)
			}
			// A failed message must not hold the only slot for the ack wait.
			limits := func(c *jetstream.ConsumerConfig) { c.AckWait, c.MaxDeliver, c.MaxAckPending = time.Minute, 1, 1 }
			sub := Subscribe("pay.received", func(_ context.Context, o order) error {
				if o.N == 2 {
					return Reject(errors.New("bad payment"))
				}
				return errors.New("database unavailable")
			})
			var listened Subscription
			if mode == "bind" {
				cfg := jetstream.ConsumerConfig{Durable: "ledger", FilterSubject: "pay.received", AckPolicy: jetstream.AckExplicitPolicy}
				limits(&cfg)
				if _, err := stream.CreateConsumer(t.Context(), cfg); err != nil {
					t.Fatal(err)
				}
				listened = sub.Bind("PAY", "ledger")
			} else {
				listened = sub.Durable("ledger").Configure(limits)
			}
			exhausted, err := nc.SubscribeSync("$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.PAY.ledger")
			if err != nil {
				t.Fatal(err)
			}
			listen(t, s, client, listened)
			send(t, s, "pay.received", `{"n":1}`, `{"n":2}`)
			if _, err := exhausted.NextMsg(5 * time.Second); err != nil {
				t.Fatalf("no MAX_DELIVERIES advisory: %v", err)
			}
			waitFor(t, func() bool {
				info, err := stream.Info(t.Context())
				return err == nil && info.State.Msgs == 1 && info.State.FirstSeq == 1
			})
		})
	}
}

func TestADurableSubscriptionNeedsOneStream(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()})
	js, err := jetstream.New(connect(t, s))
	if err != nil {
		t.Fatal(err)
	}
	for name, subject := range map[string]string{"ORDERS_EU": "orders.eu.>", "ORDERS_US": "orders.us.>"} {
		if _, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: name, Subjects: []string{subject}}); err != nil {
			t.Fatal(err)
		}
	}
	send(t, s, "orders.eu.new", `{"n":1}`)
	send(t, s, "orders.us.new", `{"n":2}`)
	var got atomic.Int64
	audit := Subscribe("orders.>", func(_ context.Context, o order) error { got.Add(int64(o.N)); return nil }).Durable("audit")
	if err := listenerFailure(t, client, audit); !strings.Contains(err.Error(), "ORDERS_EU, ORDERS_US") {
		t.Fatalf("got %v, want an error that names both streams", err)
	}
	listen(t, s, client, audit.Stream("ORDERS_US"))
	waitFor(t, func() bool { return got.Load() == 2 })
	if err := listenerFailure(t, client, Subscribe("orders.us.new", func(context.Context, order) error { return nil }).Durable("us").Stream("ORDERS_EU")); !strings.Contains(err.Error(), "doesn't store") {
		t.Fatal(err)
	}
	if err := listenerFailure(t, client, audit.Stream("MISSING")); !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Fatal(err)
	}
}

func TestBindReadsAnyConsumerThatTheSubscriptionCovers(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()})
	js, err := jetstream.New(connect(t, s))
	if err != nil {
		t.Fatal(err)
	}
	for _, cfg := range []jetstream.StreamConfig{
		{Name: "PAY", Subjects: []string{"pay.>"}},
		{Name: "PAY_COPY", Mirror: &jetstream.StreamSource{Name: "PAY"}},
		{Name: "RENAMED", Subjects: []string{"in.>"}, SubjectTransform: &jetstream.SubjectTransformConfig{Source: "in.>", Destination: "out.>"}},
	} {
		if _, err := js.CreateStream(t.Context(), cfg); err != nil {
			t.Fatal(err)
		}
	}
	send(t, s, "pay.received", `{"n":1}`)
	send(t, s, "pay.refunded", `{"n":2}`)
	send(t, s, "in.received", `{"n":3}`)
	for _, test := range []struct {
		stream  string
		filters []string
		subject string
		narrow  string
	}{
		{"PAY", nil, "pay.>", "pay.received"},
		{"PAY", []string{"pay.received", "pay.refunded"}, "pay.*", "pay.received"},
		{"PAY_COPY", []string{"pay.received", "pay.refunded"}, "pay.>", "pay.refunded"},
		{"PAY_COPY", nil, "pay.>", ""},
		{"RENAMED", nil, "out.>", ""},
	} {
		name := fmt.Sprintf("reader-%d", len(test.filters))
		if _, err := js.CreateConsumer(t.Context(), test.stream, jetstream.ConsumerConfig{Durable: name, FilterSubjects: test.filters, AckPolicy: jetstream.AckExplicitPolicy}); err != nil {
			t.Fatal(err)
		}
		var got atomic.Int64
		handle := func(_ context.Context, o order) error { got.Add(int64(o.N)); return nil }
		if test.narrow != "" {
			if err := listenerFailure(t, client, Subscribe(test.narrow, handle).Bind(test.stream, name)); !strings.Contains(err.Error(), "doesn't cover") {
				t.Errorf("%s %s: got %v, want a refusal of the narrower subject", test.stream, name, err)
			}
		}
		stop := listen(t, s, client, Subscribe(test.subject, handle).Bind(test.stream, name))
		waitFor(t, func() bool { return got.Load() == 3 })
		if err := stop(); err != nil {
			t.Error(err)
		}
	}
}

func TestADurableFanoutRefusesAWorkQueue(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, func(cfg *Config) {
		cfg.ConfigureEvents = func(c *jetstream.StreamConfig) {
			c.Subjects, c.Retention = []string{"images.>"}, jetstream.WorkQueuePolicy
		}
	})
	sub := Subscribe("images.uploaded", func(context.Context, order) error { return nil }).Durable("images").Fanout()
	if err := listenerFailure(t, client, sub); !strings.Contains(err.Error(), "work queue") {
		t.Fatal(err)
	}
}

func TestANewDurableStartsWithStoredMessagesUnlessConfigured(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("payments.>"))
	if err := PublishDurable(client.Context(), "payments.received", order{N: 1}); err != nil {
		t.Fatal(err)
	}
	var all, latest atomic.Int64
	listen(t, s, client,
		Subscribe("payments.received", func(_ context.Context, o order) error { all.Add(int64(o.N)); return nil }).Durable("all"),
		Subscribe("payments.received", func(_ context.Context, o order) error { latest.Add(int64(o.N)); return nil }).Durable("latest").
			Configure(func(c *jetstream.ConsumerConfig) { c.DeliverPolicy = jetstream.DeliverNewPolicy }))
	send(t, s, "payments.received", `{"n":10}`)
	waitFor(t, func() bool { return all.Load() == 11 && latest.Load() == 10 })
}
