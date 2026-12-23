// Package natstest runs an application's tests against a real NATS server.
//
// [New] starts a server with JetStream inside the test and connects the
// application to it, so subjects, streams, replies and retries behave as they
// do in production:
//
//	func TestAPaidOrderIsShipped(t *testing.T) {
//		client := laraveltest.New(t, bootstrap.Options())
//		nats := natstest.New(t, client)
//		nats.Serve(laravelnats.Reply("shipping.quote", func(context.Context, QuoteRequest) (Quote, error) {
//			return Quote{Cents: 1250}, nil
//		}))
//		nats.Listen()
//
//		client.Post("/orders/42/pay", nil).AssertOK()
//
//		nats.AssertPublished("orders.paid", func(o OrderPaid) bool { return o.OrderID == 42 })
//		nats.AssertHandled("orders.paid")
//		client.AssertDatabaseHas("shipments", db.Values{"order_id": 42})
//	}
package natstest

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"

	laravelnats "github.com/danielmichaels/laravel-nats"
	"github.com/danielmichaels/laravel-nats/internal/testhook"
)

// Server is a NATS server that belongs to one test. It records the messages
// that the application publishes and handles.
type Server struct {
	t      testing.TB
	client client
	server *server.Server
	// wait is how long an assertion waits for a message.
	wait time.Duration

	mu      sync.Mutex
	sent    []testhook.Message
	handled []handled
}

type client interface{ Context() context.Context }

type handled struct {
	subject string
	err     error
}

// New starts a NATS server for t and connects the application that client
// tests to it, in place of the server in its settings. It also turns on
// publishing and requests, which otherwise send nothing in tests. The server has
// no authentication, keeps its data in a temporary directory, opens no port,
// and stops when the test ends.
//
// The application keeps its streams, consumers, inbox prefix and connection
// options. Its server addresses, credentials, TLS, JetStream domain and API
// prefix don't apply. Each stream, bucket and consumer that the package manages,
// or that is created directly on [laravelnats.JetStream], has one replica.
//
// Call New before the application uses NATS. Read or publish as another NATS
// client would with [laravelnats.Connection] and [laravelnats.JetStream], which
// the assertions don't see.
func New(t testing.TB, client interface{ Context() context.Context }) *Server {
	t.Helper()
	s := &Server{t: t, client: client, wait: 5 * time.Second}
	var err error
	s.server, err = server.NewServer(&server.Options{
		ServerName: "natstest",
		DontListen: true,
		JetStream:  true,
		StoreDir:   t.TempDir(),
		NoLog:      true,
		NoSigs:     true,
	})
	if err != nil {
		t.Fatalf("natstest: start the NATS server: %v", err)
	}
	t.Cleanup(func() {
		s.server.Shutdown()
		s.server.WaitForShutdown()
	})
	s.server.Start()
	if !s.server.ReadyForConnections(10 * time.Second) {
		t.Fatal("natstest: the NATS server didn't start")
	}
	err = testhook.Connect(client.Context(), s.server, func(m testhook.Message) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.sent = append(s.sent, m)
	})
	if err != nil {
		t.Fatalf("natstest: %v", err)
	}
	t.Cleanup(func() {
		if !s.outboxIdle() {
			t.Errorf("natstest: the outbox was still publishing %s after the test", s.wait)
		}
		// The application closes its connection only after the server stops,
		// which would log a warning.
		testhook.Disconnect(client.Context())
	})

	return s
}

// Listen runs the application's subscriptions as nats:listen does, until the
// test ends, and returns once they receive messages. Name services to run only
// those, as nats:listen --service does. It doesn't run ticks, so an outbox
// message that failed to publish waits for client.Tick("laravelnats:outbox").
//
// Handlers run while the test does, so wait for one with [Server.AssertHandled]
// before you check what it did. When the test ends, handlers that are running
// finish first. Call [Server.Serve] before Listen, so the services that they
// call are still there.
func (s *Server) Listen(services ...string) {
	s.t.Helper()
	s.listen(s.client, services, func(subject string, err error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.handled = append(s.handled, handled{subject, err})
	})
}

// Serve runs subscriptions as another application on the same server, until
// the test ends. Use it to stand in for the services that the application
// calls:
//
//	nats.Serve(laravelnats.Reply("pricing.quote", func(ctx context.Context, req QuoteRequest) (Quote, error) {
//		return Quote{}, &laravelnats.ReplyError{Code: "sold_out", Description: "Sold out"}
//	}))
//
// The handlers' ctx carries that other application, so they don't share the
// database or services of the one under test. It has no database and doesn't
// read .env or the process environment. The assertions don't see its messages.
func (s *Server) Serve(subscriptions ...laravelnats.Subscription) {
	s.t.Helper()
	other := laraveltest.New(s.t, laravel.Options{
		Env:    config.NewEnv(nil),
		Config: laraveltest.Config(),
		Packages: []laravel.Package{
			laravelnats.Install(func(cfg *laravelnats.Config) { cfg.Subscriptions = subscriptions }),
		},
	})
	if err := testhook.Connect(other.Context(), s.server, func(testhook.Message) {}); err != nil {
		s.t.Fatalf("natstest: %v", err)
	}
	s.listen(other, nil, func(string, error) {})
}

func (s *Server) listen(client client, services []string, handled func(string, error)) {
	s.t.Helper()
	// The test's context ends before its cleanups. Listen has to drain before
	// the services that its handlers call stop.
	ctx, cancel := context.WithCancel(context.WithoutCancel(client.Context()))
	ready, done := make(chan struct{}), make(chan error, 1)
	go func() {
		done <- testhook.Listen(ctx, services, func() { close(ready) }, handled)
	}()
	select {
	case <-ready:
	case err := <-done:
		cancel()
		s.t.Fatalf("natstest: nats:listen didn't start: %v", err)
	}
	s.t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			s.t.Errorf("natstest: nats:listen failed: %v", err)
		}
	})
}

// AssertPublished fails the test unless the application publishes to subject a
// message that decodes into a T and satisfies every match function. It waits
// up to 5 seconds, because a handler or the outbox can publish in the
// background. Requests count too, once they end.
//
// A published message was sent, and a stream can still have dropped it as a
// duplicate. To check what a stream stored, read it with
// [laravelnats.JetStream]. Use [laravelnats.Raw] as T for a message that
// isn't JSON:
//
//	nats.AssertPublished("orders.paid", func(o OrderPaid) bool { return o.OrderID == 42 })
//	nats.AssertPublished[OrderPaid]("orders.paid")
func (s *Server) AssertPublished[T any](subject string, match ...func(T) bool) {
	s.t.Helper()
	var seen []testhook.Message
	if s.eventually(func() bool {
		seen = s.published(subject)
		for _, m := range seen {
			v, err := decode[T](m.Data)
			if err == nil && !slices.ContainsFunc(match, func(ok func(T) bool) bool { return !ok(v) }) {
				return true
			}
		}
		return false
	}) {
		return
	}
	if len(seen) > 0 {
		s.t.Errorf("natstest: no %T published to %s matches; its messages were: %#q", *new(T), subject, bodies(seen))
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var subjects []string
	for _, m := range s.sent {
		subjects = append(subjects, m.Subject)
	}
	s.t.Errorf("natstest: nothing was published to %s; the application published to: %s", subject, list(subjects))
}

// AssertPublishedTimes fails the test unless the application has published to
// subject exactly times times. It waits up to 5 seconds for that many and for
// the outbox to publish what it holds, but not for handlers that could publish
// more. Wait for every one of those first, with [Server.AssertHandledAtLeast].
func (s *Server) AssertPublishedTimes(subject string, times int) {
	s.t.Helper()
	s.eventually(func() bool { return len(s.published(subject)) >= times })
	if got := s.settled(subject); len(got) != times {
		s.t.Errorf("natstest: %d messages were published to %s, not %d: %#q", len(got), subject, times, bodies(got))
	}
}

// AssertNotPublished fails the test if the application has published to
// subject. With match functions, it fails only for a message that satisfies all
// of them, or that doesn't decode into a T. It first waits for the outbox to
// publish what it holds, but not for handlers or for requests that still wait
// for a reply, so wait for those yourself, such as with [Server.AssertHandled].
// Without match functions, T can be any type:
//
//	nats.AssertNotPublished[any]("orders.paid")
//	nats.AssertNotPublished("orders.paid", func(o OrderPaid) bool { return o.OrderID == 13 })
func (s *Server) AssertNotPublished[T any](subject string, match ...func(T) bool) {
	s.t.Helper()
	for _, m := range s.settled(subject) {
		if len(match) == 0 {
			s.t.Errorf("natstest: %#q was published to %s", m.Data, subject)
			continue
		}
		v, err := decode[T](m.Data)
		switch {
		case err != nil:
			s.t.Errorf("natstest: can't match %#q on %s, which doesn't decode into %T: %v", m.Data, subject, v, err)
		case !slices.ContainsFunc(match, func(ok func(T) bool) bool { return !ok(v) }):
			s.t.Errorf("natstest: %#q was published to %s", m.Data, subject)
		}
	}
}

// Published returns the messages that the application has published to subject,
// and fails the test for one that doesn't decode into a T. It waits as
// [Server.AssertNotPublished] does. The order is the order in which the calls
// finished, so it shows the order of sending only when one goroutine sends
// them. A request is recorded when it ends, not when it is sent.
func (s *Server) Published[T any](subject string) []T {
	s.t.Helper()
	var values []T
	for _, m := range s.settled(subject) {
		v, err := decode[T](m.Data)
		if err != nil {
			s.t.Errorf("natstest: %#q on %s doesn't decode into %T: %v", m.Data, subject, v, err)
			continue
		}
		values = append(values, v)
	}
	return values
}

// settled returns the messages on subject once the outbox is idle.
func (s *Server) settled(subject string) []testhook.Message {
	s.t.Helper()
	if !s.outboxIdle() {
		s.t.Errorf("natstest: the outbox was still publishing after %s", s.wait)
	}
	return s.published(subject)
}

func bodies(messages []testhook.Message) []string {
	all := make([]string, len(messages))
	for i, m := range messages {
		all[i] = string(m.Data)
	}
	return all
}

func (s *Server) outboxIdle() bool {
	ctx := s.client.Context()
	return s.eventually(func() bool { return !testhook.Relaying(ctx) })
}

// AssertHandled fails the test unless a handler that [Server.Listen] runs
// succeeds for a message on subject. It waits up to 5 seconds. For several
// messages, use [Server.AssertHandledAtLeast]. It sees the result of the
// handler, not whether its reply reached the caller, so check a reply with
// [laravelnats.Request].
func (s *Server) AssertHandled(subject string) {
	s.t.Helper()
	if !s.eventually(func() bool { return s.successes(subject) > 0 }) {
		s.t.Errorf("natstest: no message on %s was handled; the handlers finished: %s", subject, s.outcomes())
	}
}

// AssertHandledAtLeast fails the test unless handlers succeed times times or
// more for messages on subject. It waits up to 5 seconds. Each subscription
// that receives a message counts.
func (s *Server) AssertHandledAtLeast(subject string, times int) {
	s.t.Helper()
	var got int
	s.eventually(func() bool { got = s.successes(subject); return got >= times })
	if got < times {
		s.t.Errorf("natstest: messages on %s were handled %d times, not at least %d; the handlers finished: %s", subject, got, times, s.outcomes())
	}
}

// AssertFailed fails the test unless a handler that [Server.Listen] runs fails
// for a message on subject with an error that errors.Is matches to target. It
// waits up to 5 seconds. A nil target matches any failure, such as a message
// that doesn't decode. A durable subscription still tries the message again,
// unless the error is a [laravelnats.Reject] or it was the last try.
func (s *Server) AssertFailed(subject string, target error) {
	s.t.Helper()
	if !s.eventually(func() bool {
		return slices.ContainsFunc(s.results(), func(h handled) bool {
			return h.subject == subject && h.err != nil && (target == nil || errors.Is(h.err, target))
		})
	}) {
		s.t.Errorf("natstest: no handler failed on %s with %v; the handlers finished: %s", subject, target, s.outcomes())
	}
}

// published returns a copy of the messages on subject, so matchers run without
// the lock and can't change the record.
func (s *Server) published(subject string) []testhook.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(s.sent), func(m testhook.Message) bool { return m.Subject != subject })
}

func (s *Server) results() []handled {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.handled)
}

// eventually calls ok until it returns true or the wait ends.
func (s *Server) eventually(ok func() bool) bool {
	for deadline := time.Now().Add(s.wait); ; time.Sleep(5 * time.Millisecond) {
		done := ok()
		if done || time.Now().After(deadline) {
			return done
		}
	}
}

func (s *Server) successes(subject string) int {
	n := 0
	for _, h := range s.results() {
		if h.subject == subject && h.err == nil {
			n++
		}
	}
	return n
}

func (s *Server) outcomes() string {
	var lines []string
	for _, h := range s.results() {
		if h.err != nil {
			lines = append(lines, fmt.Sprintf("%s (failed: %v)", h.subject, h.err))
		} else {
			lines = append(lines, h.subject)
		}
	}
	return list(lines)
}

func list(items []string) string {
	if len(items) == 0 {
		return "nothing"
	}
	return strings.Join(items, ", ")
}

func decode[T any](data []byte) (T, error) {
	var v T
	if raw, ok := any(&v).(*laravelnats.Raw); ok {
		*raw = slices.Clone(data)
		return v, nil
	}
	return v, json.Unmarshal(data, &v)
}
