package laravelnats

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"reflect"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nats.go/micro"
	"github.com/nats-io/nuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/event"
	"go.laravel.com/tracing"
	"go.laravel.com/web"
)

type eventFilters func(context.Context, string) (bool, error)

// subscription holds the settings of every kind of [Subscription].
type subscription struct {
	pattern *subjectPattern
	// err is a mistake in the subject or a name, for newListen to return.
	err         error
	subject     string
	queue       string
	fanout      bool
	concurrency int
	strict      bool
	handle      func(ctx context.Context, data []byte, strict bool, filters eventFilters) error
	// reply passes each encoded value to send.
	reply        func(ctx context.Context, msg *nats.Msg, strict bool, send func([]byte) error) error
	streaming    bool
	eventZero    any
	eventFilters eventFilters
	// durable names the JetStream consumer of a durable subscription.
	durable string
	// stream names the stream of a durable subscription. When it is empty,
	// the listener finds the stream by subject.
	stream string
	// bound means that the consumer exists and someone else manages it.
	bound bool
	// tries is how many times a durable subscription handles a message
	// before it gives up, and backoff is the wait before each retry.
	tries   int
	backoff []time.Duration
	// ackWait is how long the server waits for a durable subscription to
	// settle a message. While the process holds a message, it tells the
	// server it is still working every third of it.
	ackWait time.Duration
	// idle is how long the server keeps the consumer of a durable fanout
	// subscription after its process stops reading it.
	idle      time.Duration
	configure func(*jetstream.ConsumerConfig)
	// consumer holds the consumer settings, with the changes of configure,
	// which newListen computes once.
	consumer jetstream.ConsumerConfig
	// service names the [Service] that the subscription is in, if any, and
	// middleware is that service's middleware.
	service    string
	middleware []Middleware
	// endpoint names the reply in service discovery, when its service has
	// a Version.
	endpoint string
}

// fanoutIdle is the default idle time of a durable fanout subscription's
// consumer.
const fanoutIdle = 5 * time.Minute

// permanent is an error that trying the message again can't fix, such as
// a message that doesn't decode.
type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// Reject returns err marked as a bad message, for a handler or listener to
// return when trying the message again can't help, such as a message that
// fails a check. A durable subscription reports the message and drops it
// at once, without retries. [Reply] and [ReplyMany] answer with the code and
// description of a [*ReplyError] that err is or wraps, and otherwise with
// code 400. Reject returns nil when err is nil.
func Reject(err error) error {
	if err == nil {
		return nil
	}

	return permanent{err}
}

// Message describes the incoming NATS message of a handler. Treat Header
// as read-only. Metadata is set only for a durable subscription.
type Message struct {
	Subject  string
	Header   nats.Header
	Metadata *jetstream.MsgMetadata
}

type messageKey struct{}

// MessageFrom returns the incoming message in a [Subscribe], [Reply]
// or [ReplyMany] handler, or in a listener for an [Event]. It reports false
// outside a handler.
func MessageFrom(ctx context.Context) (Message, bool) {
	m, ok := ctx.Value(messageKey{}).(Message)
	return m, ok
}

// Subscribe returns a [Subscription] that decodes each message on subject
// from JSON into a T and calls handle with it. Use [Raw] as T for a payload
// that isn't JSON. subject may have wildcards,
// such as orders.>. The handler's ctx carries the application, as a
// listener's does. A message that doesn't decode, and an error that handle
// returns, are reported, and the message isn't delivered again.
func Subscribe[T any](subject string, handle func(ctx context.Context, msg T) error) LiveSubscription {
	return subscribeJSON(subject, func(ctx context.Context, msg T, _ eventFilters) error { return handle(ctx, msg) })
}

func subscribeJSON[T any](subject string, handle func(context.Context, T, eventFilters) error) LiveSubscription {
	s := subscriptionFor(subject)
	s.handle = func(ctx context.Context, data []byte, strict bool, filters eventFilters) error {
		msg, err := decodeBody[T](data, strict)
		if err != nil {
			return permanent{err}
		}
		return handle(ctx, msg, filters)
	}
	return LiveSubscription{s}
}

// Event returns a [Subscription] that decodes each message on subject from
// JSON into a T and dispatches it as an application event, so the
// application's listeners for T handle it:
//
//	laravelnats.Event[events.OrderProcessed]("orders.processed")
//
// The listener refuses to start if T's zero value publishes to a subject
// it receives, or to a pattern such as orders.{id}.shipped when it receives
// every subject of the pattern. It also checks each decoded event against the
// current filters before dispatch, because the publishing subject can depend on
// the data, and rejects one whose values don't fit the pattern.
func Event[T any](subject string) LiveSubscription {
	s := subscribeJSON(subject, func(ctx context.Context, e T, current eventFilters) error {
		m, _ := MessageFrom(ctx)
		if err := checkEventLoop(ctx, e, current, m.Subject); err != nil {
			return err
		}
		return event.Dispatch(ctx, e)
	}).s
	var zero T
	if t := reflect.TypeFor[T](); t.Kind() == reflect.Pointer {
		// A nil pointer can't call a PublishOn or PublishDurableOn with a
		// value receiver.
		zero = reflect.New(t.Elem()).Interface().(T)
	}
	switch any(zero).(type) {
	case Publishable, DurablePublishable:
		s.eventZero = zero
	}

	return LiveSubscription{s}
}

func checkEventLoop(ctx context.Context, e any, receives eventFilters, incoming string) error {
	on, err := eventSubject(e)
	if err != nil || on == "" {
		return Reject(err)
	}
	subject := on
	if strings.ContainsAny(on, "{}") {
		if incoming == "" {
			p, err := compilePattern(on)
			if err != nil {
				return fmt.Errorf("%w, which the event %T publishes to", err, e)
			}
			// The zero value has no tokens yet. When the filters cover only
			// some of the pattern's subjects, each message decides.
			subject = p.filter
		} else {
			if subject, err = expandSubject(on, e); err != nil {
				return Reject(err)
			}
		}
	}
	loop := subject == incoming
	if !loop {
		if loop, err = receives(ctx, subject); err != nil {
			return err
		}
	}
	if loop {
		return Reject(fmt.Errorf("laravelnats: the event %T publishes to %s, which the subscription receives: publish it to another subject", e, subject))
	}
	return nil
}

// Service is a named group of subscriptions in Config.Services, so one
// binary can run separate roles. nats:listen runs every service and every
// subscription in Config.Subscriptions. nats:listen --service=Name runs
// only the subscriptions of that service.
//
// A service doesn't change the subjects, queue groups or durable consumers
// of its subscriptions. A plain subscription receives a copy in every
// process that runs the service.
type Service struct {
	// Name selects the service in nats:listen --service=Name. Use letters,
	// digits, - and _.
	Name string
	// Subscriptions are the subscriptions of the service.
	Subscriptions []Subscription
	// Middleware runs around each message of the service's subscriptions,
	// in nats:listen with or without --service. The first entry runs
	// outermost. Subscriptions in Config.Subscriptions and direct calls of
	// a handler don't run it.
	Middleware []Middleware
	// Version advertises the service to NATS service discovery, such as
	// nats micro ls, when set. Use a semantic version such as 1.2.0. Each
	// nats:listen process that runs the service is one instance, and its
	// Reply and ReplyMany subscriptions are the endpoints.
	Version string
	// Description and Metadata are returned by $SRV.INFO. They need Version.
	Description string
	Metadata    map[string]string
}

// Middleware runs around one message of a [Service]. It starts before the
// message is decoded. next runs the inner middleware and the handler, and
// returns their first failure. ctx carries [MessageFrom] and, in a reply,
// [ReplyHeaders]. Call next once and synchronously with ctx or a context
// derived from it, or return an error without calling it. A second call
// returns an error and runs nothing. Returning nil without calling next is
// a failure.
//
// The listener keeps the first failure, with its [ReplyError] or [Reject]
// classification, even when a middleware returns nil or another error. It
// reports another error separately. To only observe the work, return the
// error from next. An error or panic after the work succeeds makes [Reply]
// send an error instead of the value, ends a [ReplyMany] stream with an
// error, and is reported without a retry of a durable message.
type Middleware func(ctx context.Context, next func(ctx context.Context) error) error

var (
	errNextUsed    = errors.New("the middleware called next more than once")
	errNextSkipped = errors.New("the middleware returned nil without calling next")
)

// cleanupError is the error of a middleware after the handler succeeded.
type cleanupError struct{ err error }

func (e *cleanupError) Error() string {
	return "a middleware failed after the handler: " + e.err.Error()
}
func (e *cleanupError) Unwrap() error { return e.err }

// run calls work inside middleware, the first entry outermost, and
// returns the first failure. A failure after work succeeds is a
// *cleanupError. report gets each later error that differs from it.
func run(ctx context.Context, middleware []Middleware, work func(context.Context) error, report func(error)) error {
	var failure error
	var layer func(ctx context.Context, i int) error
	layer = func(ctx context.Context, i int) error {
		if i == len(middleware) {
			failure = recovered("handler", func() error { return work(ctx) })
			return failure
		}
		var used atomic.Bool
		done := make(chan struct{})
		next := func(ctx context.Context) error {
			if !used.CompareAndSwap(false, true) {
				return errNextUsed
			}
			defer close(done)
			return layer(ctx, i+1)
		}
		err := recovered("middleware", func() error { return middleware[i](ctx, next) })
		called := !used.CompareAndSwap(false, true)
		if called {
			// A middleware that left next running in a goroutine still
			// holds the delivery until the work ends.
			<-done
		}
		switch {
		case !called && err == nil:
			failure = errNextSkipped
		case !called:
			failure = err
		case err == nil:
		case failure == nil:
			failure = &cleanupError{err}
		default:
			if extra, _ := withoutFailure(err, failure); extra != nil {
				report(&cleanupError{extra})
			}
		}
		return failure
	}
	return layer(ctx, 0)
}

// A middleware can wrap next's failure or join it with cleanup errors.
// Only the other branches of a join need a separate report.
func withoutFailure(err, failure error) (error, bool) {
	for current := err; current != nil; current = errors.Unwrap(current) {
		// Comparing two errors of a slice type panics, so compare their
		// contents instead.
		same := false
		if reflect.ValueOf(current).Comparable() {
			same = current == failure
		} else {
			same = reflect.DeepEqual(current, failure)
		}
		if same {
			return nil, true
		}
		if joined, ok := current.(interface{ Unwrap() []error }); ok {
			var extra []error
			var removed bool
			for _, child := range joined.Unwrap() {
				other, found := withoutFailure(child, failure)
				removed = removed || found
				extra = append(extra, other)
			}
			if removed {
				return errors.Join(extra...), true
			}
		}
	}
	return err, false
}

// listenCommand is nats:listen, which runs the application's subscriptions
// until the process is told to stop.
type listenCommand struct {
	conn          *conn
	subscriptions []subscription
	// services are the names of the services, and selected are the names
	// that --service gave. Without selected, nats:listen runs every
	// subscription.
	services []string
	selected []string
	// advertised are the services with a Version.
	advertised []Service
}

// newListen returns nats:listen for subscriptions and the subscriptions of
// services, with each queue group resolved, or an error that names the
// subscription or service to fix.
func newListen(c *conn, subscriptions []Subscription, services []Service) (*listenCommand, error) {
	l := &listenCommand{conn: c}
	all := specs(subscriptions)
	for i, svc := range services {
		switch {
		case !bucketName.MatchString(svc.Name):
			return nil, fmt.Errorf("laravelnats: Config.Services[%d] is named %q: use letters, digits, - and _", i, svc.Name)
		case slices.Contains(l.services, svc.Name):
			return nil, fmt.Errorf("laravelnats: two services are named %s: give each its own name", svc.Name)
		case len(svc.Subscriptions) == 0:
			return nil, fmt.Errorf("laravelnats: the service %s has no subscriptions: add them, or remove the service", svc.Name)
		}
		if k := slices.IndexFunc(svc.Middleware, func(m Middleware) bool { return m == nil }); k >= 0 {
			return nil, fmt.Errorf("laravelnats: Config.Services[%d].Middleware[%d] is nil: remove it", i, k)
		}
		switch {
		case svc.Version != "" && !serviceVersion.MatchString(svc.Version):
			return nil, fmt.Errorf("laravelnats: the service %s has the version %q: use a semantic version such as 1.0.0", svc.Name, svc.Version)
		case svc.Version == "" && (svc.Description != "" || len(svc.Metadata) > 0):
			return nil, fmt.Errorf("laravelnats: the service %s has a description or metadata but no version: set Version to advertise it", svc.Name)
		case svc.Version != "":
			l.advertised = append(l.advertised, svc)
		}
		l.services = append(l.services, svc.Name)
		first := len(all)
		for j, s := range specs(svc.Subscriptions) {
			if (s.handle == nil && s.reply == nil) || s.subject == "" {
				return nil, fmt.Errorf("laravelnats: Config.Services[%d].Subscriptions[%d] has no subject: make it with laravelnats.Subscribe", i, j)
			}
			s.service = svc.Name
			s.middleware = slices.Clone(svc.Middleware)
			all = append(all, s)
		}
		if svc.Version != "" {
			// Only explicit queues belong in endpoint names, even when they match the default.
			nameEndpoints(all[first:])
		}
	}
	queues := map[[2]string]bool{}
	for i, s := range all {
		switch {
		case s.err != nil:
			return nil, s.err
		case (s.handle == nil && s.reply == nil) || s.subject == "":
			return nil, fmt.Errorf("laravelnats: Config.Subscriptions[%d] has no subject: make it with laravelnats.Subscribe", i)
		case s.concurrency < 1:
			return nil, fmt.Errorf("laravelnats: the subscription to %s has a concurrency of %d: give it 1 or more", s.subject, s.concurrency)
		case s.durable != "" && !s.bound && s.tries < 1:
			return nil, fmt.Errorf("laravelnats: the durable subscription to %s has %d tries: give it 1 or more, or set MaxDeliver to -1 in Configure for no limit", s.subject, s.tries)
		case s.durable != "" && !s.bound && (len(s.backoff) == 0 || slices.Min(s.backoff) < 0):
			return nil, fmt.Errorf("laravelnats: Backoff on the durable subscription to %s needs one or more waits of 0 or longer", s.subject)
		case s.durable != "" && !s.bound:
			if s.fanout && s.idle == 0 {
				s.idle = fanoutIdle
			}
			cfg, err := s.consumerConfig()
			if err != nil {
				return nil, err
			}
			if err := s.deliverySettings(cfg); err != nil {
				return nil, err
			}
		case s.fanout && s.queue != "":
			return nil, fmt.Errorf("laravelnats: the subscription to %s fans out and has the queue group %s: choose one", s.subject, s.queue)
		case s.reply != nil && !s.fanout && s.queue == "":
			s.queue = micro.DefaultQueueGroup
		}
		if s.eventZero != nil && s.durable == "" {
			filter := s.subject
			s.eventFilters = func(_ context.Context, subject string) (bool, error) {
				return server.SubjectMatchesFilter(subject, filter), nil
			}
			if err := checkEventLoop(context.Background(), s.eventZero, s.eventFilters, ""); err != nil {
				return nil, err
			}
		}
		if s.queue != "" {
			key := [2]string{s.subject, s.queue}
			if queues[key] {
				return nil, fmt.Errorf("laravelnats: two subscriptions to %s share the queue group %s, so each would get only some messages: give one another group with Queue", s.subject, s.queue)
			}
			queues[key] = true
		}
		l.subscriptions = append(l.subscriptions, s)
	}

	return l, nil
}

// natsName converts a subject or queue to an endpoint name.
func natsName(name string) string {
	return strings.Map(func(r rune) rune {
		if 'a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, name)
}

func (*listenCommand) Name() string { return "nats:listen" }

func (*listenCommand) Description() string {
	return "Handle the messages of the NATS subscriptions"
}

func (*listenCommand) LongRunning() bool { return true }

func (*listenCommand) WithTicks() bool { return true }

// Flags adds --service, which selects the services to run and refuses a
// name that no service has.
func (l *listenCommand) Flags(flags *flag.FlagSet) {
	flags.Func("service", "Run only the subscriptions of the service `name`. Repeat it to run more services", func(name string) error {
		switch {
		case len(l.services) == 0:
			return errors.New("the app has no services: add them to Config.Services")
		case !slices.Contains(l.services, name):
			return fmt.Errorf("the app has no service named %q: use one of %s", name, strings.Join(l.services, ", "))
		}
		l.selected = append(l.selected, name)

		return nil
	})
}

// Run subscribes, then handles messages until ctx ends. It then drains
// each subscription, so the messages the process already received are
// handled, and returns once every handler finishes.
func (l *listenCommand) Run(ctx context.Context, c *console.Console) error {
	if len(l.subscriptions) == 0 {
		return errors.New("laravelnats: there are no subscriptions: add them to Config.Subscriptions or Config.Services in laravelnats.Install")
	}
	subscriptions := l.subscriptions
	if len(l.selected) > 0 {
		subscriptions = slices.DeleteFunc(slices.Clone(subscriptions), func(s subscription) bool {
			return !slices.Contains(l.selected, s.service)
		})
	}
	nc, err := l.conn.get()
	if err != nil {
		return err
	}

	if err := l.conn.eventStream(ctx, nc); err != nil {
		return err
	}
	closed := nc.StatusChanged(nats.CLOSED)
	defer nc.RemoveStatusListener(closed)
	failed := make(chan error, 1)
	prepared, err := l.conn.prepareReaders(ctx, nc, subscriptions, failed)
	if err != nil {
		return err
	}

	// Handlers keep the application but not the cancellation, so a handler
	// that is running when the process is told to stop can finish.
	work := context.WithoutCancel(ctx)
	var running sync.WaitGroup
	stops := make([]func(), 0, len(subscriptions))
	var readers []*reader
	defer func() {
		// Without a server, each drain and removal waits for a timeout, so
		// they run at once.
		var stopping sync.WaitGroup
		for _, stop := range stops {
			stopping.Go(stop)
		}
		stopping.Wait()
		running.Wait()
		for _, r := range readers {
			stopping.Go(func() { r.remove(work) })
		}
		stopping.Wait()
	}()
	discoveries := map[string]*discovery{}
	for _, svc := range l.advertised {
		if len(l.selected) == 0 || slices.Contains(l.selected, svc.Name) {
			discoveries[svc.Name] = newDiscovery(svc)
		}
	}
	before := nc.LastError()
	for i, s := range subscriptions {
		slots := make(chan struct{}, s.concurrency)
		start := func(handle func()) {
			slots <- struct{}{}
			running.Go(func() {
				defer func() { <-slots }()
				handle()
			})
		}
		if r := prepared[i]; r != nil {
			r.handle = func(msg jetstream.Msg, settled func(finished bool)) {
				release := hold(r.s, msg)
				start(func() { settled(settle(work, r.s, msg, release)) })
			}
			if err := r.start(ctx, false); err != nil {
				return err
			}
			r.watch.Go(func() { r.recreate(ctx) })
			readers = append(readers, r)
			stops = append(stops, r.stop)
			continue
		}
		d := discoveries[s.service]
		var endpoint *micro.EndpointStats
		if d != nil && s.endpoint != "" {
			endpoint = d.add(s)
		}
		sub, err := nc.QueueSubscribe(s.subject, s.queue, func(msg *nats.Msg) {
			if s.streaming && msg.Reply == "" {
				return
			}
			start(func() {
				began := time.Now()
				var header nats.Header
				if s.reply != nil && l.conn.propagateTraces {
					header = msg.Header
				}
				ctx, span := startDelivery(work, s, header)
				defer span.End()
				if s.reply != nil {
					err := respond(ctx, s, msg)
					if err != nil {
						span.SetStatus(codes.Error, "reply failed")
					}
					if endpoint != nil {
						if msg.Reply == "" {
							// No caller got the error...
							err = nil
						}
						d.record(endpoint, time.Since(began), err)
					}
					return
				}
				if err := handle(ctx, s, msg.Data, Message{Subject: msg.Subject, Header: msg.Header}); err != nil {
					span.SetStatus(codes.Error, failedStatus(err))
					laravel.Report(logContext(ctx), fmt.Errorf("laravelnats: handle a message on %s: %w", msg.Subject, err))
				}
			})
		})
		if err != nil {
			return fmt.Errorf("laravelnats: subscribe to %s: %w", s.subject, err)
		}
		stops = append(stops, func() {
			closed := sub.StatusChanged(nats.SubscriptionClosed)
			if sub.Drain() == nil {
				<-closed
			}
		})
	}
	if err := nc.Flush(); err != nil {
		return fmt.Errorf("laravelnats: subscribe: %w", err)
	}
	// NATS sends subscription denials before the flush reply. The client
	// records them on the shared connection, not in QueueSubscribe's error.
	if err := nc.LastError(); errors.Is(err, nats.ErrPermissionViolation) && err != before {
		for _, s := range subscriptions {
			if s.durable == "" && strings.Contains(err.Error(), fmt.Sprintf("Subscription to %q", s.subject)) {
				return fmt.Errorf("laravelnats: subscribe: %w", err)
			}
		}
	}
	if len(discoveries) > 0 {
		before := nc.LastError()
		stop, err := listenDiscovery(work, nc, discoveries)
		if err != nil {
			return err
		}
		defer stop()
		if err := nc.Flush(); err != nil {
			return fmt.Errorf("laravelnats: subscribe to service discovery: %w", err)
		}
		if err := nc.LastError(); errors.Is(err, nats.ErrPermissionViolation) && err != before && strings.Contains(err.Error(), "$SRV") {
			return fmt.Errorf("laravelnats: subscribe to service discovery: allow $SRV.> or remove the service's Version: %w", err)
		}
	}
	if len(l.selected) > 0 {
		c.Infof("Listening to %d NATS subscriptions of %s.", len(stops), strings.Join(l.selected, ", "))
	} else {
		c.Infof("Listening to %d NATS subscriptions.", len(stops))
	}
	select {
	case <-ctx.Done():
		return nil
	case <-closed:
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("laravelnats: the NATS connection closed, so nats:listen gets no more messages: %w", cmp.Or(nc.LastError(), nats.ErrConnectionClosed))
	case err := <-failed:
		return err
	}
}

// reader reads the consumer of a durable subscription. When the server
// deletes the consumer, such as the consumer of a fanout subscription whose
// process was away longer than its idle time, the reader creates it again.
type reader struct {
	js     jetstream.JetStream
	stream string
	s      subscription
	bound  jetstream.Consumer
	fatal  chan<- error
	// name is the consumer's name, which for a fanout subscription is
	// unique to the process.
	name   string
	handle func(msg jetstream.Msg, settled func(finished bool))
	check  chan struct{}
	done   chan struct{}
	watch  sync.WaitGroup

	mu sync.Mutex
	cc jetstream.ConsumeContext
	// lost is true after the server says it deleted the consumer that cc
	// reads. The client then stops cc, even if another process creates the
	// consumer again.
	lost     bool
	progress *progress
}

// progress is how far a fanout consumer got in one stream. A fanout consumer
// created again starts after the oldest message the process hasn't finished.
// A stream created again counts from 1, so it gets a new progress.
type progress struct {
	// created is when the stream was created.
	created time.Time
	// last is the stream sequence of the newest message that the consumer
	// delivered, and unsettled holds the sequences that it delivered but
	// the process hasn't finished.
	last      uint64
	unsettled map[uint64]bool
}

// Resolve stream-scoped names before any handler can receive a message.
func (c *conn) prepareReaders(ctx context.Context, nc *nats.Conn, subs []subscription, fatal chan<- error) (map[int]*reader, error) {
	readers := make(map[int]*reader)
	seen := map[[2]string]bool{}
	var js jetstream.JetStream
	for i, s := range subs {
		if s.durable == "" {
			continue
		}
		if js == nil {
			var err error
			js, err = c.jetStream(nc)
			if err != nil {
				return nil, err
			}
		}
		stream, err := s.findStream(ctx, js)
		if err != nil {
			return nil, err
		}
		r := &reader{
			js: js, stream: stream, s: s, name: s.durable, fatal: fatal,
			check: make(chan struct{}, 1), done: make(chan struct{}),
		}
		if s.fanout {
			r.name += "_" + nuid.Next()
		}
		key := [2]string{stream, r.name}
		if seen[key] {
			return nil, fmt.Errorf("laravelnats: two subscriptions use consumer %s on stream %s: give each its own name", r.name, stream)
		}
		seen[key] = true
		if s.bound {
			r.bound, err = js.Consumer(ctx, stream, r.name)
			if err != nil {
				return nil, fmt.Errorf("laravelnats: bind to consumer %s on stream %s: %w", r.name, stream, err)
			}
			cfg := r.bound.CachedInfo().Config
			if err := r.checkDurable(cfg); err != nil {
				return nil, err
			}
			if cfg.AckPolicy != jetstream.AckExplicitPolicy || cfg.HeadersOnly {
				return nil, fmt.Errorf("laravelnats: Bind needs explicit acknowledgements and message bodies on consumer %s", r.name)
			}
			if err := r.s.deliverySettings(cfg); err != nil {
				return nil, err
			}
			if err := r.checkBinding(ctx); err != nil {
				return nil, err
			}
		}
		if s.eventZero != nil {
			if err := r.checkFilterAccess(ctx, c); err != nil {
				return nil, err
			}
			if err := checkEventLoop(ctx, s.eventZero, r.startupFilters, ""); err != nil {
				return nil, err
			}
			r.s.eventFilters = r.currentFilters
		}
		readers[i] = r
	}
	return readers, nil
}

// findStream returns the stream that s names, or else the only stream that
// stores messages on its subject.
func (s subscription) findStream(ctx context.Context, js jetstream.JetStream) (string, error) {
	if s.stream != "" {
		return s.stream, s.checkStream(ctx, js, s.stream)
	}
	var names []string
	streams := js.StreamNames(ctx, jetstream.WithStreamListSubject(s.subject))
	for name := range streams.Name() {
		names = append(names, name)
	}
	if err := streams.Err(); err != nil {
		return "", fmt.Errorf("laravelnats: find the stream that stores %s: %w", s.subject, err)
	}
	switch len(names) {
	case 0:
		return "", fmt.Errorf("laravelnats: no stream stores %s, which the durable subscription %s reads: add the subject in Config.ConfigureEvents, or create a stream for it", s.subject, s.durable)
	case 1:
		return names[0], s.checkStream(ctx, js, names[0])
	}
	slices.Sort(names)

	return "", fmt.Errorf("laravelnats: the streams %s all store messages on %s, and the durable subscription %s reads only one: choose it with Stream, and add a subscription for each other stream", strings.Join(names, ", "), s.subject, s.durable)
}

// checkStream returns an error when the stream name can't serve the durable
// subscription s. It reads the stream only for Stream and Fanout, so other
// subscriptions need no permission for it.
func (s subscription) checkStream(ctx context.Context, js jetstream.JetStream, name string) error {
	if s.bound || s.stream == "" && !s.fanout {
		return nil
	}
	stream, err := js.Stream(ctx, name)
	if err != nil {
		return fmt.Errorf("laravelnats: read the stream %s of the durable subscription %s: %w", name, s.durable, err)
	}
	cfg := stream.CachedInfo().Config
	if s.fanout && cfg.Retention == jetstream.WorkQueuePolicy {
		return fmt.Errorf("laravelnats: the durable subscription %s fans out, but the stream %s is a work queue, which gives each message to one consumer: remove Fanout", s.durable, name)
	}
	if subjects := listedSubjects(cfg); len(subjects) > 0 && !slices.ContainsFunc(subjects, func(stored string) bool {
		return server.SubjectsCollide(stored, s.subject)
	}) {
		return fmt.Errorf("laravelnats: the stream %s doesn't store %s, which the durable subscription %s reads: choose another stream", name, s.subject, s.durable)
	}
	return nil
}

// listedSubjects returns the subjects of every message in a stream, or nil
// when its configuration doesn't tell, as for a mirror.
func listedSubjects(cfg jetstream.StreamConfig) []string {
	if cfg.Mirror != nil || len(cfg.Sources) > 0 || cfg.SubjectTransform != nil {
		return nil
	}
	return cfg.Subjects
}

// start creates or updates the consumer and reads it. When resume is set,
// the server deleted the consumer, and a fanout consumer starts after the
// messages the process finished, or with the first message of a new stream.
func (r *reader) start(ctx context.Context, resume bool) error {
	cfg := r.s.consumer
	cfg.Durable = r.name
	consumer := r.bound
	var err error
	var p *progress
	if r.s.fanout {
		if p, err = r.streamProgress(ctx); err != nil {
			return err
		}
		if resume {
			r.mu.Lock()
			cfg.DeliverPolicy, cfg.OptStartSeq, cfg.OptStartTime = jetstream.DeliverByStartSequencePolicy, p.finished()+1, nil
			r.mu.Unlock()
		}
		// Each process has its own consumer, which it can create again, so
		// one replica is enough.
		cfg.Replicas = 1
		consumer, err = r.js.CreateOrUpdateConsumer(ctx, r.stream, cfg)
	} else if consumer == nil {
		consumer, err = r.shared(ctx, cfg)
	}
	if err != nil {
		return fmt.Errorf("laravelnats: create the consumer %s on the stream %s: %w", r.name, r.stream, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if p != nil && !resume {
		p.last = consumer.CachedInfo().Delivered.Stream
	}
	batch := r.s.concurrency
	if cfg.MaxRequestBatch > 0 {
		batch = min(batch, cfg.MaxRequestBatch)
	}
	opts := []jetstream.PullConsumeOpt{jetstream.PullMaxMessages(batch), jetstream.ConsumeErrHandler(r.failed)}
	if cfg.MaxRequestExpires > 0 {
		opts = append(opts, jetstream.PullExpiry(min(cfg.MaxRequestExpires, jetstream.DefaultExpires)))
	}
	cc, err := consumer.Consume(func(msg jetstream.Msg) { r.receive(msg, p) }, opts...)
	if err != nil {
		return fmt.Errorf("laravelnats: read the consumer %s: %w", r.name, err)
	}
	if r.cc != nil {
		r.cc.Stop()
	}
	r.cc, r.lost, r.progress = cc, false, p

	return nil
}

// streamProgress returns the progress in the stream as it is now, which is
// new when someone deleted the stream and created it again.
func (r *reader) streamProgress(ctx context.Context) (*progress, error) {
	stream, err := r.js.Stream(ctx, r.stream)
	if err != nil {
		return nil, fmt.Errorf("laravelnats: read the stream %s of the durable subscription %s: %w", r.stream, r.s.durable, err)
	}
	created := stream.CachedInfo().Created
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.progress != nil && r.progress.created.Equal(created) {
		return r.progress, nil
	}

	return &progress{created: created, unsettled: map[uint64]bool{}}, nil
}

// consumerConfig returns the consumer settings of the durable subscription
// s, with the changes of its Configure callback.
func (s subscription) consumerConfig() (jetstream.ConsumerConfig, error) {
	cfg := jetstream.ConsumerConfig{
		Durable:           s.durable,
		FilterSubject:     s.subject,
		DeliverPolicy:     jetstream.DeliverAllPolicy,
		AckPolicy:         jetstream.AckExplicitPolicy,
		AckWait:           s.ackWait,
		MaxDeliver:        s.tries,
		InactiveThreshold: s.idle,
	}
	if s.configure == nil {
		return cfg, nil
	}
	s.configure(&cfg)
	if cfg.HeadersOnly {
		return cfg, fmt.Errorf("laravelnats: the durable subscription to %s needs the message body: disable HeadersOnly", s.subject)
	}
	if cfg.DeliverSubject != "" {
		return cfg, fmt.Errorf("laravelnats: Configure on the durable subscription to %s sets DeliverSubject, which makes a push consumer: leave it unset, because the listener pulls messages", s.subject)
	}
	if cfg.Durable != s.durable || cfg.AckPolicy != jetstream.AckExplicitPolicy || cfg.MaxDeliver < -1 {
		return cfg, fmt.Errorf("laravelnats: Configure on the durable subscription to %s changes Durable or AckPolicy, or sets MaxDeliver below -1: keep them", s.subject)
	}
	if len(cfg.FilterSubjects) > 0 && cfg.FilterSubject == s.subject {
		// The server refuses a consumer with both fields.
		cfg.FilterSubject = ""
	}

	return cfg, nil
}

func (s *subscription) deliverySettings(cfg jetstream.ConsumerConfig) error {
	s.consumer = cfg
	s.tries, s.ackWait = cfg.MaxDeliver, cfg.AckWait
	if len(cfg.BackOff) > 0 {
		s.ackWait = slices.Min(cfg.BackOff)
	}
	if s.ackWait/3 <= 0 {
		return fmt.Errorf("laravelnats: the durable subscription to %s needs an AckWait or BackOff entries of at least 3 ns to report progress", s.subject)
	}
	return nil
}

func (r *reader) checkDurable(cfg jetstream.ConsumerConfig) error {
	if cfg.Durable != r.name {
		return fmt.Errorf("laravelnats: consumer %s on stream %s is ephemeral: choose a durable consumer", r.name, r.stream)
	}
	return nil
}

func consumerFilters(cfg jetstream.ConsumerConfig) []string {
	if cfg.FilterSubject != "" {
		return []string{cfg.FilterSubject}
	}
	return cfg.FilterSubjects
}

func (r *reader) startupFilters(ctx context.Context, subject string) (bool, error) {
	return r.receives(ctx, subject, consumerFilters(r.s.consumer))
}

// checkFilterAccess makes the requests that currentFilters makes for a message.
// Without permission for them, the listener would start and then fail every
// message. A consumer that doesn't exist yet still proves the permission.
func (r *reader) checkFilterAccess(ctx context.Context, c *conn) error {
	if _, err := r.js.Consumer(ctx, r.stream, r.name); err != nil && !errors.Is(err, jetstream.ErrConsumerNotFound) {
		return fmt.Errorf("laravelnats: read the consumer %s, which the event %T needs because it publishes to NATS: check the permission to publish %s.<consumer>: %w", r.name, r.s.eventZero, c.api("CONSUMER.INFO."+r.stream), err)
	}
	if _, err := r.streamSubjects(ctx); err != nil {
		return fmt.Errorf("%w: the event %T needs this because it publishes to NATS: check the permission to publish %s", err, r.s.eventZero, c.api("STREAM.INFO."+r.stream))
	}
	return nil
}

// Another reader can change the consumer's filters while we run.
func (r *reader) currentFilters(ctx context.Context, subject string) (bool, error) {
	consumer, err := r.js.Consumer(ctx, r.stream, r.name)
	if err != nil {
		return false, fmt.Errorf("laravelnats: read the filters of consumer %s on stream %s: %w", r.name, r.stream, err)
	}
	return r.receives(ctx, subject, consumerFilters(consumer.CachedInfo().Config))
}

func (r *reader) receives(ctx context.Context, subject string, filters []string) (bool, error) {
	matches := func(filter string) bool { return server.SubjectMatchesFilter(subject, filter) }
	if len(filters) > 0 && !slices.ContainsFunc(filters, matches) {
		return false, nil
	}
	stored, err := r.streamSubjects(ctx)
	if err != nil {
		return false, err
	}
	if len(stored) == 0 {
		return len(filters) > 0, nil
	}
	return slices.ContainsFunc(stored, matches), nil
}

func (r *reader) streamSubjects(ctx context.Context) ([]string, error) {
	stream, err := r.js.Stream(ctx, r.stream)
	if err != nil {
		return nil, fmt.Errorf("laravelnats: read the subjects of stream %s for consumer %s: %w", r.stream, r.name, err)
	}
	return listedSubjects(stream.CachedInfo().Config), nil
}

func (r *reader) checkBinding(ctx context.Context) error {
	subjects := consumerFilters(r.s.consumer)
	if len(subjects) == 0 {
		var err error
		if subjects, err = r.streamSubjects(ctx); err != nil {
			return err
		}
	}
	for _, subject := range subjects {
		if !server.SubjectMatchesFilter(subject, r.s.subject) {
			return fmt.Errorf("laravelnats: consumer %s on stream %s delivers %s, which the subscription to %s doesn't cover: subscribe to a wider subject", r.name, r.stream, subject, r.s.subject)
		}
	}
	return nil
}

// shared creates the consumer that the application's processes share, or
// updates it, including its filters. The server refuses to change where a
// consumer starts, so a consumer that exists keeps its start, even one that
// another process created a moment ago with another start time.
func (r *reader) shared(ctx context.Context, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	for {
		existing, err := r.js.Consumer(ctx, r.stream, r.name)
		switch {
		case err == nil:
			info := existing.CachedInfo().Config
			if err := r.checkDurable(info); err != nil {
				return nil, err
			}
			cfg.DeliverPolicy, cfg.OptStartSeq, cfg.OptStartTime = info.DeliverPolicy, info.OptStartSeq, info.OptStartTime
			return r.js.UpdateConsumer(ctx, r.stream, cfg)
		case !errors.Is(err, jetstream.ErrConsumerNotFound):
			return nil, fmt.Errorf("read the consumer: %w", err)
		}
		consumer, err := r.js.CreateConsumer(ctx, r.stream, cfg)
		if !errors.Is(err, jetstream.ErrConsumerExists) {
			return consumer, err
		}
	}
}

// finished returns the stream sequence up to which the process finished
// every message of a fanout consumer. The caller holds the reader's mu.
func (p *progress) finished() uint64 {
	seq := p.last
	for unsettled := range p.unsettled {
		seq = min(seq, unsettled-1)
	}

	return seq
}

// receive hands msg to the handler. A nil p means that the consumer doesn't
// fan out.
func (r *reader) receive(msg jetstream.Msg, p *progress) {
	if r.bound != nil && !server.SubjectsCollide(r.s.subject, msg.Subject()) {
		r.failBinding(fmt.Errorf("received %s outside filter %s", msg.Subject(), r.s.subject))
		return
	}
	meta, err := msg.Metadata()
	if p == nil || err != nil {
		r.handle(msg, func(bool) {})
		return
	}
	seq := meta.Sequence.Stream
	r.mu.Lock()
	p.last = max(p.last, seq)
	p.unsettled[seq] = true
	r.mu.Unlock()
	r.handle(msg, func(finished bool) {
		if finished {
			r.mu.Lock()
			delete(p.unsettled, seq)
			r.mu.Unlock()
		}
	})
}

// failed asks recreate to check the consumer after an error that a deleted
// consumer causes.
func (r *reader) failed(cc jetstream.ConsumeContext, err error) {
	if r.bound != nil && (errors.Is(err, jetstream.ErrConsumerDeleted) || errors.Is(err, jetstream.ErrBadRequest)) {
		r.failBinding(err)
		return
	}
	if errors.Is(err, jetstream.ErrConsumerDeleted) {
		r.mu.Lock()
		r.lost = r.lost || cc == r.cc
		r.mu.Unlock()
	}
	if errors.Is(err, nats.ErrNoResponders) || errors.Is(err, jetstream.ErrConsumerDeleted) ||
		errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrNoHeartbeat) {
		r.recheck()
	}
}

func (r *reader) failBinding(err error) {
	select {
	case r.fatal <- fmt.Errorf("laravelnats: lost bound consumer %s on stream %s: %w", r.name, r.stream, err):
	default:
	}
}

func (r *reader) recheck() {
	select {
	case r.check <- struct{}{}:
	default:
	}
}

// recreate creates the consumer again each time a check finds that the
// server deleted it, until stop is called. While the stream is gone, it
// waits for someone to create the stream again.
func (r *reader) recreate(ctx context.Context) {
	waiting := false
	for {
		select {
		case <-r.done:
			return
		case <-r.check:
		}
		_, err := r.js.Consumer(ctx, r.stream, r.name)
		gone := errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrStreamNotFound)
		r.mu.Lock()
		lost := r.lost
		r.mu.Unlock()
		switch {
		case r.bound != nil:
			if gone {
				r.failBinding(err)
				return
			}
			continue
		case err == nil && !lost:
			continue
		case errors.Is(err, jetstream.ErrStreamNotFound):
			if !waiting {
				slog.WarnContext(ctx, "the NATS stream was deleted, so nats:listen waits for it to exist again", "consumer", r.name, "stream", r.stream)
			}
			waiting = true
			r.recheckLater()
			continue
		case err != nil && !gone:
			r.recheckLater()
			continue
		}
		if err := r.start(ctx, true); err != nil {
			slog.WarnContext(ctx, "the NATS consumer was deleted, and creating it again failed", "consumer", r.name, "stream", r.stream, "error", err)
			r.recheckLater()
			continue
		}
		waiting = false
		slog.WarnContext(ctx, "the NATS consumer was deleted, so nats:listen created it again", "consumer", r.name, "stream", r.stream)
	}
}

func (r *reader) recheckLater() {
	time.AfterFunc(5*time.Second, r.recheck)
}

// stop stops reading, and lets the messages the process received reach
// their handlers.
func (r *reader) stop() {
	close(r.done)
	r.watch.Wait()
	r.cc.Drain()
	<-r.cc.Closed()
}

// remove deletes the consumer of a fanout subscription, which no other
// process reads, once its handlers finish.
func (r *reader) remove(ctx context.Context) {
	if r.s.fanout {
		_ = r.js.DeleteConsumer(ctx, r.stream, r.name)
	}
}

// hold tells the server every third of the ack wait that the process
// still has msg, until release is called. It starts when the message
// arrives, so a message that waits for a free slot isn't sent again.
func hold(s subscription, msg jetstream.Msg) (release func()) {
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(s.ackWait / 3)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				_ = msg.InProgress()
			}
		}
	}()

	return func() { close(done) }
}

// startDelivery starts the span of one delivery. A non-nil header holds the
// trace context to continue.
func startDelivery(ctx context.Context, s subscription, header nats.Header) (context.Context, tracing.Span) {
	name := "nats.process"
	if s.reply != nil {
		name = "nats.reply"
	}
	parent := ctx
	if header != nil {
		parent = continueTrace(ctx, header)
	}
	traced, span := tracing.Start(parent, name)
	if !span.SpanContext().IsValid() {
		// Without a tracer, keep the remote trace out of logs and requests.
		return ctx, span
	}
	ctx = traced
	if span.IsRecording() {
		template := s.subject
		if s.pattern != nil {
			template = s.pattern.original
		}
		span.SetAttributes(attribute.String("messaging.system", "nats"), attribute.String("messaging.destination.template", template))
		if s.service != "" {
			span.SetAttributes(attribute.String("nats.service", s.service))
		}
	}
	return ctx, span
}

// Laravel copies error log lines into recording spans. Keep the IDs for
// correlation without exporting the error text or the concrete subject.
func logContext(ctx context.Context) context.Context {
	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		return trace.ContextWithSpanContext(ctx, span.SpanContext())
	}
	return ctx
}

// settle handles msg of the durable subscription s, then acknowledges it,
// tries it again later, or reports it and drops it after its last try. It
// calls release once the handler returns, and reports whether the process
// finished the message.
func settle(ctx context.Context, s subscription, msg jetstream.Msg, release func()) bool {
	ctx, span := startDelivery(ctx, s, nil)
	defer span.End()
	meta, metaErr := msg.Metadata()
	if metaErr == nil && span.IsRecording() {
		span.SetAttributes(attribute.Int64("nats.delivery.attempt", int64(meta.NumDelivered)))
	}
	err := handle(ctx, s, msg.Data(), Message{Subject: msg.Subject(), Header: msg.Headers(), Metadata: meta})
	release()
	if _, late := err.(*cleanupError); err == nil || late {
		// The work succeeded, so trying it again could repeat it.
		if late {
			span.SetStatus(codes.Error, failedStatus(err))
			laravel.Report(logContext(ctx), fmt.Errorf("laravelnats: handle a message on %s: %w", msg.Subject(), err))
		}
		if err := msg.Ack(); err != nil {
			span.SetStatus(codes.Error, "acknowledgement failed")
			laravel.Report(logContext(ctx), fmt.Errorf("laravelnats: acknowledge a message on %s: %w", msg.Subject(), err))
			return false
		}
		return true
	}

	span.SetStatus(codes.Error, "message failed")
	ctx = logContext(ctx)
	tries := max(1, s.tries)
	if metaErr == nil {
		tries = int(meta.NumDelivered)
	}
	rejected := errors.As(err, new(permanent))
	if rejected || s.tries > 0 && tries >= s.tries {
		// Terminating a message acknowledges it, which deletes it from a
		// work queue. After the last try, the server keeps it and publishes
		// a MAX_DELIVERIES advisory when the delay or BackOff ends. Without a
		// delay, a MaxDeliver raised since the start would retry in a loop.
		if rejected {
			_ = msg.Term()
		} else if len(s.consumer.BackOff) == 0 {
			_ = msg.NakWithDelay(time.Second)
		}
		laravel.Report(ctx, fmt.Errorf("laravelnats: handle a message on %s, try %d: %w", msg.Subject(), tries, err))
		return true
	}
	attrs := []any{"subject", msg.Subject(), "try", tries, "error", err}
	if panicked, ok := errors.AsType[*web.PanicError](err); ok {
		attrs = append(attrs, "stack", string(panicked.Stack))
	}
	slog.WarnContext(ctx, "a NATS message failed and will be tried again", attrs...)
	// With a consumer BackOff, the server delivers again after BackOff[n]
	// and adds that wait to a nak's delay, so leave the message unacknowledged.
	if !s.bound && len(s.consumer.BackOff) == 0 {
		_ = msg.NakWithDelay(s.backoff[min(max(tries, 1), len(s.backoff))-1])
	}

	return false
}

// handle runs s's middleware and handler for data, and returns a panic as
// an error so one message can't stop the process.
func handle(ctx context.Context, s subscription, data []byte, m Message) error {
	ctx = s.withMessage(ctx, m)
	return run(ctx, s.middleware, func(ctx context.Context) error { return s.handle(ctx, data, s.strict, s.eventFilters) }, func(err error) {
		laravel.Report(logContext(ctx), fmt.Errorf("laravelnats: handle a message on %s: %w", m.Subject, err))
	})
}

// failedStatus is the span status of a failed delivery.
func failedStatus(err error) string {
	if _, late := err.(*cleanupError); late {
		return "cleanup failed"
	}
	return "message failed"
}

// recovered runs fn and returns a panic in what as an error with the stack,
// which Laravel reports. The panic value becomes text, so a panic with a
// [ReplyError] or a [Reject] error doesn't count as returning one.
func recovered(what string, fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("the %s failed: %w", what, &web.PanicError{Value: fmt.Sprint(r), Stack: panicStack()})
		}
	}()

	return fn()
}

// panicStack returns the stack from the code that panicked, because Laravel
// reports the first frame as the error's location.
func panicStack() []byte {
	// After the first line, each frame is a function line and a file line.
	lines := bytes.SplitAfter(debug.Stack(), []byte("\n"))
	first := 1
	for i := 1; i+1 < len(lines); i += 2 {
		if bytes.HasPrefix(lines[i], []byte("panic(")) {
			first = i + 2
		}
	}
	for first+1 < len(lines) && bytes.HasPrefix(lines[first], []byte("runtime.")) {
		first += 2
	}

	return bytes.Join(append(lines[:1:1], lines[first:]...), nil)
}
