package laravelnats

import (
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"reflect"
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
)

// Subscription handles the messages on a subject. Create one with
// [Subscribe], [Event], [Reply] or [ReplyMany] and list it in
// Config.Subscriptions or a [Service]. The nats:listen command runs every
// subscription, or with --service only those of the named services.
//
// Each live [Subscribe] and [Event] receives every matching message.
// Use [Subscription.Queue] to share work across listeners. [Reply] and
// [ReplyMany] default to the NATS micro group "q".
type Subscription struct {
	pattern     *subjectPattern
	patternErr  error
	subject     string
	queue       string
	fanout      bool
	concurrency int
	strict      bool
	handle      func(ctx context.Context, data []byte, strict bool) error
	// reply passes each encoded value to send.
	reply     func(ctx context.Context, msg *nats.Msg, strict bool, send func([]byte) error) error
	streaming bool
	// loops reports whether the event that the subscription dispatches
	// publishes to its own subject.
	loops bool
	// durable names the JetStream consumer of a durable subscription.
	durable string
	// stream names the stream of a durable subscription. When it is empty,
	// the listener finds the stream by subject.
	stream string
	// bind is the existing consumer that Bind reads.
	bind *binding
	// tries is how many times a durable subscription handles a message
	// before it gives up, and backoff is the wait before each retry.
	tries   int
	backoff []time.Duration
	// ackWait is how long the server waits for a durable subscription to
	// settle a message. While the process holds a message, it tells the
	// server it is still working every third of it.
	ackWait time.Duration
	// replay makes a new durable consumer start with the first message
	// stored at or after replayFrom, or with the stream's first message when
	// replayFrom is zero.
	replay     bool
	replayFrom time.Time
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

type binding struct{ stream, consumer string }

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

// MessageFrom returns the incoming message in a [Subscribe], [Reply] or
// [ReplyMany] handler, or in a listener for an [Event]. It reports false
// outside a handler.
func MessageFrom(ctx context.Context) (Message, bool) {
	m, ok := ctx.Value(messageKey{}).(Message)
	return m, ok
}

// Subscribe returns a [Subscription] that decodes each message on subject
// from JSON into a T and calls handle with it. subject may have wildcards,
// such as orders.>. The handler's ctx carries the application, as a
// listener's does. A message that doesn't decode, and an error that handle
// returns, are reported, and the message isn't delivered again.
func Subscribe[T any](subject string, handle func(ctx context.Context, msg T) error) Subscription {
	s := subscriptionFor(subject)
	s.handle = func(ctx context.Context, data []byte, strict bool) error {
		var msg T
		if err := json.Unmarshal(data, &msg, json.RejectUnknownMembers(strict)); err != nil {
			return permanent{fmt.Errorf("decode it into %T: %w", msg, err)}
		}
		return handle(ctx, msg)
	}
	return s
}

// Event returns a [Subscription] that decodes each message on subject from
// JSON into a T and dispatches it as an application event, so the
// application's listeners for T handle it:
//
//	laravelnats.Event[events.OrderProcessed]("orders.processed")
//
// A T that publishes back to subject would receive its own message forever.
// So the application refuses to start when T's zero value publishes to
// subject, and a message whose event would publish to subject is reported
// instead of dispatched.
func Event[T any](subject string) Subscription {
	s := Subscribe(subject, func(ctx context.Context, e T) error {
		if loops(e, subject) {
			return permanent{fmt.Errorf("the event %T would publish to %s, which the subscription receives, so it isn't dispatched", e, subject)}
		}
		return event.Dispatch(ctx, e)
	})
	subject = s.subject
	var zero T
	if t := reflect.TypeFor[T](); t.Kind() == reflect.Pointer {
		// A nil pointer can't call a PublishOn or PublishDurableOn with a
		// value receiver.
		zero = reflect.New(t.Elem()).Interface().(T)
	}
	s.loops = loops(zero, subject)

	return s
}

// loops reports whether e publishes to a subject that matches subject.
func loops(e any, subject string) bool {
	var on string
	switch p := e.(type) {
	case Publishable:
		on = p.PublishOn()
	case DurablePublishable:
		on = p.PublishDurableOn()
	}

	return on != "" && server.SubjectsCollide(on, subject)
}

// Durable returns a copy of s that reads the messages from the JetStream
// stream that stores its subject, through the durable consumer name.
// Messages sent while no nats:listen runs wait in the stream. A new
// consumer starts with the first message that the stream keeps, as in
// JetStream. Set DeliverPolicy in [Subscription.Configure] to start
// elsewhere. Listeners using the same name on the same stream share the
// consumer, even across applications. Use distinct names for independent copies.
// When the handler returns an error or panics, the message is tried again
// after 1s, 10s, 1m, and 5m. After the fifth try it is reported and not
// delivered again, and the stream's retention decides how long it stays.
// A message that doesn't decode, or whose handler returns an error made
// with [Reject], is reported and terminated at once.
// Handlers must be idempotent, because a message can arrive twice.
func (s Subscription) Durable(name string) Subscription {
	s.durable = name
	s.tries = 5
	s.backoff = []time.Duration{time.Second, 10 * time.Second, time.Minute, 5 * time.Minute}
	s.ackWait = 30 * time.Second

	return s
}

// Stream names the stream that a durable subscription reads. Without it,
// the listener finds the stream by subject, and refuses to start when
// several streams store matching messages.
func (s Subscription) Stream(name string) Subscription {
	s.stream = name

	return s
}

// Bind reads an existing durable pull consumer of stream without managing
// its settings or lifetime. The consumer must use explicit acknowledgements,
// and the subscription's subject must cover everything it delivers. Use Bind
// instead of Durable, not together with it.
func (s Subscription) Bind(stream, consumer string) Subscription {
	s.bind = &binding{stream, consumer}

	return s
}

// Fanout gives every listener a copy. This is already the default for
// live [Subscribe] and [Event] subscriptions. For replies it disables group q.
//
// A durable subscription that fans out gives each process its own consumer,
// which starts with the first message that the stream keeps each time the
// process starts, unless Configure or ReplayFrom says otherwise. The
// consumer keeps the messages while the process is disconnected, and the
// process deletes it when it stops. The server deletes the consumer of a
// process that crashed after 5 minutes. When a process is away longer
// than that, it creates its consumer again after the last message it
// handled, so it misses none that the stream still keeps.
func (s Subscription) Fanout() Subscription {
	s.fanout = true

	return s
}

// ReplayAll returns a copy of a durable subscription s whose consumer
// starts with the first message that the stream keeps. This is already the
// default, and ReplayAll also overrides a DeliverPolicy set in Configure.
// It applies when the consumer is created: for a shared consumer, the first
// time any process runs it; for a fanout consumer, each time a process
// starts.
func (s Subscription) ReplayAll() Subscription {
	s.replay, s.replayFrom = true, time.Time{}

	return s
}

// ReplayFrom returns a copy of a durable subscription s whose consumer
// starts with the first message that the stream stored at or after t. It
// applies when the consumer is created, as [Subscription.ReplayAll] does.
// To replay the last day for each process of a fanout subscription, pass
// time.Now().Add(-24 * time.Hour) in Install.
func (s Subscription) ReplayFrom(t time.Time) Subscription {
	s.replay, s.replayFrom = true, t

	return s
}

// Queue joins a named queue group. NATS delivers each message to one
// matching subscriber in each group, regardless of the application.
func (s Subscription) Queue(name string) Subscription {
	s.queue = name

	return s
}

// Strict returns a copy of s that rejects a message with a field that the
// message type doesn't have, such as a field that the sender renamed or
// added. The subscription handles a rejected message as a message that
// doesn't decode. A missing field still decodes as zero.
func (s Subscription) Strict() Subscription {
	s.strict = true

	return s
}

// Configure returns a copy of a durable subscription s that calls
// configure once with the settings of its JetStream consumer, after the
// package fills them in, such as to set MaxAckPending or a longer
// AckWait. The retries follow MaxDeliver, and BackOff replaces the waits
// between them. Keep Durable, FilterSubject and AckPolicy unchanged,
// HeadersOnly off and MaxDeliver at least 1. AckWait (or each BackOff
// entry) must be at least 3 ns. Otherwise the application refuses to start.
// The package still sets where the consumer starts for ReplayAll, ReplayFrom
// and a fanout consumer that it creates again, and gives a fanout consumer
// one replica.
func (s Subscription) Configure(configure func(*jetstream.ConsumerConfig)) Subscription {
	s.configure = configure

	return s
}

// Concurrency returns a copy of s that handles up to n messages at once in
// each process. It defaults to 1, which handles messages in order.
func (s Subscription) Concurrency(n int) Subscription {
	s.concurrency = n

	return s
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
	subscriptions []Subscription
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
	all := slices.Clone(subscriptions)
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
		for j, s := range svc.Subscriptions {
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
		if s.bind != nil {
			if s.bind.stream == "" || s.bind.consumer == "" || s.durable != "" || s.stream != "" || s.fanout || s.replay || s.configure != nil || s.queue != "" || s.reply != nil {
				return nil, fmt.Errorf("laravelnats: Bind on %s needs a stream, an existing consumer name and a Subscribe or Event without Durable, Stream, Fanout, ReplayAll, ReplayFrom, Configure or Queue", s.subject)
			}
			s.stream, s.durable = s.bind.stream, s.bind.consumer
		}
		switch {
		case s.patternErr != nil:
			return nil, s.patternErr
		case (s.handle == nil && s.reply == nil) || s.subject == "":
			return nil, fmt.Errorf("laravelnats: Config.Subscriptions[%d] has no subject: make it with laravelnats.Subscribe", i)
		case s.loops:
			return nil, fmt.Errorf("laravelnats: the event of the subscription to %s publishes to a subject that %s matches, so it would receive its own messages forever: publish it to another subject", s.subject, s.subject)
		case s.concurrency < 1:
			return nil, fmt.Errorf("laravelnats: the subscription to %s has a concurrency of %d: give it 1 or more", s.subject, s.concurrency)
		case s.reply != nil && s.durable != "":
			return nil, fmt.Errorf("laravelnats: the reply on %s is durable: remove Durable", s.subject)
		case s.configure != nil && s.durable == "":
			return nil, fmt.Errorf("laravelnats: the subscription to %s configures a consumer but isn't durable: add Durable, or remove Configure", s.subject)
		case s.stream != "" && s.durable == "":
			return nil, fmt.Errorf("laravelnats: the subscription to %s names the stream %s but isn't durable: add Durable, or remove Stream", s.subject, s.stream)
		case s.replay && s.durable == "":
			return nil, fmt.Errorf("laravelnats: the subscription to %s replays stored messages but isn't durable: add Durable, or remove ReplayAll and ReplayFrom", s.subject)
		case s.durable != "" && s.queue != "":
			return nil, fmt.Errorf("laravelnats: the durable subscription to %s has a queue group: its consumer chooses the process for each message, so remove Queue", s.subject)
		case s.durable != "" && s.bind == nil:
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
		subscriptions = slices.DeleteFunc(slices.Clone(subscriptions), func(s Subscription) bool {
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
		for _, stop := range stops {
			stop()
		}
		running.Wait()
		for _, r := range readers {
			r.remove(work)
		}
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
	s      Subscription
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
	// last is the stream sequence of the newest message that a fanout
	// consumer delivered, and unsettled holds the sequences that it
	// delivered but the process hasn't finished. A fanout consumer created
	// again starts after the oldest message the process hasn't finished.
	last      uint64
	unsettled map[uint64]bool
}

// Resolve stream-scoped names before any handler can receive a message.
func (c *conn) prepareReaders(ctx context.Context, nc *nats.Conn, subs []Subscription, fatal chan<- error) (map[int]*reader, error) {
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
			check: make(chan struct{}, 1), done: make(chan struct{}), unsettled: map[uint64]bool{},
		}
		if s.fanout {
			r.name += "_" + nuid.Next()
		}
		key := [2]string{stream, r.name}
		if seen[key] {
			return nil, fmt.Errorf("laravelnats: two subscriptions use consumer %s on stream %s: give each its own name", r.name, stream)
		}
		seen[key] = true
		if s.bind != nil {
			r.bound, err = js.Consumer(ctx, stream, r.name)
			if err != nil {
				return nil, fmt.Errorf("laravelnats: bind to consumer %s on stream %s: %w", r.name, stream, err)
			}
			cfg := r.bound.CachedInfo().Config
			if err := r.checkBinding(ctx, cfg); err != nil {
				return nil, err
			}
			if cfg.AckPolicy != jetstream.AckExplicitPolicy || cfg.HeadersOnly {
				return nil, fmt.Errorf("laravelnats: Bind needs explicit acknowledgements and message bodies on consumer %s", r.name)
			}
			if err := r.s.deliverySettings(cfg); err != nil {
				return nil, err
			}
		}
		readers[i] = r
	}
	return readers, nil
}

// findStream returns the stream that s names, or else the only stream that
// stores messages on its subject.
func (s Subscription) findStream(ctx context.Context, js jetstream.JetStream) (string, error) {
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
func (s Subscription) checkStream(ctx context.Context, js jetstream.JetStream, name string) error {
	if s.bind != nil || s.stream == "" && !s.fanout {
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
// messages the process finished.
func (r *reader) start(ctx context.Context, resume bool) error {
	cfg := r.s.consumer
	cfg.Durable = r.name
	switch {
	case resume && r.s.fanout:
		r.mu.Lock()
		cfg.DeliverPolicy, cfg.OptStartSeq, cfg.OptStartTime = jetstream.DeliverByStartSequencePolicy, r.finished()+1, nil
		r.mu.Unlock()
	case r.s.replay && r.s.replayFrom.IsZero():
		cfg.DeliverPolicy, cfg.OptStartSeq, cfg.OptStartTime = jetstream.DeliverAllPolicy, 0, nil
	case r.s.replay:
		cfg.DeliverPolicy, cfg.OptStartSeq, cfg.OptStartTime = jetstream.DeliverByStartTimePolicy, 0, &r.s.replayFrom
	}
	consumer := r.bound
	var err error
	if r.s.fanout {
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
	if !resume {
		r.last = consumer.CachedInfo().Delivered.Stream
	}
	batch := r.s.concurrency
	if cfg.MaxRequestBatch > 0 {
		batch = min(batch, cfg.MaxRequestBatch)
	}
	opts := []jetstream.PullConsumeOpt{jetstream.PullMaxMessages(batch), jetstream.ConsumeErrHandler(r.failed)}
	if cfg.MaxRequestExpires > 0 {
		opts = append(opts, jetstream.PullExpiry(min(cfg.MaxRequestExpires, jetstream.DefaultExpires)))
	}
	cc, err := consumer.Consume(r.receive, opts...)
	if err != nil {
		return fmt.Errorf("laravelnats: read the consumer %s: %w", r.name, err)
	}
	if r.cc != nil {
		r.cc.Stop()
	}
	r.cc = cc

	return nil
}

// consumerConfig returns the consumer settings of the durable subscription
// s, with the changes of its Configure callback.
func (s Subscription) consumerConfig() (jetstream.ConsumerConfig, error) {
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
		return cfg, fmt.Errorf("laravelnats: the durable subscription to %s needs the message body to decode JSON: disable HeadersOnly", s.subject)
	}
	if cfg.Durable != s.durable || cfg.FilterSubject != s.subject || cfg.AckPolicy != jetstream.AckExplicitPolicy || cfg.MaxDeliver < 1 {
		return cfg, fmt.Errorf("laravelnats: Configure on the durable subscription to %s changes Durable, FilterSubject or AckPolicy, or leaves MaxDeliver below 1: keep them", s.subject)
	}

	return cfg, nil
}

func (s *Subscription) deliverySettings(cfg jetstream.ConsumerConfig) error {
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

// checkBinding returns an error when the bound consumer can deliver a
// subject that the subscription doesn't cover. The configuration doesn't
// always tell, so receive checks each message too.
func (r *reader) checkBinding(ctx context.Context, cfg jetstream.ConsumerConfig) error {
	if err := r.checkDurable(cfg); err != nil {
		return err
	}
	subjects := cfg.FilterSubjects
	if cfg.FilterSubject != "" {
		subjects = []string{cfg.FilterSubject}
	}
	if len(subjects) == 0 {
		stream, err := r.js.Stream(ctx, r.stream)
		if err != nil {
			return fmt.Errorf("laravelnats: read the subjects of stream %s, because consumer %s has no filter: %w", r.stream, r.name, err)
		}
		subjects = listedSubjects(stream.CachedInfo().Config)
	}
	for _, subject := range subjects {
		if !server.SubjectMatchesFilter(subject, r.s.subject) {
			return fmt.Errorf("laravelnats: consumer %s on stream %s delivers %s, which the subscription to %s doesn't cover: subscribe to a wider subject", r.name, r.stream, subject, r.s.subject)
		}
	}
	return nil
}

func (r *reader) checkConsumer(cfg jetstream.ConsumerConfig) error {
	if err := r.checkDurable(cfg); err != nil {
		return err
	}
	filter := cfg.FilterSubject
	if len(cfg.FilterSubjects) == 1 {
		filter = cfg.FilterSubjects[0]
	}
	if filter != r.s.subject || len(cfg.FilterSubjects) > 1 {
		return fmt.Errorf("laravelnats: consumer %s already uses a different subject filter: choose another durable name", r.name)
	}
	return nil
}

// shared creates the consumer that the application's processes share, or
// updates it. The server refuses to change where a consumer starts, so a
// consumer that exists keeps its start, even one that another process
// created a moment ago with another replay time.
func (r *reader) shared(ctx context.Context, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	for {
		existing, err := r.js.Consumer(ctx, r.stream, r.name)
		switch {
		case err == nil:
			info := existing.CachedInfo().Config
			if err := r.checkConsumer(info); err != nil {
				return nil, err
			}
			cfg.FilterSubject, cfg.FilterSubjects = info.FilterSubject, info.FilterSubjects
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
// every message of a fanout consumer. The caller holds r.mu.
func (r *reader) finished() uint64 {
	seq := r.last
	for unsettled := range r.unsettled {
		seq = min(seq, unsettled-1)
	}

	return seq
}

func (r *reader) receive(msg jetstream.Msg) {
	if r.bound != nil && !server.SubjectsCollide(r.s.subject, msg.Subject()) {
		r.failBinding(fmt.Errorf("received %s outside filter %s", msg.Subject(), r.s.subject))
		return
	}
	meta, err := msg.Metadata()
	if !r.s.fanout || err != nil {
		r.handle(msg, func(bool) {})
		return
	}
	seq := meta.Sequence.Stream
	r.mu.Lock()
	r.last = max(r.last, seq)
	r.unsettled[seq] = true
	r.mu.Unlock()
	r.handle(msg, func(finished bool) {
		if finished {
			r.mu.Lock()
			delete(r.unsettled, seq)
			r.mu.Unlock()
		}
	})
}

// failed asks recreate to check the consumer after an error that a deleted
// consumer causes.
func (r *reader) failed(_ jetstream.ConsumeContext, err error) {
	if r.bound != nil && (errors.Is(err, jetstream.ErrConsumerDeleted) || errors.Is(err, jetstream.ErrBadRequest)) {
		r.failBinding(err)
		return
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
// server deleted it, until stop is called.
func (r *reader) recreate(ctx context.Context) {
	for {
		select {
		case <-r.done:
			return
		case <-r.check:
		}
		if _, err := r.js.Consumer(ctx, r.stream, r.name); !errors.Is(err, jetstream.ErrConsumerNotFound) {
			continue
		}
		if r.bound != nil {
			r.failBinding(jetstream.ErrConsumerNotFound)
			return
		}
		if err := r.start(ctx, true); err != nil {
			slog.WarnContext(ctx, "the NATS consumer was deleted, and creating it again failed", "consumer", r.name, "stream", r.stream, "error", err)
			time.AfterFunc(5*time.Second, r.recheck)
			continue
		}
		slog.WarnContext(ctx, "the NATS consumer was deleted, so nats:listen created it again", "consumer", r.name, "stream", r.stream)
	}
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
func hold(s Subscription, msg jetstream.Msg) (release func()) {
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
func startDelivery(ctx context.Context, s Subscription, header nats.Header) (context.Context, tracing.Span) {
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
func settle(ctx context.Context, s Subscription, msg jetstream.Msg, release func()) bool {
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
	slog.WarnContext(ctx, "a NATS message failed and will be tried again", "subject", msg.Subject(), "try", tries, "error", err)
	// With a consumer BackOff, the server delivers again after BackOff[n]
	// and adds that wait to a nak's delay, so leave the message unacknowledged.
	if s.bind == nil && len(s.consumer.BackOff) == 0 {
		_ = msg.NakWithDelay(s.backoff[min(max(tries, 1), len(s.backoff))-1])
	}

	return false
}

// handle runs s's middleware and handler for data, and returns a panic as
// an error so one message can't stop the process.
func handle(ctx context.Context, s Subscription, data []byte, m Message) error {
	ctx = s.withMessage(ctx, m)
	return run(ctx, s.middleware, func(ctx context.Context) error { return s.handle(ctx, data, s.strict) }, func(err error) {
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

// recovered runs fn and returns a panic in what as an error.
func recovered(what string, fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("the %s panicked: %v", what, r)
		}
	}()

	return fn()
}
