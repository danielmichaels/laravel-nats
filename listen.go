package laravelnats

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/event"
)

// Subscription handles the messages on a subject. Create one with
// [Subscribe] and list it in Config.Subscriptions. The nats:listen command
// runs every subscription.
//
// Each subscription joins a queue group named after APP_NAME, so each
// message goes to one nats:listen process of the application, however many
// run. Call [Subscription.Fanout] to give every process every message.
type Subscription struct {
	subject     string
	queue       string
	fanout      bool
	concurrency int
	handle      func(ctx context.Context, data []byte) error
	// reply answers a request, for a subscription made with Reply.
	reply func(ctx context.Context, data []byte) ([]byte, error)
	// loops reports whether the event that the subscription dispatches
	// publishes to its own subject.
	loops bool
	// durable names the JetStream consumer of a durable subscription.
	durable string
	// tries is how many times a durable subscription handles a message
	// before it gives up, and backoff is the wait before each retry.
	tries   int
	backoff []time.Duration
	// ackWait is how long the server waits for a durable subscription to
	// settle a message. While the process holds a message, it tells the
	// server it is still working every third of it.
	ackWait time.Duration
}

// permanent is an error that trying the message again can't fix, such as
// a message that doesn't decode.
type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// Subscribe returns a [Subscription] that decodes each message on subject
// from JSON into a T and calls handle with it. subject may have wildcards,
// such as orders.>. The handler's ctx carries the application, as a
// listener's does. A message that doesn't decode, and an error that handle
// returns, are reported, and the message isn't delivered again.
func Subscribe[T any](subject string, handle func(ctx context.Context, msg T) error) Subscription {
	return Subscription{
		subject:     subject,
		concurrency: 1,
		handle: func(ctx context.Context, data []byte) error {
			var msg T
			if err := json.Unmarshal(data, &msg); err != nil {
				return permanent{fmt.Errorf("decode it into %T: %w", msg, err)}
			}
			return handle(ctx, msg)
		},
	}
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
	var zero T
	if t := reflect.TypeFor[T](); t.Kind() == reflect.Pointer {
		// A nil pointer can't call a PublishOn with a value receiver.
		zero = reflect.New(t.Elem()).Interface().(T)
	}
	s.loops = loops(zero, subject)

	return s
}

// loops reports whether e publishes to a subject that matches subject.
func loops(e any, subject string) bool {
	p, ok := e.(Publishable)

	return ok && p.PublishOn() != "" && server.SubjectsCollide(p.PublishOn(), subject)
}

// Durable returns a copy of s that reads the messages from the JetStream
// stream that stores its subject, through the durable consumer name.
// Messages sent while no nats:listen runs wait in the stream. The
// consumer starts with the messages stored after it is first created. Its
// name starts with APP_NAME, so another application that uses the same name
// gets every message too.
// When the handler returns an error or panics, the message is tried again
// after 1s, 10s, 1m, and 5m, and after the fifth try it is reported and
// dropped. A message that doesn't decode is reported and dropped at once.
// The application's nats:listen processes share the consumer, so each
// message goes to one of them, and a durable subscription can't fan out.
// Handlers must be idempotent, because a message can arrive twice.
func (s Subscription) Durable(name string) Subscription {
	s.durable = name
	s.tries = 5
	s.backoff = []time.Duration{time.Second, 10 * time.Second, time.Minute, 5 * time.Minute}
	s.ackWait = 30 * time.Second

	return s
}

// Fanout returns a copy of s that gives every message to every nats:listen
// process, such as to clear a cache that each process keeps.
func (s Subscription) Fanout() Subscription {
	s.fanout = true

	return s
}

// Queue returns a copy of s that joins the queue group name instead of the
// one named after APP_NAME. Give two subscriptions to the same subject
// different groups, so each gets every message.
func (s Subscription) Queue(name string) Subscription {
	s.queue = name

	return s
}

// Concurrency returns a copy of s that handles up to n messages at once in
// each process. It defaults to 1, which handles messages in order.
func (s Subscription) Concurrency(n int) Subscription {
	s.concurrency = n

	return s
}

// listenCommand is nats:listen, which runs the application's subscriptions
// until the process is told to stop.
type listenCommand struct {
	conn          *conn
	subscriptions []Subscription
	// defaultName reports whether APP_NAME is Laravel's default, which
	// other applications may also have.
	defaultName bool
}

// newListen returns nats:listen for subscriptions, with each queue group
// resolved, or an error that names the subscription to fix.
func newListen(c *conn, appName string, subscriptions []Subscription) (*listenCommand, error) {
	group := strings.Map(func(r rune) rune {
		if 'a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, appName)
	l := &listenCommand{conn: c, defaultName: appName == "Laravel"}
	seen := map[[2]string]bool{}
	for i, s := range subscriptions {
		switch {
		case (s.handle == nil && s.reply == nil) || s.subject == "":
			return nil, fmt.Errorf("laravelnats: Config.Subscriptions[%d] has no subject: make it with laravelnats.Subscribe", i)
		case s.loops:
			return nil, fmt.Errorf("laravelnats: the event of the subscription to %s publishes to a subject that %s matches, so it would receive its own messages forever: publish it to another subject", s.subject, s.subject)
		case s.concurrency < 1:
			return nil, fmt.Errorf("laravelnats: the subscription to %s has a concurrency of %d: give it 1 or more", s.subject, s.concurrency)
		case s.reply != nil && (s.fanout || s.durable != ""):
			return nil, fmt.Errorf("laravelnats: the reply on %s fans out or is durable: each request needs one answer, so remove Fanout and Durable", s.subject)
		case s.durable != "" && (s.fanout || s.queue != ""):
			return nil, fmt.Errorf("laravelnats: the durable subscription to %s also fans out or has a queue group: a durable consumer gives each message to one process, so remove Fanout and Queue", s.subject)
		case s.durable != "":
			s.durable = group + "_" + s.durable
			key := [2]string{"durable", s.durable}
			if seen[key] {
				return nil, fmt.Errorf("laravelnats: two subscriptions use the durable consumer %s: give each its own name", s.durable)
			}
			seen[key] = true
			l.subscriptions = append(l.subscriptions, s)
			continue
		case s.fanout && s.queue != "":
			return nil, fmt.Errorf("laravelnats: the subscription to %s fans out and has the queue group %s: choose one", s.subject, s.queue)
		case s.fanout:
		case s.queue == "":
			s.queue = group
		}
		if !s.fanout {
			key := [2]string{s.subject, s.queue}
			if seen[key] {
				return nil, fmt.Errorf("laravelnats: two subscriptions to %s share the queue group %s, so each would get only some messages: give one another group with Queue", s.subject, s.queue)
			}
			seen[key] = true
		}
		l.subscriptions = append(l.subscriptions, s)
	}

	return l, nil
}

func (*listenCommand) Name() string { return "nats:listen" }

func (*listenCommand) Description() string {
	return "Handle the messages of the NATS subscriptions"
}

func (*listenCommand) LongRunning() bool { return true }

func (*listenCommand) WithTicks() bool { return true }

// Run subscribes, then handles messages until ctx ends. It then drains
// each subscription, so the messages the process already received are
// handled, and returns once every handler finishes.
func (l *listenCommand) Run(ctx context.Context, c *console.Console) error {
	if len(l.subscriptions) == 0 {
		return errors.New("laravelnats: there are no subscriptions: add them to Config.Subscriptions in laravelnats.Install")
	}
	nc, err := l.conn.get()
	if err != nil {
		return err
	}
	if l.defaultName {
		c.Warn("APP_NAME is Laravel, so the queue groups and durable consumers may be shared with other apps' listeners, which would take some of the messages: set APP_NAME")
	}

	if err := l.conn.eventStream(ctx, nc); err != nil {
		return err
	}

	// Handlers keep the application but not the cancellation, so a handler
	// that is running when the process is told to stop can finish.
	work := context.WithoutCancel(ctx)
	var running sync.WaitGroup
	stops := make([]func(), 0, len(l.subscriptions))
	defer func() {
		for _, stop := range stops {
			stop()
		}
		running.Wait()
	}()
	for _, s := range l.subscriptions {
		slots := make(chan struct{}, s.concurrency)
		start := func(handle func()) {
			slots <- struct{}{}
			running.Go(func() {
				defer func() { <-slots }()
				handle()
			})
		}
		if s.durable != "" {
			cc, err := consume(ctx, nc, s, func(msg jetstream.Msg) {
				release := hold(s, msg)
				start(func() { settle(work, s, msg, release) })
			})
			if err != nil {
				return err
			}
			stops = append(stops, func() {
				cc.Drain()
				<-cc.Closed()
			})
			continue
		}
		sub, err := nc.QueueSubscribe(s.subject, s.queue, func(msg *nats.Msg) {
			start(func() {
				if s.reply != nil {
					respond(work, s, msg)
					return
				}
				if err := handle(work, s, msg.Data); err != nil {
					laravel.Report(work, fmt.Errorf("laravelnats: handle a message on %s: %w", msg.Subject, err))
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
	c.Infof("Listening to %d NATS subscriptions.", len(stops))
	<-ctx.Done()

	return nil
}

// consume creates or updates the durable consumer of s on the stream that
// stores its subject, and passes each message to handle.
func consume(ctx context.Context, nc *nats.Conn, s Subscription, handle jetstream.MessageHandler) (jetstream.ConsumeContext, error) {
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}
	stream, err := js.StreamNameBySubject(ctx, s.subject)
	switch {
	case errors.Is(err, jetstream.ErrStreamNotFound):
		return nil, fmt.Errorf("laravelnats: no stream stores %s, which the durable subscription %s reads: add the subject to NATS_EVENTS_SUBJECTS, or create a stream for it", s.subject, s.durable)
	case err != nil:
		return nil, fmt.Errorf("laravelnats: find the stream that stores %s: %w", s.subject, err)
	}
	consumer, err := js.CreateOrUpdateConsumer(ctx, stream, jetstream.ConsumerConfig{
		Durable:       s.durable,
		FilterSubject: s.subject,
		DeliverPolicy: jetstream.DeliverNewPolicy,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       s.ackWait,
		MaxDeliver:    s.tries,
	})
	if err != nil {
		return nil, fmt.Errorf("laravelnats: create the consumer %s on the stream %s: %w", s.durable, stream, err)
	}
	cc, err := consumer.Consume(handle, jetstream.PullMaxMessages(s.concurrency))
	if err != nil {
		return nil, fmt.Errorf("laravelnats: read the consumer %s: %w", s.durable, err)
	}

	return cc, nil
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

// settle handles msg of the durable subscription s, then acknowledges it,
// tries it again later, or reports it and drops it after its last try. It
// calls release once the handler returns.
func settle(ctx context.Context, s Subscription, msg jetstream.Msg, release func()) {
	err := handle(ctx, s, msg.Data())
	release()
	if err == nil {
		if err := msg.Ack(); err != nil {
			laravel.Report(ctx, fmt.Errorf("laravelnats: acknowledge a message on %s: %w", msg.Subject(), err))
		}
		return
	}

	tries := s.tries
	if meta, err := msg.Metadata(); err == nil {
		tries = int(meta.NumDelivered)
	}
	if errors.As(err, new(permanent)) || tries >= s.tries {
		_ = msg.Term()
		laravel.Report(ctx, fmt.Errorf("laravelnats: handle a message on %s, try %d of %d: %w", msg.Subject(), tries, s.tries, err))
		return
	}
	slog.WarnContext(ctx, "a NATS message failed and will be tried again", "subject", msg.Subject(), "try", tries, "error", err)
	_ = msg.NakWithDelay(s.backoff[min(max(tries, 1), len(s.backoff))-1])
}

// handle runs s's handler for data, and returns a panic as an error so
// one message can't stop the process.
func handle(ctx context.Context, s Subscription, data []byte) error {
	return recovered(func() error { return s.handle(ctx, data) })
}

// recovered runs run and returns a panic as an error.
func recovered(run func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("the handler panicked: %v", r)
		}
	}()

	return run()
}
