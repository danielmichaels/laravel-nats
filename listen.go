package laravelnats

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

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
	// loops reports whether the event that the subscription dispatches
	// publishes to its own subject.
	loops bool
}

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
				return fmt.Errorf("decode it into %T: %w", msg, err)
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
			return fmt.Errorf("the event %T would publish to %s, which the subscription receives, so it isn't dispatched", e, subject)
		}
		return event.Dispatch(ctx, e)
	})
	var zero T
	s.loops = loops(zero, subject)

	return s
}

// loops reports whether e publishes to a subject that matches subject.
func loops(e any, subject string) bool {
	p, ok := e.(Publishable)

	return ok && p.PublishOn() != "" && server.SubjectsCollide(p.PublishOn(), subject)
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
		case s.handle == nil || s.subject == "":
			return nil, fmt.Errorf("laravelnats: Config.Subscriptions[%d] has no subject: make it with laravelnats.Subscribe", i)
		case s.loops:
			return nil, fmt.Errorf("laravelnats: the event of the subscription to %s publishes to a subject that %s matches, so it would receive its own messages forever: publish it to another subject", s.subject, s.subject)
		case s.concurrency < 1:
			return nil, fmt.Errorf("laravelnats: the subscription to %s has a concurrency of %d: give it 1 or more", s.subject, s.concurrency)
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
		c.Warn("APP_NAME is Laravel, so the queue groups may be shared with other apps' listeners, which would take some of the messages: set APP_NAME")
	}

	// Handlers keep the application but not the cancellation, so a handler
	// that is running when the process is told to stop can finish.
	work := context.WithoutCancel(ctx)
	var running sync.WaitGroup
	subs := make([]*nats.Subscription, 0, len(l.subscriptions))
	defer func() {
		for _, sub := range subs {
			closed := sub.StatusChanged(nats.SubscriptionClosed)
			if sub.Drain() == nil {
				<-closed
			}
		}
		running.Wait()
	}()
	for _, s := range l.subscriptions {
		slots := make(chan struct{}, s.concurrency)
		sub, err := nc.QueueSubscribe(s.subject, s.queue, func(msg *nats.Msg) {
			slots <- struct{}{}
			running.Go(func() {
				defer func() { <-slots }()
				if err := handle(work, s, msg); err != nil {
					laravel.Report(work, fmt.Errorf("laravelnats: handle a message on %s: %w", msg.Subject, err))
				}
			})
		})
		if err != nil {
			return fmt.Errorf("laravelnats: subscribe to %s: %w", s.subject, err)
		}
		subs = append(subs, sub)
	}
	if err := nc.Flush(); err != nil {
		return fmt.Errorf("laravelnats: subscribe: %w", err)
	}
	c.Infof("Listening to %d NATS subscriptions.", len(subs))
	<-ctx.Done()

	return nil
}

// handle runs s's handler for msg, and returns a panic as an error so one
// message can't stop the process.
func handle(ctx context.Context, s Subscription, msg *nats.Msg) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("the handler panicked: %v", r)
		}
	}()

	return s.handle(ctx, msg.Data)
}
