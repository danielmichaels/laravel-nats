package laravelnats

import (
	"cmp"
	"errors"
	"reflect"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// Subscription handles the messages on a subject. Create one with
// [Subscribe], [SubscribeRaw], [Event], [Reply] or [ReplyMany] and list it in
// Config.Subscriptions or a [Service]. The nats:listen command runs every
// subscription, or with --service only those of the named services.
//
// Each kind has its own type, with only the methods that apply to it:
// [LiveSubscription], [QueueSubscription], [DurableSubscription],
// [BoundSubscription] and [ReplySubscription].
type Subscription interface{ spec() subscription }

func specs(subs []Subscription) []subscription {
	all := make([]subscription, len(subs))
	for i, s := range subs {
		// A nil *LiveSubscription is a Subscription too, and calling spec on it
		// would panic. Its zero value gives an error that names the entry.
		if v := reflect.ValueOf(s); !v.IsValid() || v.Kind() == reflect.Pointer && v.IsNil() {
			continue
		}
		all[i] = s.spec()
	}

	return all
}

// LiveSubscription receives every matching Core NATS message while it is
// connected. [Subscribe], [SubscribeRaw] and [Event] return one.
type LiveSubscription struct{ s subscription }

func (l LiveSubscription) spec() subscription { return l.s }

// Strict rejects a message with a field that the message type doesn't have,
// such as a field that the sender renamed or added, as a message that
// doesn't decode. A missing field still decodes as zero.
func (l LiveSubscription) Strict() LiveSubscription {
	l.s.strict = true

	return l
}

// Concurrency handles up to n messages at once in each process. It defaults
// to 1, which handles messages in order.
func (l LiveSubscription) Concurrency(n int) LiveSubscription {
	l.s.concurrency = n

	return l
}

// Queue joins a named queue group. NATS delivers each message to one
// matching subscriber in each group, regardless of the application.
func (l LiveSubscription) Queue(name string) QueueSubscription {
	if name == "" {
		l.s.err = cmp.Or(l.s.err, errors.New("laravelnats: Queue on "+l.s.subject+" needs a group name"))
	}
	l.s.queue = name

	return QueueSubscription{l.s}
}

// Durable reads the messages from the JetStream stream that stores the
// subject, through the durable consumer name, which the listener creates or
// updates. Messages sent while no nats:listen runs wait in the stream. A new
// consumer starts with the first message that the stream keeps, as in
// JetStream. Set DeliverPolicy in [DurableSubscription.Configure] to start
// elsewhere. Listeners using the same name on the same stream share the
// consumer, even across applications. Use distinct names for independent copies.
//
// When the handler returns an error or panics, the message is tried again
// after 1s, 10s, 1m, and 5m. Change this with [DurableSubscription.Tries] and
// [DurableSubscription.Backoff]. After the last try it is reported and not
// delivered again, and the stream's retention decides how long it stays.
// A message that doesn't decode, or whose handler returns an error made
// with [Reject], is reported and terminated at once.
// Handlers must be idempotent, because a message can arrive twice.
func (l LiveSubscription) Durable(name string) DurableSubscription {
	if name == "" {
		l.s.err = cmp.Or(l.s.err, errors.New("laravelnats: Durable on "+l.s.subject+" needs a consumer name"))
	}
	l.s.durable = name
	l.s.tries = 5
	l.s.backoff = []time.Duration{time.Second, 10 * time.Second, time.Minute, 5 * time.Minute}
	l.s.ackWait = 30 * time.Second

	return DurableSubscription{l.s}
}

// Bind reads an existing durable pull consumer of stream without managing
// its settings or lifetime. The consumer must use explicit acknowledgements,
// and the subscription's subject must cover everything it delivers.
func (l LiveSubscription) Bind(stream, consumer string) BoundSubscription {
	if stream == "" || consumer == "" {
		l.s.err = cmp.Or(l.s.err, errors.New("laravelnats: Bind on "+l.s.subject+" needs a stream and the name of an existing consumer"))
	}
	l.s.stream, l.s.durable, l.s.bound = stream, consumer, true

	return BoundSubscription{l.s}
}

// QueueSubscription shares live messages with the other members of its queue
// group. [LiveSubscription.Queue] returns one.
type QueueSubscription struct{ s subscription }

func (q QueueSubscription) spec() subscription { return q.s }

// Strict works as [LiveSubscription.Strict] does.
func (q QueueSubscription) Strict() QueueSubscription {
	q.s.strict = true

	return q
}

// Concurrency works as [LiveSubscription.Concurrency] does.
func (q QueueSubscription) Concurrency(n int) QueueSubscription {
	q.s.concurrency = n

	return q
}

// DurableSubscription reads a JetStream consumer that the listener manages.
// [LiveSubscription.Durable] returns one.
type DurableSubscription struct{ s subscription }

func (d DurableSubscription) spec() subscription { return d.s }

// Strict works as [LiveSubscription.Strict] does.
func (d DurableSubscription) Strict() DurableSubscription {
	d.s.strict = true

	return d
}

// Concurrency works as [LiveSubscription.Concurrency] does.
func (d DurableSubscription) Concurrency(n int) DurableSubscription {
	d.s.concurrency = n

	return d
}

// Tries sets how many times a message is handled before it is reported and not
// delivered again, including the first time. It defaults to 5. For no limit,
// set MaxDeliver to -1 in Configure.
func (d DurableSubscription) Tries(n int) DurableSubscription {
	d.s.tries = n

	return d
}

// Backoff sets the wait before each retry of a message whose handler failed.
// The last wait repeats. It defaults to 1s, 10s, 1m and 5m. It doesn't change
// AckWait, so a message whose process stopped is still delivered again after
// 30s by default.
func (d DurableSubscription) Backoff(waits ...time.Duration) DurableSubscription {
	d.s.backoff = waits

	return d
}

// Stream names the stream to read. Without it, the listener finds the stream
// by subject, and refuses to start when several streams store matching
// messages.
func (d DurableSubscription) Stream(name string) DurableSubscription {
	d.s.stream = name

	return d
}

// Fanout gives each process its own consumer, which starts with the first
// message that the stream keeps each time the process starts, unless
// Configure sets another DeliverPolicy. The consumer keeps the messages
// while the process is disconnected, and the process deletes it when it
// stops. The server deletes the consumer of a process that crashed after 5
// minutes. When a process is away longer than that, it creates its consumer
// again after the last message it handled, so it misses none that the stream
// still keeps.
func (d DurableSubscription) Fanout() DurableSubscription {
	d.s.fanout = true

	return d
}

// Configure calls configure once with the settings of the JetStream
// consumer, after the package fills them in, such as to set MaxAckPending,
// DeliverPolicy or a longer AckWait. It runs last, so MaxDeliver overrides
// [DurableSubscription.Tries], where -1 is unlimited, and BackOff overrides
// [DurableSubscription.Backoff]. BackOff also replaces AckWait, so the server
// delivers a message again when a process pauses for longer than the wait.
//
// Set FilterSubject or FilterSubjects to choose what the consumer delivers.
// The subscription's subject still finds the stream and names the [Param]
// tokens. As in JetStream, new filters on a consumer that exists apply to
// every process that reads it, and the consumer keeps its position.
//
// Keep Durable and AckPolicy unchanged, and leave HeadersOnly and
// DeliverSubject unset. AckWait (or each BackOff entry) must be at least
// 3 ns. Otherwise the application refuses to start.
//
// DeliverPolicy applies when the consumer is created. A consumer that exists
// keeps its position. If someone deletes a shared consumer, the listener
// creates it again with the policy set here, so DeliverNewPolicy skips the
// messages stored before then. The package sets where a fanout consumer that it
// creates again starts, and gives a fanout consumer one replica.
func (d DurableSubscription) Configure(configure func(*jetstream.ConsumerConfig)) DurableSubscription {
	d.s.configure = configure

	return d
}

// BoundSubscription reads a JetStream consumer that someone else manages.
// [LiveSubscription.Bind] returns one.
type BoundSubscription struct{ s subscription }

func (b BoundSubscription) spec() subscription { return b.s }

// Strict works as [LiveSubscription.Strict] does.
func (b BoundSubscription) Strict() BoundSubscription {
	b.s.strict = true

	return b
}

// Concurrency works as [LiveSubscription.Concurrency] does.
func (b BoundSubscription) Concurrency(n int) BoundSubscription {
	b.s.concurrency = n

	return b
}

// ReplySubscription answers requests, and shares them with every responder in
// the NATS micro group "q" by default. [Reply] and [ReplyMany] return one.
type ReplySubscription struct{ s subscription }

func (r ReplySubscription) spec() subscription { return r.s }

// Strict works as [LiveSubscription.Strict] does.
func (r ReplySubscription) Strict() ReplySubscription {
	r.s.strict = true

	return r
}

// Concurrency works as [LiveSubscription.Concurrency] does.
func (r ReplySubscription) Concurrency(n int) ReplySubscription {
	r.s.concurrency = n

	return r
}

// Queue replaces the queue group "q". One responder in each group answers a
// request.
func (r ReplySubscription) Queue(name string) ReplySubscription {
	r.s.queue = name

	return r
}

// Fanout answers each request once for every listener, without a queue group.
func (r ReplySubscription) Fanout() ReplySubscription {
	r.s.fanout = true

	return r
}
