package laravelnats

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/net/http/httpguts"

	laravel "go.laravel.com"
	"go.laravel.com/db"
)

// Publishable is an event that the package publishes to NATS with a core
// publish when the application dispatches it, as nats.Conn.Publish does.
// PublishOn returns the subject, and returning "" skips the publish. The
// message's data is the event's JSON encoding, so any NATS client can read
// it, and struct json tags rename or omit fields.
//
//	type PriceChanged struct {
//		SKU string `json:"sku"`
//	}
//
//	func (PriceChanged) PublishOn() string { return "prices.changed" }
//
// The subject can name tokens, such as "prices.{sku}.changed". The publish
// fills each one from the event's exported string or integer field with that
// name in its nats tag:
//
//	SKU string `json:"sku" nats:"sku"`
//
// It fails when no field has the tag, or when the value isn't one valid
// subject token, such as "" or "7.eu". To find a missing tag when the
// application starts, return the String of a [Pattern] of the event's type.
//
// A core publish doesn't wait for anyone, so subscribers that aren't
// connected miss the message. For a message that must be stored, use
// [DurablePublishable] instead.
//
// The package publishes as a listener, so an event dispatched in a database
// transaction publishes after the transaction commits, and a rollback
// discards it. The listener builds the subject and encodes the body at
// dispatch, so later changes to the event cannot change the message.
// With Config.Outbox, an event dispatched in a transaction is written to the
// nats_outbox table in that transaction instead, so a crash after the commit
// can't lose it.
type Publishable interface {
	PublishOn() string
}

// DurablePublishable is an event that the package publishes to a JetStream
// stream when the application dispatches it, as jetstream.JetStream.Publish
// does. PublishDurableOn returns the subject, which can name tokens as in
// [Publishable], and returning "" skips the publish. The dispatch waits for
// the stream to acknowledge the message, and fails when no stream stores the
// subject. In an outbox transaction, the background publisher waits for the
// acknowledgement instead.
//
//	type PaymentReceived struct {
//		PaymentID string `json:"payment_id"`
//	}
//
//	func (PaymentReceived) PublishDurableOn() string { return "payments.received" }
//
// An event may also define MessageID() string, and the stream drops a
// message whose ID it has seen within its duplicate window. An event can't
// be both Publishable and DurablePublishable.
type DurablePublishable interface {
	PublishDurableOn() string
}

// PublishDurableOption configures [PublishDurable]. It is a [PublishOption],
// [WithAck], or an expectation such as [WithExpectStream].
type PublishDurableOption interface {
	applyPublish(*publishOptions) error
}

// PublishOption configures [Publish] or [PublishDurable].
type PublishOption interface {
	PublishDurableOption
	publishOption()
}

type publishOptions struct {
	durable     bool
	afterCommit bool
	header      nats.Header
	ack         *jetstream.PubAck
}

type publishDurableOption func(*publishOptions) error

func (opt publishDurableOption) applyPublish(o *publishOptions) error { return opt(o) }

// HeaderOption configures headers on both publishes and requests.
type HeaderOption interface {
	PublishOption
	RequestOption
}

type headerOption func(nats.Header) error

func (opt headerOption) applyPublish(o *publishOptions) error { return opt(o.header) }
func (opt headerOption) applyRequest(o *requestOptions) error { return opt(o.header) }
func (headerOption) publishOption()                           {}
func (headerOption) requestOption()                           {}

// WithHeader appends a value to a case-sensitive NATS header.
// Nats-Msg-Id accepts a single non-empty value without spaces around it.
func WithHeader(name, value string) HeaderOption {
	return headerOption(func(h nats.Header) error {
		return addHeader(h, name, value)
	})
}

// WithHeaders copies headers and appends each value as [WithHeader] does.
func WithHeaders(headers nats.Header) HeaderOption {
	values := http.Header(headers).Clone()
	return headerOption(func(h nats.Header) error {
		for name, vs := range values {
			for _, value := range vs {
				if err := addHeader(h, name, value); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// WithMessageID sets Nats-Msg-Id for [Publish] or [PublishDurable].
// JetStream drops duplicate IDs within the stream's duplicate window.
func WithMessageID(id string) PublishOption {
	return WithHeader(nats.MsgIdHdr, id)
}

// WithAck makes [PublishDurable] store the stream's acknowledgement in ack.
// Pass ack.Sequence to [WithExpectLastSequencePerSubject] to chain the
// next publish to the subject. WithAck fails in an outbox transaction, which
// publishes nothing before the commit. When a test sends
// nothing, ack stays unchanged.
func WithAck(ack *jetstream.PubAck) PublishDurableOption {
	return publishDurableOption(func(o *publishOptions) error {
		if ack == nil {
			return fmt.Errorf("laravelnats: WithAck needs a PubAck to fill: %w", nats.ErrInvalidArg)
		}
		o.ack = ack
		return nil
	})
}

// LastSequence returns the stream sequence of the last message on
// subject, or 0 when the subject has no messages. Pass it to
// [WithExpectLastSequencePerSubject] to publish only when no other message
// on subject came first. It fails when no stream stores subject, unless
// subject is a managed event subject whose stream doesn't exist yet. When
// the application runs its tests, LastSequence returns an error, unless the
// test uses natstest, which is recommended, or Config.PublishInTests is set.
func LastSequence(ctx context.Context, subject string) (uint64, error) {
	return laravel.ServicesOf[*conn](ctx).lastSequence(ctx, subject)
}

func (c *conn) lastSequence(ctx context.Context, subject string) (uint64, error) {
	if err := checkSubject(subject); err != nil {
		return 0, err
	}
	if c.muted {
		return 0, fmt.Errorf("laravelnats: LastSequence on %s doesn't run in tests: use natstest to read the stream", subject)
	}
	nc, err := c.get()
	if err != nil {
		return 0, err
	}
	js, err := c.jetStream(nc)
	if err != nil {
		return 0, err
	}
	name, err := js.StreamNameBySubject(ctx, subject)
	if errors.Is(err, jetstream.ErrStreamNotFound) && c.storesEvents(subject) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("laravelnats: find the stream that stores %s: %w", subject, err)
	}
	stream, err := js.Stream(ctx, name)
	if err != nil {
		return 0, fmt.Errorf("laravelnats: read the stream %s: %w", name, err)
	}
	msg, err := stream.GetLastMsgForSubject(ctx, subject)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("laravelnats: read the last message on %s: %w", subject, err)
	}
	return msg.Sequence, nil
}

// ErrConflict means a [PublishDurable] expectation didn't match the stream.
// Use errors.As to inspect the underlying [jetstream.APIError] when the
// server rejected the publish.
var ErrConflict = errors.New("laravelnats: publish expectation failed")

// WithExpectStream requires [PublishDurable] to publish to stream.
func WithExpectStream(stream string) PublishDurableOption {
	return WithHeader(jetstream.ExpectedStreamHeader, stream)
}

// WithExpectLastSequence requires the stream's last sequence to equal seq.
func WithExpectLastSequence(seq uint64) PublishDurableOption {
	return WithHeader(jetstream.ExpectedLastSeqHeader, strconv.FormatUint(seq, 10))
}

// WithExpectLastSequencePerSubject checks the last stream sequence on the
// publish subject. Zero requires that the subject has no messages.
func WithExpectLastSequencePerSubject(seq uint64) PublishDurableOption {
	return WithHeader(jetstream.ExpectedLastSubjSeqHeader, strconv.FormatUint(seq, 10))
}

// WithExpectLastSequenceForSubject checks the last stream sequence on
// subject instead of the publish subject, in the same stream.
func WithExpectLastSequenceForSubject(seq uint64, subject string) PublishDurableOption {
	return WithHeaders(nats.Header{
		jetstream.ExpectedLastSubjSeqHeader:     {strconv.FormatUint(seq, 10)},
		jetstream.ExpectedLastSubjSeqSubjHeader: {subject},
	})
}

// WithExpectLastMsgID requires the last message in the stream to have id.
func WithExpectLastMsgID(id string) PublishDurableOption {
	return WithHeader(jetstream.ExpectedLastMsgIDHeader, id)
}

func checkExpectations(h nats.Header, durable, outbox bool) error {
	for _, name := range [...]string{
		jetstream.ExpectedStreamHeader, jetstream.ExpectedLastMsgIDHeader,
		jetstream.ExpectedLastSeqHeader, jetstream.ExpectedLastSubjSeqHeader, jetstream.ExpectedLastSubjSeqSubjHeader,
	} {
		values, ok := h[name]
		if !ok {
			continue
		}
		if !durable {
			return fmt.Errorf("laravelnats: %s requires PublishDurable: %w", name, nats.ErrInvalidArg)
		}
		if outbox && name != jetstream.ExpectedStreamHeader {
			return fmt.Errorf("laravelnats: the outbox can't check %s before commit: %w", name, nats.ErrInvalidArg)
		}
		if len(values) != 1 || strings.TrimSpace(values[0]) == "" {
			return fmt.Errorf("laravelnats: %s needs one non-empty value: %w", name, nats.ErrInvalidArg)
		}
		switch name {
		case jetstream.ExpectedLastSeqHeader, jetstream.ExpectedLastSubjSeqHeader:
			if _, err := strconv.ParseUint(values[0], 10, 64); err != nil {
				return fmt.Errorf("laravelnats: invalid %s: %w", name, nats.ErrInvalidArg)
			}
		case jetstream.ExpectedLastSubjSeqSubjHeader:
			if !server.IsValidSubject(values[0]) || strings.ContainsAny(values[0], "{}") || h.Get(jetstream.ExpectedLastSubjSeqHeader) == "" {
				return fmt.Errorf("laravelnats: expected subject requires a valid subject and sequence: %w", nats.ErrInvalidArg)
			}
		}
	}
	return nil
}

func addHeader(h nats.Header, name, value string) error {
	if !httpguts.ValidHeaderFieldName(name) || !httpguts.ValidHeaderFieldValue(value) {
		return fmt.Errorf("laravelnats: invalid header %q: %w", name, nats.ErrBadHeaderMsg)
	}
	if name == nats.MsgIdHdr && (strings.TrimSpace(value) != value || value == "" || h.Get(name) != "") {
		return fmt.Errorf("laravelnats: Nats-Msg-Id needs one non-empty value without surrounding spaces: %w", nats.ErrBadHeaderMsg)
	}
	h.Add(name, value)
	return nil
}

// Publish publishes the JSON encoding of v, or the bytes of a [Raw], to
// subject with a core publish,
// on the connection of the application carried by ctx. It doesn't wait for
// an acknowledgement, and subscribers that aren't connected miss the
// message. It fills each {name} in subject from the field of v tagged
// nats:"name", as for a [Publishable] event. With Config.Outbox, Publish in
// a database transaction writes the message to the outbox for background
// delivery after commit. When the application runs its tests, Publish checks
// the subject and encodes v, but sends nothing, unless the test uses natstest,
// which is recommended, or Config.PublishInTests is set.
func Publish(ctx context.Context, subject string, v any, opts ...PublishOption) error {
	return publish(ctx, laravel.ServicesOf[*conn](ctx), subject, v, publishOptions{}, opts)
}

// PublishDurable publishes the JSON encoding of v, or the bytes of a [Raw],
// to the JetStream stream
// that stores subject, and waits for the stream to acknowledge it. It fails
// when no stream stores subject, and fills each {name} in it as [Publish]
// does. For a managed event subject, it creates the events stream first, and
// again when the stream is gone. With
// Config.Outbox, PublishDurable in a database transaction writes the
// message to the outbox for background delivery after commit. Only
// [WithExpectStream] can be checked through the outbox. Sequence and
// last message ID checks require a direct publish and return [ErrConflict]
// on a mismatch. In tests, PublishDurable sends only when [Publish] does.
func PublishDurable(ctx context.Context, subject string, v any, opts ...PublishDurableOption) error {
	return publish(ctx, laravel.ServicesOf[*conn](ctx), subject, v, publishOptions{durable: true}, opts)
}

// publishEvent publishes e to the subject it names with a core publish.
func (c *conn) publishEvent(ctx context.Context, e Publishable) error {
	return c.publishEventOn(ctx, e, false)
}

// publishDurableEvent publishes e to the stream that stores the subject it
// names.
func (c *conn) publishDurableEvent(ctx context.Context, e DurablePublishable) error {
	return c.publishEventOn(ctx, e, true)
}

type receivedKey struct{}

// receivedEvent is an event that came from NATS, until its dispatch reaches
// the package's listeners.
type receivedEvent struct {
	event   reflect.Type
	skipped atomic.Bool
}

// received makes the dispatch of e with the returned context skip e's
// publish. Events that e's listeners dispatch are published, also those of
// e's type.
func received(ctx context.Context, e any) context.Context {
	return context.WithValue(ctx, receivedKey{}, &receivedEvent{event: reflect.TypeOf(e)})
}

func eventSubject(e any) (string, error) {
	if v := reflect.ValueOf(e); v.Kind() == reflect.Pointer && v.IsNil() {
		return "", fmt.Errorf("laravelnats: nil event %T: %w", e, nats.ErrBadSubject)
	}
	switch p := e.(type) {
	case interface {
		Publishable
		DurablePublishable
	}:
		return "", fmt.Errorf("laravelnats: the event %T has both PublishOn and PublishDurableOn, so it isn't published: keep one", e)
	case Publishable:
		return p.PublishOn(), nil
	case DurablePublishable:
		return p.PublishDurableOn(), nil
	}
	return "", nil
}

func (c *conn) publishEventOn(ctx context.Context, e any, durable bool) error {
	if r, ok := ctx.Value(receivedKey{}).(*receivedEvent); ok && r.event == reflect.TypeOf(e) && r.skipped.CompareAndSwap(false, true) {
		return nil
	}
	subject, err := eventSubject(e)
	if err != nil || subject == "" {
		return err
	}
	var opts []PublishOption
	if identified, ok := e.(interface{ MessageID() string }); ok {
		if id := identified.MessageID(); id != "" {
			opts = append(opts, WithMessageID(id))
		}
	}

	o := publishOptions{durable: durable}
	if !c.outbox && db.InTransaction(ctx) {
		immediate, ok := e.(interface{ AtDispatch() bool })
		o.afterCommit = !ok || !immediate.AtDispatch()
	}
	return publish(ctx, c, subject, e, o, opts)
}

func publish[O PublishDurableOption](ctx context.Context, c *conn, subject string, v any, o publishOptions, opts []O) error {
	subject, err := expandSubject(subject, v)
	if err != nil {
		return err
	}
	msg := nats.NewMsg(subject)
	o.header = msg.Header
	for _, opt := range opts {
		if err := opt.applyPublish(&o); err != nil {
			return err
		}
	}
	outbox := c.outbox && db.InTransaction(ctx)
	if err := checkExpectations(msg.Header, o.durable, outbox); err != nil {
		return err
	}
	if o.ack != nil && outbox {
		return fmt.Errorf("laravelnats: WithAck can't be used in an outbox transaction: %w", nats.ErrInvalidArg)
	}
	msg.Data, err = encodeBody(v)
	if err != nil {
		return fmt.Errorf("laravelnats: encode the message to %s: %w", subject, err)
	}
	if c.muted {
		return nil
	}
	if outbox {
		if err := c.checkManagedStream(msg); err != nil {
			return err
		}
		return c.store(ctx, msg, o.durable)
	}
	if o.afterCommit {
		return db.AfterCommit(ctx, func(ctx context.Context) error {
			_, err := c.send(ctx, msg, o.durable)
			return err
		})
	}
	ack, err := c.send(ctx, msg, o.durable)
	if err == nil && o.ack != nil {
		*o.ack = *ack
	}

	return err
}

func (c *conn) checkManagedStream(msg *nats.Msg) error {
	stream := msg.Header.Get(jetstream.ExpectedStreamHeader)
	if stream != "" && stream != c.events.Name && c.storesEvents(msg.Subject) {
		return fmt.Errorf("%w: expected %q, managed stream is %q", ErrConflict, stream, c.events.Name)
	}
	return nil
}

// send publishes msg, and returns the stream's acknowledgement of a
// durable publish.
func (c *conn) send(ctx context.Context, msg *nats.Msg, durable bool) (*jetstream.PubAck, error) {
	if err := checkSubject(msg.Subject); err != nil {
		return nil, err
	}
	if err := c.checkManagedStream(msg); err != nil {
		return nil, err
	}
	nc, err := c.get()
	if err != nil {
		return nil, err
	}
	var ack *jetstream.PubAck
	if durable {
		ack, err = c.publishDurable(ctx, nc, msg)
	} else {
		err = nc.PublishMsg(msg)
	}
	if err != nil {
		return nil, fmt.Errorf("laravelnats: publish to %s: %w", msg.Subject, err)
	}
	if c.sent != nil {
		c.sent(msg)
	}

	return ack, nil
}

// publishDurable publishes msg to the stream that stores its subject, and
// succeeds only when the stream acknowledges it. For a subject of the
// events stream, it creates the stream first, and the publish fails when
// another stream stores the subject. When no stream answers, such
// as after someone deleted the events stream, it creates the stream again
// and publishes msg once more.
func (c *conn) publishDurable(ctx context.Context, nc *nats.Conn, msg *nats.Msg) (*jetstream.PubAck, error) {
	js, err := c.jetStream(nc)
	if err != nil {
		return nil, err
	}
	events := c.storesEvents(msg.Subject)
	var opts []jetstream.PublishOpt
	if events {
		if err := c.eventStream(ctx, nc); err != nil {
			return nil, err
		}
		opts = append(opts, jetstream.WithExpectStream(c.events.Name))
	}
	ack, err := js.PublishMsg(ctx, msg, opts...)
	if events && errors.Is(err, jetstream.ErrNoStreamResponse) {
		c.eventsMu.Lock()
		c.eventsReady = false
		c.eventsMu.Unlock()
		if err := c.eventStream(ctx, nc); err != nil {
			return nil, err
		}
		ack, err = js.PublishMsg(ctx, msg, opts...)
	}
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) {
		switch server.ErrorIdentifier(apiErr.ErrorCode) {
		case server.JSStreamNotMatchErr, server.JSStreamWrongLastMsgIDErrF,
			server.JSStreamWrongLastSequenceErrF, server.JSStreamWrongLastSequenceConstantErr:
			return nil, fmt.Errorf("%w: %w", ErrConflict, err)
		}
	}

	return ack, err
}

// checkSubject returns an error that wraps nats.ErrBadSubject when no
// message can be published to subject. A wildcard subscription would
// receive an unexpanded {name} as if it were a value.
func checkSubject(subject string) error {
	if strings.ContainsAny(subject, "{}") {
		return fmt.Errorf("laravelnats: %q has braces: build a concrete subject with Pattern.Build: %w", subject, nats.ErrBadSubject)
	}
	if !server.IsValidPublishSubject(subject) {
		return fmt.Errorf("laravelnats: publish to %q: %w", subject, nats.ErrBadSubject)
	}

	return nil
}
