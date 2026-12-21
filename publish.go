package laravelnats

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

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
// A core publish doesn't wait for anyone, so subscribers that aren't
// connected miss the message. For a message that must be stored, use
// [DurablePublishable] instead.
//
// The package publishes as a listener, so an event dispatched in a database
// transaction publishes after the transaction commits, and a rollback
// discards it. A failed publish fails the dispatch, and the event's later
// listeners don't run. With Config.Outbox, an event dispatched in a
// transaction is written to the nats_outbox table in that transaction
// instead, so a crash after the commit can't lose it.
type Publishable interface {
	PublishOn() string
}

// DurablePublishable is an event that the package publishes to a JetStream
// stream when the application dispatches it, as jetstream.JetStream.Publish
// does. PublishDurableOn returns the subject, and returning "" skips the
// publish. The dispatch waits for the stream to acknowledge the message,
// and fails when no stream stores the subject.
//
//	type PaymentReceived struct {
//		PaymentID string `json:"payment_id"`
//	}
//
//	func (PaymentReceived) PublishDurableOn() string { return "payments.received" }
//
// An event may also define PublishID() string, and the stream drops a
// message whose ID it has seen within its duplicate window. An event can't
// be both Publishable and DurablePublishable.
type DurablePublishable interface {
	PublishDurableOn() string
}

// PublishOption configures [Publish] or [PublishDurable].
type PublishOption interface {
	applyPublish(*nats.Msg) error
}

// HeaderOption configures headers on both publishes and requests.
type HeaderOption interface {
	PublishOption
	RequestOption
}

type headerOption func(nats.Header) error

func (opt headerOption) applyPublish(msg *nats.Msg) error     { return opt(msg.Header) }
func (opt headerOption) applyRequest(o *requestOptions) error { return opt(o.header) }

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

// ErrConflict means a [PublishDurable] expectation didn't match the stream.
// Use errors.As to inspect the underlying [jetstream.APIError] when the
// server rejected the publish.
var ErrConflict = errors.New("laravelnats: publish expectation failed")

// WithExpectStream requires [PublishDurable] to publish to stream.
func WithExpectStream(stream string) PublishOption {
	return WithHeader(jetstream.ExpectedStreamHeader, stream)
}

// WithExpectLastSequence requires the stream's last sequence to equal seq.
func WithExpectLastSequence(seq uint64) PublishOption {
	return WithHeader(jetstream.ExpectedLastSeqHeader, strconv.FormatUint(seq, 10))
}

// WithExpectLastSequencePerSubject checks the last stream sequence on the
// publish subject. Zero requires that the subject has no messages.
func WithExpectLastSequencePerSubject(seq uint64) PublishOption {
	return WithHeader(jetstream.ExpectedLastSubjSeqHeader, strconv.FormatUint(seq, 10))
}

// WithExpectLastSequenceForSubject checks the last stream sequence on
// subject instead of the publish subject, in the same stream.
func WithExpectLastSequenceForSubject(seq uint64, subject string) PublishOption {
	return WithHeaders(nats.Header{
		jetstream.ExpectedLastSubjSeqHeader:     {strconv.FormatUint(seq, 10)},
		jetstream.ExpectedLastSubjSeqSubjHeader: {subject},
	})
}

// WithExpectLastMsgID requires the last message in the stream to have id.
func WithExpectLastMsgID(id string) PublishOption {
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
			if !server.IsValidSubject(values[0]) || h.Get(jetstream.ExpectedLastSubjSeqHeader) == "" {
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

// Publish publishes the JSON encoding of v to subject with a core publish,
// on the connection of the application carried by ctx. It doesn't wait for
// an acknowledgement, and subscribers that aren't connected miss the
// message. With Config.Outbox, Publish in a database transaction writes
// the message to the outbox and publishes it after the commit. When the
// application runs its tests, Publish does nothing, unless
// Config.PublishInTests is set.
func Publish(ctx context.Context, subject string, v any, opts ...PublishOption) error {
	return laravel.ServicesOf[*conn](ctx).publish(ctx, subject, v, false, opts...)
}

// PublishDurable publishes the JSON encoding of v to the JetStream stream
// that stores subject, and waits for the stream to acknowledge it. It fails
// when no stream stores subject. For a managed event subject, it
// creates the events stream first, and again when the stream is gone. With
// Config.Outbox, PublishDurable in a database transaction writes the
// message to the outbox and publishes it after the commit. Only
// [WithExpectStream] can be checked through the outbox. Sequence and
// last message ID checks require a direct publish and return [ErrConflict]
// on a mismatch. In tests, PublishDurable does nothing unless
// Config.PublishInTests is set.
func PublishDurable(ctx context.Context, subject string, v any, opts ...PublishOption) error {
	return laravel.ServicesOf[*conn](ctx).publish(ctx, subject, v, true, opts...)
}

// publishEvent publishes e to the subject it names with a core publish.
func (c *conn) publishEvent(ctx context.Context, e Publishable) error {
	if _, ok := e.(DurablePublishable); ok {
		return fmt.Errorf("laravelnats: the event %T has both PublishOn and PublishDurableOn, so it isn't published: keep one", e)
	}

	return c.publishEventOn(ctx, e, e.PublishOn(), false)
}

// publishDurableEvent publishes e to the stream that stores the subject it
// names.
func (c *conn) publishDurableEvent(ctx context.Context, e DurablePublishable) error {
	if _, ok := e.(Publishable); ok {
		// publishEvent fails the dispatch.
		return nil
	}

	return c.publishEventOn(ctx, e, e.PublishDurableOn(), true)
}

func (c *conn) publishEventOn(ctx context.Context, e any, subject string, durable bool) error {
	if subject == "" {
		return nil
	}
	var opts []PublishOption
	if identified, ok := e.(interface{ PublishID() string }); ok {
		if id := identified.PublishID(); id != "" {
			opts = append(opts, WithMessageID(id))
		}
	}

	return c.publish(ctx, subject, e, durable, opts...)
}

func (c *conn) publish(ctx context.Context, subject string, v any, durable bool, opts ...PublishOption) error {
	msg := nats.NewMsg(subject)
	for _, opt := range opts {
		if err := opt.applyPublish(msg); err != nil {
			return err
		}
	}
	outbox := c.outbox && db.InTransaction(ctx)
	if err := checkExpectations(msg.Header, durable, outbox); err != nil {
		return err
	}
	if c.muted {
		return nil
	}
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("laravelnats: encode the message to %s: %w", subject, err)
	}
	msg.Data = data
	if outbox {
		if err := c.checkManagedStream(msg); err != nil {
			return err
		}
		return c.store(ctx, msg, durable)
	}

	return c.send(ctx, msg, durable)
}

func (c *conn) checkManagedStream(msg *nats.Msg) error {
	stream := msg.Header.Get(jetstream.ExpectedStreamHeader)
	if stream != "" && stream != c.events.Name && c.storesEvents(msg.Subject) {
		return fmt.Errorf("%w: expected %q, managed stream is %q", ErrConflict, stream, c.events.Name)
	}
	return nil
}

func (c *conn) send(ctx context.Context, msg *nats.Msg, durable bool) error {
	if err := checkSubject(msg.Subject); err != nil {
		return err
	}
	if err := c.checkManagedStream(msg); err != nil {
		return err
	}
	nc, err := c.get()
	if err != nil {
		return err
	}
	if durable {
		err = c.publishDurable(ctx, nc, msg)
	} else {
		err = nc.PublishMsg(msg)
	}
	if err != nil {
		return fmt.Errorf("laravelnats: publish to %s: %w", msg.Subject, err)
	}

	return nil
}

// publishDurable publishes msg to the stream that stores its subject, and
// succeeds only when the stream acknowledges it. For a subject of the
// events stream, it creates the stream first, and the publish fails when
// another stream stores the subject. When no stream answers, such
// as after someone deleted the events stream, it creates the stream again
// and publishes msg once more.
func (c *conn) publishDurable(ctx context.Context, nc *nats.Conn, msg *nats.Msg) error {
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	events := c.storesEvents(msg.Subject)
	var opts []jetstream.PublishOpt
	if events {
		if err := c.eventStream(ctx, nc); err != nil {
			return err
		}
		opts = append(opts, jetstream.WithExpectStream(c.events.Name))
	}
	_, err = js.PublishMsg(ctx, msg, opts...)
	if events && errors.Is(err, jetstream.ErrNoStreamResponse) {
		c.eventsMu.Lock()
		c.eventsReady = false
		c.eventsMu.Unlock()
		if err := c.eventStream(ctx, nc); err != nil {
			return err
		}
		_, err = js.PublishMsg(ctx, msg, opts...)
	}
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) {
		switch server.ErrorIdentifier(apiErr.ErrorCode) {
		case server.JSStreamNotMatchErr, server.JSStreamWrongLastMsgIDErrF,
			server.JSStreamWrongLastSequenceErrF, server.JSStreamWrongLastSequenceConstantErr:
			return fmt.Errorf("%w: %w", ErrConflict, err)
		}
	}

	return err
}

// checkSubject returns an error that wraps nats.ErrBadSubject when no
// message can be published to subject.
func checkSubject(subject string) error {
	if !server.IsValidPublishSubject(subject) {
		return fmt.Errorf("laravelnats: publish to %q: %w", subject, nats.ErrBadSubject)
	}

	return nil
}
