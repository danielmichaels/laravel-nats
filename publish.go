package laravelnats

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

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

// Publish publishes the JSON encoding of v to subject with a core publish,
// on the connection of the application carried by ctx. It doesn't wait for
// an acknowledgement, and subscribers that aren't connected miss the
// message. With Config.Outbox, Publish in a database transaction writes
// the message to the outbox and publishes it after the commit. When the
// application runs its tests, Publish does nothing, unless
// Config.PublishInTests is set.
func Publish(ctx context.Context, subject string, v any) error {
	return laravel.ServicesOf[*conn](ctx).publish(ctx, subject, "", v, false)
}

// PublishDurable publishes the JSON encoding of v to the JetStream stream
// that stores subject, and waits for the stream to acknowledge it. It fails
// when no stream stores subject. For a managed event subject, it
// creates the events stream first, and again when the stream is gone. With
// Config.Outbox, PublishDurable in a database transaction writes the
// message to the outbox and publishes it after the commit. When the
// application runs its tests, PublishDurable does nothing, unless
// Config.PublishInTests is set.
func PublishDurable(ctx context.Context, subject string, v any) error {
	return laravel.ServicesOf[*conn](ctx).publish(ctx, subject, "", v, true)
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
	var id string
	if identified, ok := e.(interface{ PublishID() string }); ok {
		id = identified.PublishID()
	}

	return c.publish(ctx, subject, id, e, durable)
}

func (c *conn) publish(ctx context.Context, subject, id string, v any, durable bool) error {
	if c.muted {
		return nil
	}
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("laravelnats: encode the message to %s: %w", subject, err)
	}
	if c.outbox && db.InTransaction(ctx) {
		return c.store(ctx, subject, id, data, durable)
	}

	return c.send(ctx, subject, id, data, durable)
}

// send publishes data to subject: to the stream that stores subject when
// durable is set, and with a core publish otherwise.
func (c *conn) send(ctx context.Context, subject, id string, data []byte, durable bool) error {
	if err := checkSubject(subject); err != nil {
		return err
	}
	nc, err := c.get()
	if err != nil {
		return err
	}
	msg := nats.NewMsg(subject)
	msg.Data = data
	if id != "" {
		msg.Header.Set(jetstream.MsgIDHeader, id)
	}
	if durable {
		err = c.publishDurable(ctx, nc, msg)
	} else {
		err = nc.PublishMsg(msg)
	}
	if err != nil {
		return fmt.Errorf("laravelnats: publish to %s: %w", subject, err)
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
