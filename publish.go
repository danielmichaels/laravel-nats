package laravelnats

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	laravel "go.laravel.com"
)

// Publishable is an event that the package publishes to NATS when the
// application dispatches it. PublishOn returns the subject, and returning ""
// skips the publish. The message's data is the event's JSON encoding, so
// any NATS client can read it, and struct json tags rename or omit fields.
//
//	type OrderCreated struct {
//		OrderID int64 `json:"order_id"`
//	}
//
//	func (OrderCreated) PublishOn() string { return "orders.created" }
//
// An event may also define PublishID() string. When a JetStream stream
// stores the subject, the stream drops a message whose ID it has seen
// within its duplicate window.
//
// The package publishes as a listener, so an event dispatched in a database
// transaction publishes after the transaction commits, and a rollback
// discards it. A failed publish fails the dispatch, and the event's later
// listeners don't run.
type Publishable interface {
	PublishOn() string
}

// Publish publishes the JSON encoding of v to subject on the connection of
// the application carried by ctx. When a JetStream stream stores subject,
// Publish waits for the stream to acknowledge the message. Otherwise it
// sends the message without an acknowledgement, and subscribers that aren't
// connected miss it. When the application runs its tests, Publish does
// nothing, unless Config.PublishInTests is set.
func Publish(ctx context.Context, subject string, v any) error {
	return laravel.ServicesOf[*conn](ctx).publish(ctx, subject, "", v)
}

// publishEvent publishes e to the subject it names.
func (c *conn) publishEvent(ctx context.Context, e Publishable) error {
	subject := e.PublishOn()
	if subject == "" {
		return nil
	}
	var id string
	if identified, ok := e.(interface{ PublishID() string }); ok {
		id = identified.PublishID()
	}

	return c.publish(ctx, subject, id, e)
}

func (c *conn) publish(ctx context.Context, subject, id string, v any) error {
	if c.muted {
		return nil
	}
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("laravelnats: encode the message to %s: %w", subject, err)
	}
	nc, err := c.get()
	if err != nil {
		return err
	}
	if err := c.eventStream(ctx, nc); err != nil {
		return err
	}
	msg := nats.NewMsg(subject)
	msg.Data = data
	if id != "" {
		msg.Header.Set(jetstream.MsgIDHeader, id)
	}

	stored, err := c.stored(ctx, nc, subject)
	if err != nil {
		return err
	}
	if !stored {
		return nc.PublishMsg(msg)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	if _, err := js.PublishMsg(ctx, msg); err != nil {
		return fmt.Errorf("laravelnats: publish to %s: %w", subject, err)
	}

	return nil
}

// stored reports whether a JetStream stream stores subject. It remembers
// the answer for each subject, so a stream created later doesn't make the
// process wait for acknowledgements, though the stream still stores the
// messages.
func (c *conn) stored(ctx context.Context, nc *nats.Conn, subject string) (bool, error) {
	if stored, ok := c.streams.Load(subject); ok {
		return stored.(bool), nil
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return false, err
	}
	_, err = js.StreamNameBySubject(ctx, subject)
	switch {
	case err == nil:
	case errors.Is(err, jetstream.ErrStreamNotFound), errors.Is(err, jetstream.ErrJetStreamNotEnabled), errors.Is(err, nats.ErrNoResponders):
		c.streams.Store(subject, false)
		return false, nil
	default:
		return false, fmt.Errorf("laravelnats: find the stream that stores %s: %w", subject, err)
	}
	c.streams.Store(subject, true)

	return true, nil
}
