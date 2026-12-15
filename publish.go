package laravelnats

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"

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
// connected miss it. A subject of Config.EventsSubjects always goes to a
// stream: Publish creates the events stream again when it is gone, and
// fails when no stream stores the message. When the application runs its
// tests, Publish does nothing, unless Config.PublishInTests is set.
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
	msg := nats.NewMsg(subject)
	msg.Data = data
	if id != "" {
		msg.Header.Set(jetstream.MsgIDHeader, id)
	}
	if c.storesEvents(subject) {
		return c.storeEvent(ctx, nc, msg)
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
		// The stream may be gone or no longer store subject, so the next
		// publish looks for it again.
		c.streams.Delete(subject)
		return fmt.Errorf("laravelnats: publish to %s: %w", subject, err)
	}

	return nil
}

// storeEvent publishes msg to the events stream, and succeeds only when a
// stream stores it. When no stream takes msg, such as after someone
// deleted the events stream, storeEvent creates the stream again and
// publishes msg once more.
func (c *conn) storeEvent(ctx context.Context, nc *nats.Conn, msg *nats.Msg) error {
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	if err := c.eventStream(ctx, nc); err != nil {
		return err
	}
	_, err = js.PublishMsg(ctx, msg)
	if errors.Is(err, jetstream.ErrNoStreamResponse) {
		c.eventsMu.Lock()
		c.eventsReady = false
		c.eventsMu.Unlock()
		if err := c.eventStream(ctx, nc); err != nil {
			return err
		}
		_, err = js.PublishMsg(ctx, msg)
	}
	if err != nil {
		return fmt.Errorf("laravelnats: publish to %s: %w", msg.Subject, err)
	}

	return nil
}

// streamCheck is what stored found for a subject.
type streamCheck struct {
	stored bool
	// at is when stored looked.
	at time.Time
}

// streamRecheck is how long stored trusts that no stream stores a subject.
// A stream created later, or JetStream that was starting, is found after
// it.
const streamRecheck = time.Minute

// stored reports whether a JetStream stream stores subject. It remembers a
// stream until a publish to it fails, and the lack of one for
// streamRecheck.
func (c *conn) stored(ctx context.Context, nc *nats.Conn, subject string) (bool, error) {
	if found, ok := c.streams.Load(subject); ok {
		if check := found.(streamCheck); check.stored || time.Since(check.at) < streamRecheck {
			return check.stored, nil
		}
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return false, err
	}
	_, err = js.StreamNameBySubject(ctx, subject)
	switch {
	case err == nil:
	case errors.Is(err, jetstream.ErrStreamNotFound), errors.Is(err, jetstream.ErrJetStreamNotEnabled), errors.Is(err, nats.ErrNoResponders):
		c.streams.Store(subject, streamCheck{at: time.Now()})
		return false, nil
	default:
		return false, fmt.Errorf("laravelnats: find the stream that stores %s: %w", subject, err)
	}
	c.streams.Store(subject, streamCheck{stored: true, at: time.Now()})

	return true, nil
}
