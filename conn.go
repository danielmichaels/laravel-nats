package laravelnats

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	laravel "go.laravel.com"
)

// conn is the NATS connection that the package's features share. It
// connects on first use, and retries the connection on each later use until
// it succeeds.
type conn struct {
	connect func() (*nats.Conn, error)
	// shared is the embedded server that the application's processes share.
	shared *embedded
	// muted makes a publish check its message and send nothing, as it does in
	// the application's tests.
	muted bool
	// outbox makes a publish in a database transaction go through the
	// outbox table.
	outbox bool
	// propagateTraces is Config.PropagateTraces.
	propagateTraces bool
	// events is Config.EventsStream.
	events jetstream.StreamConfig
	// apiPrefix replaces $JS.API for a JetStream domain or an imported API.
	// It has no trailing dot, and is empty for the default.
	apiPrefix string
	// listen is the application's nats:listen command, for natstest.
	listen *listenCommand
	// options are the options that connect uses.
	options []nats.Option
	// sent, when natstest sets it, gets each publish that succeeded and each
	// request that left the client.
	sent func(*nats.Msg)
	// oneReplica gives each stream, bucket and consumer one replica, for
	// natstest's single server.
	oneReplica bool

	mu sync.Mutex
	nc *nats.Conn

	outboxMu     sync.Mutex
	relaying     bool
	relayPending func()

	// eventsMu guards eventsReady. It is apart from mu, because setting up
	// the stream waits for the server, and mu must not keep Connection
	// waiting.
	eventsMu    sync.Mutex
	eventsReady bool
}

// get returns the connection, and connects first if needed.
func (c *conn) get() (*nats.Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nc == nil {
		nc, err := c.connect()
		if err != nil {
			return nil, fmt.Errorf("laravelnats: connect: %w", err)
		}
		c.nc = nc
	}

	return c.nc, nil
}

// jetStream connects if needed and returns the JetStream API that the
// settings select.
func (c *conn) jetStream() (jetstream.JetStream, error) {
	nc, err := c.get()
	if err != nil {
		return nil, err
	}
	if c.oneReplica {
		js, err := jetstream.New(nc)
		return oneReplica{js}, err
	}
	if c.apiPrefix == "" {
		return jetstream.New(nc)
	}

	return jetstream.NewWithAPIPrefix(nc, c.apiPrefix)
}

// api returns the subject of a JetStream API endpoint.
func (c *conn) api(endpoint string) string {
	return cmp.Or(c.apiPrefix, "$JS.API") + "." + endpoint
}

// purge returns how many messages it removed, which jetstream.Stream.Purge
// doesn't.
func (c *conn) purge(ctx context.Context, stream string, req jetstream.StreamPurgeRequest) (int64, error) {
	nc, err := c.get()
	if err != nil {
		return 0, err
	}
	data, err := json.Marshal(req)
	if err != nil {
		return 0, err
	}
	ctx, cancel := requestContext(ctx)
	defer cancel()
	msg, err := nc.RequestWithContext(ctx, c.api("STREAM.PURGE."+stream), data)
	if err != nil {
		return 0, fmt.Errorf("laravelnats: purge %s: %w", req.Subject, err)
	}
	var res struct {
		Purged int64               `json:"purged"`
		Error  *jetstream.APIError `json:"error"`
	}
	if err := json.Unmarshal(msg.Data, &res); err != nil {
		return 0, err
	}
	if res.Error != nil {
		return 0, fmt.Errorf("laravelnats: purge %s: %w", req.Subject, res.Error)
	}

	return res.Purged, nil
}

// kvSubject returns the subject that writes a key. Leaf nodes and other
// accounts don't pass $KV, so the write goes through the API prefix, as
// jetstream.KeyValue sends it.
func (c *conn) kvSubject(subject string) string {
	if c.apiPrefix == "" {
		return subject
	}

	return c.api(subject)
}

// eventStream creates or updates the events stream, when the application
// lists subjects for it. It does nothing after it succeeds, until
// publishDurable finds the stream gone.
func (c *conn) eventStream(ctx context.Context) error {
	if len(c.events.Subjects) == 0 {
		return nil
	}
	c.eventsMu.Lock()
	defer c.eventsMu.Unlock()
	if c.eventsReady {
		return nil
	}
	js, err := c.jetStream()
	if err != nil {
		return err
	}
	// The application may add subjects to the events stream, so only its
	// retention and transform must match.
	if _, err := provision(ctx, js, c.events, false); err != nil {
		return fmt.Errorf("laravelnats: set up the events stream %s: %w", c.events.Name, err)
	}
	c.eventsReady = true

	return nil
}

// storesEvents reports whether the events stream stores subject.
func (c *conn) storesEvents(subject string) bool {
	return slices.ContainsFunc(c.events.Subjects, func(stored string) bool {
		return server.SubjectsCollide(stored, subject)
	})
}

// Close closes the connection and stops the shared
// embedded server if this process runs it.
func (c *conn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nc != nil {
		c.nc.Close()
	}
	if c.shared != nil {
		c.shared.stop()
	}

	return nil
}

// Connection returns the NATS connection of the application carried by ctx,
// and connects first if needed. The queue driver uses the same connection.
// The application closes it when it closes, so don't close it yourself.
// Connection panics if the application doesn't install the package.
// Use [JetStream] for the JetStream API, because jetstream.New on this
// connection ignores Config.JetStreamDomain and Config.JetStreamAPIPrefix.
func Connection(ctx context.Context) (*nats.Conn, error) {
	return laravel.ServicesOf[*conn](ctx).get()
}

// JetStream returns the native JetStream API on the connection of the
// application carried by ctx, with Config.JetStreamDomain or
// Config.JetStreamAPIPrefix applied. Use it for streams, key-value and object
// stores, or asynchronous publishes. As with [Connection], its publishes skip
// the outbox and also run in the application's tests. JetStream panics if the
// application doesn't install the package.
//
// Each call returns a new client. After an asynchronous publish, call its
// CleanupPublisher when you finish, or its subscription for acknowledgements
// stays on the shared connection.
func JetStream(ctx context.Context) (jetstream.JetStream, error) {
	return laravel.ServicesOf[*conn](ctx).jetStream()
}
