package laravelnats

import (
	"context"
	"fmt"
	"sync"

	"github.com/nats-io/nats.go"

	laravel "go.laravel.com"
)

// conn is the NATS connection that the package's features share. It
// connects on first use, and retries the connection on each later use until
// it succeeds.
type conn struct {
	connect func() (*nats.Conn, error)
	// owns reports whether conn made its connection and so closes it.
	owns bool
	// shared is the embedded server that the application's processes share.
	shared *embedded
	// muted makes publishing do nothing, as it does in the application's
	// tests.
	muted bool
	// streams maps each subject published to whether a stream stores it.
	streams sync.Map

	mu sync.Mutex
	nc *nats.Conn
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

// Close closes the connection if conn made it, and stops the shared
// embedded server if this process runs it.
func (c *conn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nc != nil && c.owns {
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
func Connection(ctx context.Context) (*nats.Conn, error) {
	return laravel.ServicesOf[*conn](ctx).get()
}
