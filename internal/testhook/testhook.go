// Package testhook lets natstest reach the application's NATS connection
// without an exported API for it.
package testhook

import (
	"context"

	"github.com/nats-io/nats.go"
)

// Message is a message that the application published or requested.
type Message struct {
	Subject string
	Data    []byte
}

// Connect points the application carried by ctx at server, turns publishing in
// tests on, and calls sent for each publish that succeeded and each request that
// left the client.
var Connect func(ctx context.Context, server nats.InProcessConnProvider, sent func(Message)) error

// Listen runs nats:listen for the application carried by ctx until ctx ends.
// It calls ready once it listens, and handled after each handler returns.
var Listen func(ctx context.Context, services []string, ready func(), handled func(subject string, err error)) error

// Relaying reports whether the application carried by ctx is publishing
// messages from its outbox.
var Relaying func(ctx context.Context) bool

// Disconnect sends what the application carried by ctx has buffered and closes
// its connection.
var Disconnect func(ctx context.Context)
