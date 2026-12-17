package laravelnats

import (
	"context"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go.laravel.com/session"
)

// sessionStore is a [session.Store] that keeps each session under its ID in
// a JetStream key-value bucket. Each write keeps the session for lifetime.
type sessionStore struct {
	*bucket
	lifetime time.Duration
}

var _ session.Store = (*sessionStore)(nil)

func newSessionStore(c *conn, name string, cfg jetstream.StreamConfig, lifetime time.Duration) *sessionStore {
	return &sessionStore{newBucket(c, "session", name, cfg), lifetime}
}

// Read returns the session id, or nil if it is missing or expired.
func (s *sessionStore) Read(ctx context.Context, id string) ([]byte, error) {
	e, err := s.read(ctx, s.key(escape(id)))
	if err != nil || !e.live {
		return nil, err
	}

	return e.value, nil
}

// Write stores the session id for the lifetime. When write.Existing is
// true, it writes only if the session still exists, so a session that a
// logout destroyed stays destroyed.
func (s *sessionStore) Write(ctx context.Context, id string, payload []byte, write session.Write) error {
	subject := s.key(escape(id))
	if !write.Existing {
		return s.publish(ctx, message(subject, payload, time.Now().Add(s.lifetime)), nil)
	}
	_, err := s.swap(ctx, subject, func(current entry) (*nats.Msg, error) {
		if !current.live {
			return nil, nil
		}

		return message(subject, payload, time.Now().Add(s.lifetime)), nil
	})

	return err
}

// Destroy removes the session id.
func (s *sessionStore) Destroy(ctx context.Context, id string) error {
	return s.purge(ctx, s.key(escape(id)))
}
