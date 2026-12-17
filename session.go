package laravelnats

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go.laravel.com/session"
	"go.laravel.com/web"
)

// sessionStore is a [session.Store] that keeps each session under its ID in
// a JetStream key-value bucket. Each write keeps the session for lifetime.
type sessionStore struct {
	*bucket
	lifetime time.Duration
}

type revision struct {
	id      string
	seq     uint64
	expires time.Time
}

var _ session.Store = (*sessionStore)(nil)

func newSessionStore(c *conn, name string, cfg jetstream.StreamConfig, lifetime time.Duration) *sessionStore {
	return &sessionStore{bucket: newBucket(c, "session", name, cfg), lifetime: lifetime}
}

// StartSession passes the same context to Read and Write, but only passes
// the session payload back to the store. Keep the revision on that request.
func (s *sessionStore) trackRevision(r *web.Request, next web.Next) *web.Response {
	ctx := context.WithValue(r.Context(), s, new(atomic.Pointer[revision]))
	return next(r.WithContext(ctx))
}

// Read returns the session id, or nil if it is missing or expired.
func (s *sessionStore) Read(ctx context.Context, id string) ([]byte, error) {
	e, err := s.read(ctx, s.key(escape(id)))
	if err != nil || !e.live {
		return nil, err
	}
	if slot, ok := ctx.Value(s).(*atomic.Pointer[revision]); ok {
		slot.Store(&revision{id, e.seq, e.expires})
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
	if slot, ok := ctx.Value(s).(*atomic.Pointer[revision]); ok {
		if r := slot.Swap(nil); r != nil && r.id == id && time.Now().Before(r.expires) {
			err := s.publish(ctx, message(subject, payload, time.Now().Add(s.lifetime)), &r.seq)
			// Both the client and the stream can reject oversized messages
			// before JetStream checks whether logout removed the session.
			if !conflicts(err) && !errors.Is(err, nats.ErrMaxPayload) &&
				!errors.Is(err, jetstream.ErrStreamMessageExceedsMaximum) {
				return err
			}
		}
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
