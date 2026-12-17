package laravelnats

import (
	"context"
	"sync"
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

	// found is the revision that Read last found of each live session, so
	// the Write at the end of the same request doesn't read it again.
	mu    sync.Mutex
	found map[string]revision
}

type revision struct {
	seq     uint64
	expires time.Time
}

// foundMax bounds found, which keeps a revision until its Write. Requests
// that fail before they write leave theirs behind.
const foundMax = 4096

var _ session.Store = (*sessionStore)(nil)

func newSessionStore(c *conn, name string, cfg jetstream.StreamConfig, lifetime time.Duration) *sessionStore {
	return &sessionStore{bucket: newBucket(c, "session", name, cfg), lifetime: lifetime}
}

// Read returns the session id, or nil if it is missing or expired.
func (s *sessionStore) Read(ctx context.Context, id string) ([]byte, error) {
	subject := s.key(escape(id))
	e, err := s.read(ctx, subject)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil || !e.live {
		delete(s.found, subject)
		return nil, err
	}
	if s.found == nil || len(s.found) >= foundMax {
		s.found = make(map[string]revision)
	}
	s.found[subject] = revision{e.seq, e.expires}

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
	// The revision that Read found is still the session when the server
	// accepts it as the key's last sequence. A write, a logout, or the
	// server's expiry since then makes the server refuse, and the session
	// is read again.
	s.mu.Lock()
	r, ok := s.found[subject]
	delete(s.found, subject)
	s.mu.Unlock()
	if ok && time.Now().Before(r.expires) {
		err := s.publish(ctx, message(subject, payload, time.Now().Add(s.lifetime)), &r.seq)
		if !conflicts(err) {
			return err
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
