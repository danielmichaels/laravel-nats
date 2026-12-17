package laravelnats

import (
	"bytes"
	"context"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go.laravel.com/cache"
)

// cacheStore is a [cache.Store] that keeps values and locks in a JetStream
// key-value bucket. Values are under the keys v.<key> and locks under
// l.<name>, so Flush keeps the locks.
type cacheStore struct {
	*bucket
}

var _ cache.Store = (*cacheStore)(nil)

func newCacheStore(c *conn, name string, cfg jetstream.StreamConfig) *cacheStore {
	requireSetting(cfg.Name, "MaxMsgsPerSubject", &cfg.MaxMsgsPerSubject, 1)
	requireSetting(cfg.Name, "Discard", &cfg.Discard, jetstream.DiscardNew)

	return &cacheStore{newBucket(c, "cache", name, cfg)}
}

func (s *cacheStore) value(key string) string {
	return s.key("v", escape(key))
}

func (s *cacheStore) lock(name string) string {
	return s.key("l", escape(name))
}

// Get returns the value of key, or nil if it is missing or expired.
func (s *cacheStore) Get(ctx context.Context, key string) ([]byte, error) {
	e, err := s.read(ctx, s.value(key))
	if err != nil || !e.live {
		return nil, err
	}

	return e.value, nil
}

// Put stores value under key for ttl.
func (s *cacheStore) Put(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return s.publish(ctx, message(s.value(key), value, time.Now().Add(ttl)), nil)
}

// CompareAndSwap stores value under key for ttl if its value is old, or if
// old is nil and key is missing or expired.
func (s *cacheStore) CompareAndSwap(ctx context.Context, key string, old, value []byte, ttl time.Duration) (bool, error) {
	subject := s.value(key)

	return s.swap(ctx, subject, func(current entry) (*nats.Msg, error) {
		matches := old == nil && !current.live || old != nil && current.live && bytes.Equal(current.value, old)
		if !matches {
			return nil, nil
		}

		return message(subject, value, time.Now().Add(ttl)), nil
	})
}

// Increment adds by to the integer under key and keeps its expiry.
func (s *cacheStore) Increment(ctx context.Context, key string, by int64) (int64, bool, error) {
	subject := s.value(key)
	var total int64
	found, err := s.swap(ctx, subject, func(current entry) (*nats.Msg, error) {
		if !current.live {
			return nil, nil
		}
		n, err := strconv.ParseInt(string(current.value), 10, 64)
		if err != nil {
			return nil, cache.ErrNotInteger
		}
		total = n + by

		return message(subject, strconv.AppendInt(nil, total, 10), current.expires), nil
	})
	if err != nil || !found {
		return 0, false, err
	}

	return total, true, nil
}

// Forget removes key.
func (s *cacheStore) Forget(ctx context.Context, key string) error {
	return s.purge(ctx, s.value(key))
}

// Flush removes every value and keeps the locks.
func (s *cacheStore) Flush(ctx context.Context) error {
	return s.purge(ctx, s.key("v", ">"))
}

// AcquireLock takes the lock name for owner for ttl unless another owner
// holds it, and extends it when owner holds it.
func (s *cacheStore) AcquireLock(ctx context.Context, name, owner string, ttl time.Duration) (bool, error) {
	subject := s.lock(name)

	return s.swap(ctx, subject, func(current entry) (*nats.Msg, error) {
		if current.live && string(current.value) != owner {
			return nil, nil
		}

		return message(subject, []byte(owner), time.Now().Add(ttl)), nil
	})
}

// ReleaseLock removes the lock name if owner holds it, or whoever holds it
// when owner is empty.
func (s *cacheStore) ReleaseLock(ctx context.Context, name, owner string) (bool, error) {
	subject := s.lock(name)
	for {
		current, err := s.read(ctx, subject)
		if err != nil {
			return false, err
		}
		if !current.live || owner != "" && string(current.value) != owner {
			return false, nil
		}
		released, err := s.purgeRevision(ctx, subject, current.seq)
		if err != nil || released {
			return released, err
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
}

// LockOwner returns the owner of the lock name, or "" if nobody holds it.
func (s *cacheStore) LockOwner(ctx context.Context, name string) (string, error) {
	e, err := s.read(ctx, s.lock(name))
	if err != nil || !e.live {
		return "", err
	}

	return string(e.value), nil
}
