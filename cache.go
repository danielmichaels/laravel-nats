package laravelnats

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go.laravel.com/cache"
)

// cacheStore keeps values and locks in separate JetStream buckets.
type cacheStore struct {
	values *bucket
	locks  *bucket
	prefix string
}

var _ cache.Store = (*cacheStore)(nil)

func newCacheStore(c *conn, prefix string, values, locks jetstream.StreamConfig) *cacheStore {
	return &cacheStore{values: newBucket(c, "cache", values), locks: newBucket(c, "lock", locks), prefix: prefix}
}

func (s *cacheStore) key(key string) string {
	name, ok := strings.CutPrefix(key, s.prefix)
	if !ok || strings.HasPrefix(s.prefix, ".") || strings.Contains(s.prefix, "..") {
		return escapeDotted(key)
	}
	for _, rule := range []struct {
		prefix, marker string
		dotted         bool
	}{
		{"laravel:flexible:lock:", "=laravel.flexible.lock", true},
		{"laravel:flexible:created:", "=laravel.flexible.created", true},
		{"laravel:", "=laravel", false},
		{"framework/schedule-", "=schedule", false},
		{"framework/command:", "=command", false},
	} {
		rest, ok := strings.CutPrefix(name, rule.prefix)
		if !ok {
			continue
		}
		var b strings.Builder
		if s.prefix != "" {
			b.WriteString(escapeBytes(s.prefix, "/."))
		}
		b.WriteString(rule.marker)
		if rule.dotted {
			b.WriteByte('.')
			b.WriteString(escapeDotted(rest))
		} else {
			for part := range strings.SplitSeq(rest, ":") {
				b.WriteByte('.')
				b.WriteString(escapeBytes(part, "/"))
			}
		}
		return hashLong(key, b.String(), longKey)
	}
	return escapeDotted(key)
}

func (s *cacheStore) value(key string) string {
	return s.values.key(s.key(key))
}

func (s *cacheStore) lock(name string) string {
	return s.locks.key(s.key(name))
}

// Get returns the value of key, or nil if it is missing or expired.
func (s *cacheStore) Get(ctx context.Context, key string) ([]byte, error) {
	e, err := s.values.read(ctx, s.value(key))
	if err != nil || !e.live {
		return nil, err
	}

	return e.value, nil
}

// Put stores value under key for ttl.
func (s *cacheStore) Put(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return s.values.publish(ctx, message(s.value(key), value, time.Now().Add(ttl)), nil)
}

// CompareAndSwap stores value under key for ttl if its value is old, or if
// old is nil and key is missing or expired.
func (s *cacheStore) CompareAndSwap(ctx context.Context, key string, old, value []byte, ttl time.Duration) (bool, error) {
	subject := s.value(key)

	return s.values.swap(ctx, subject, func(current entry) (*nats.Msg, error) {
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
	found, err := s.values.swap(ctx, subject, func(current entry) (*nats.Msg, error) {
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
	return s.values.purge(ctx, s.value(key))
}

// Flush removes every value and keeps the locks.
func (s *cacheStore) Flush(ctx context.Context) error {
	return s.values.purge(ctx, s.values.key(">"))
}

// AcquireLock takes the lock name for owner for ttl unless another owner
// holds it, and extends it when owner holds it.
func (s *cacheStore) AcquireLock(ctx context.Context, name, owner string, ttl time.Duration) (bool, error) {
	subject := s.lock(name)
	taking := false
	taken, err := s.locks.swap(ctx, subject, func(current entry) (*nats.Msg, error) {
		if current.live && string(current.value) != owner {
			return nil, nil
		}
		taking = !current.live

		return message(subject, []byte(owner), time.Now().Add(ttl)), nil
	})
	if err != nil && taking {
		// The server may have stored the lock even though its reply was lost.
		// The caller sees an error, so it would never release that lock.
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), requestTimeout)
		defer cancel()
		_, _ = s.ReleaseLock(release, name, owner)
	}

	return taken, err
}

// releaseTries is how often ReleaseLock tries when requests fail. A lock
// that stays behind blocks its name until it expires.
const releaseTries = 3

// ReleaseLock removes the lock name if owner holds it, or whoever holds it
// when owner is empty.
func (s *cacheStore) ReleaseLock(ctx context.Context, name, owner string) (bool, error) {
	subject := s.lock(name)
	// purged is the revision of a purge that failed. The server may have
	// removed it all the same.
	var purged uint64
	for failures := 0; ; {
		current, err := s.locks.read(ctx, subject)
		if err != nil && owner == "" && purged == 0 {
			return false, err
		}
		if err == nil {
			held := string(current.value) == owner
			if owner == "" {
				// A later revision is a new lock, which this call must not remove.
				held = purged == 0 || current.seq == purged
			}
			if !current.live || !held {
				return purged != 0, nil
			}
			var released bool
			released, err = s.locks.purgeRevision(ctx, subject, current.seq)
			if err == nil && (released || owner == "") {
				return released || purged != 0, nil
			}
			if err != nil {
				purged = current.seq
			}
		}
		if err != nil {
			failures++
			if failures == releaseTries || !pause(ctx) {
				return false, err
			}
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
}

// LockOwner returns the owner of the lock name, or "" if nobody holds it.
func (s *cacheStore) LockOwner(ctx context.Context, name string) (string, error) {
	e, err := s.locks.read(ctx, s.lock(name))
	if err != nil || !e.live {
		return "", err
	}

	return string(e.value), nil
}
