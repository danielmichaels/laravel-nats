package laravelnats

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go.laravel.com/cache"
)

// Headers of the cache's messages. expiresHeader holds when a value or lock
// expires in Unix milliseconds, because the server counts its TTL in whole
// seconds. operationHeader marks a removed key, as the nats CLI's KV
// commands do.
const (
	expiresHeader   = "Laravel-Expires"
	operationHeader = "KV-Operation"
)

// cacheStore is a [cache.Store] that keeps values and locks in a JetStream
// key-value bucket. Values are under the keys v.<key> and locks under
// l.<name>, so Flush keeps the locks.
type cacheStore struct {
	conn     *conn
	bucket   string
	replicas int

	mu     sync.Mutex
	js     jetstream.JetStream
	stream jetstream.Stream
}

var _ cache.Store = (*cacheStore)(nil)

func newCacheStore(c *conn, bucket string, replicas int) *cacheStore {
	return &cacheStore{conn: c, bucket: bucket, replicas: max(replicas, 1)}
}

// ready connects and sets up the bucket the first time it is called.
func (s *cacheStore) ready(ctx context.Context) (jetstream.JetStream, jetstream.Stream, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stream != nil {
		return s.js, s.stream, nil
	}

	nc, err := s.conn.get()
	if err != nil {
		return nil, nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, nil, err
	}
	name := "KV_" + s.bucket
	subjects := []string{"$KV." + s.bucket + ".>"}
	// An existing bucket keeps the limits an operator gave it. The store
	// turns on per-message TTLs, raises the replicas, keeps one revision of
	// each key, so a removed key's old value doesn't return when its purge
	// marker expires, and turns off direct reads, so reads go to the
	// stream's leader and a process reads a lock or value that another
	// process just wrote.
	stream, err := js.Stream(ctx, name)
	switch {
	case errors.Is(err, jetstream.ErrStreamNotFound):
		stream, err = js.CreateStream(ctx, jetstream.StreamConfig{
			Name:              name,
			Subjects:          subjects,
			Storage:           jetstream.FileStorage,
			Replicas:          s.replicas,
			MaxMsgsPerSubject: 1,
			AllowRollup:       true,
			DenyDelete:        true,
			AllowMsgTTL:       true,
		})
	case err == nil:
		cfg := stream.CachedInfo().Config
		if !cfg.AllowMsgTTL || cfg.AllowDirect || cfg.MaxMsgsPerSubject != 1 || cfg.Replicas < s.replicas || !slices.Equal(cfg.Subjects, subjects) {
			cfg.AllowMsgTTL, cfg.AllowDirect, cfg.MaxMsgsPerSubject = true, false, 1
			cfg.Replicas, cfg.Subjects = max(cfg.Replicas, s.replicas), subjects
			stream, err = js.UpdateStream(ctx, cfg)
		}
		if cfg.MaxAge > 0 {
			slog.WarnContext(ctx, "the cache bucket has a max age, which removes values and locks before they expire",
				"bucket", s.bucket, "max_age", cfg.MaxAge)
		}
	}
	if err != nil {
		return nil, nil, fmt.Errorf("laravelnats: set up the cache bucket %s: %w", s.bucket, err)
	}
	s.js, s.stream = js, stream

	return js, stream, nil
}

// gone returns err, and sets the bucket up again on the next call when err
// says the bucket no longer exists, such as after someone deleted it.
func (s *cacheStore) gone(err error) error {
	if errors.Is(err, jetstream.ErrStreamNotFound) || errors.Is(err, jetstream.ErrNoStreamResponse) {
		s.mu.Lock()
		s.js, s.stream = nil, nil
		s.mu.Unlock()
	}

	return err
}

// entry is the last message of a key. A key without a message has
// sequence 0.
type entry struct {
	value   []byte
	expires time.Time
	seq     uint64
	live    bool
}

func (s *cacheStore) read(ctx context.Context, subject string) (entry, error) {
	_, stream, err := s.ready(ctx)
	if err != nil {
		return entry{}, err
	}
	msg, err := stream.GetLastMsgForSubject(ctx, subject)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return entry{}, nil
	}
	if err != nil {
		return entry{}, s.gone(err)
	}
	e := entry{value: msg.Data, seq: msg.Sequence, live: msg.Header.Get(operationHeader) == ""}
	if expires := msg.Header.Get(expiresHeader); expires != "" {
		ms, err := strconv.ParseInt(expires, 10, 64)
		e.expires = time.UnixMilli(ms)
		e.live = e.live && err == nil && time.Now().Before(e.expires)
	}

	return e, nil
}

// publish writes msg, which only succeeds if seq is still the last
// sequence of msg's key when seq isn't nil.
func (s *cacheStore) publish(ctx context.Context, msg *nats.Msg, seq *uint64) error {
	js, _, err := s.ready(ctx)
	if err != nil {
		return err
	}
	var opts []jetstream.PublishOpt
	if seq != nil {
		opts = append(opts, jetstream.WithExpectLastSequencePerSubject(*seq))
	}
	_, err = js.PublishMsg(ctx, msg, opts...)

	return s.gone(err)
}

// swap reads subject and writes the message that next returns for what it
// read, or nothing when next returns nil, and reports whether it wrote.
// When another process writes the key between the read and the write, swap
// reads it again.
func (s *cacheStore) swap(ctx context.Context, subject string, next func(current entry) (*nats.Msg, error)) (bool, error) {
	for {
		current, err := s.read(ctx, subject)
		if err != nil {
			return false, err
		}
		msg, err := next(current)
		if err != nil || msg == nil {
			return false, err
		}
		err = s.publish(ctx, msg, &current.seq)
		if !conflicts(err) {
			return err == nil, err
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
}

// conflicts reports whether err is a write that another write came before.
// A replicated stream reports it with another code.
func conflicts(err error) bool {
	apiErr, ok := errors.AsType[*jetstream.APIError](err)

	return ok && (apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence ||
		apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequenceConstant)
}

// message returns value for subject that expires at expires, or never when
// expires is zero. The server removes it once it expires, rounded up to
// the whole seconds the server counts in.
func message(subject string, value []byte, expires time.Time) *nats.Msg {
	msg := nats.NewMsg(subject)
	msg.Data = value
	if !expires.IsZero() {
		msg.Header.Set(expiresHeader, strconv.FormatInt(expires.UnixMilli(), 10))
		seconds := (time.Until(expires) + time.Second - 1) / time.Second
		msg.Header.Set(jetstream.MsgTTLHeader, strconv.FormatInt(int64(max(seconds, 1)), 10))
	}

	return msg
}

// removal returns a message that removes subject's key. The server removes
// the message itself a second later.
func removal(subject string) *nats.Msg {
	msg := nats.NewMsg(subject)
	msg.Header.Set(operationHeader, "PURGE")
	msg.Header.Set(jetstream.MsgTTLHeader, "1")

	return msg
}

func (s *cacheStore) value(key string) string {
	return "$KV." + s.bucket + ".v." + escape(key)
}

func (s *cacheStore) lock(name string) string {
	return "$KV." + s.bucket + ".l." + escape(name)
}

// longKey is the longest escaped key. A subject that doesn't fit the
// server's 4 KB control line makes the server close the connection that the
// queue and events share.
const longKey = 512

// escape returns key as one token of a KV key. Letters, digits, -, _, and
// / stay as they are, and every other byte becomes =XX. An empty key
// becomes =, which no other key escapes to. A key longer than longKey once
// escaped becomes =H and its SHA-256, which no other key escapes to either,
// because H isn't a hex digit.
func escape(key string) string {
	if key == "" {
		return "="
	}
	var b strings.Builder
	for i := range len(key) {
		c := key[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9', c == '-', c == '_', c == '/':
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "=%02X", c)
		}
	}
	if b.Len() > longKey {
		sum := sha256.Sum256([]byte(key))
		return "=H" + hex.EncodeToString(sum[:])
	}

	return b.String()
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
	return s.publish(ctx, removal(s.value(key)), nil)
}

// Flush removes every value and keeps the locks.
func (s *cacheStore) Flush(ctx context.Context) error {
	_, stream, err := s.ready(ctx)
	if err != nil {
		return err
	}

	return s.gone(stream.Purge(ctx, jetstream.WithPurgeSubject("$KV."+s.bucket+".v.>")))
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

	return s.swap(ctx, subject, func(current entry) (*nats.Msg, error) {
		if !current.live || owner != "" && string(current.value) != owner {
			return nil, nil
		}

		return removal(subject), nil
	})
}

// LockOwner returns the owner of the lock name, or "" if nobody holds it.
func (s *cacheStore) LockOwner(ctx context.Context, name string) (string, error) {
	e, err := s.read(ctx, s.lock(name))
	if err != nil || !e.live {
		return "", err
	}

	return string(e.value), nil
}
