package laravelnats

import (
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

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Headers of the stores' messages. expiresHeader holds when a key expires
// in Unix milliseconds, because the server counts its TTL in whole
// seconds. operationHeader marks a removed key, as the nats CLI's KV
// commands do.
const (
	expiresHeader   = "Laravel-Expires"
	operationHeader = "KV-Operation"
)

// bucket is the JetStream key-value bucket of a store. It connects and
// sets up the bucket the first time the store uses it.
type bucket struct {
	conn     *conn
	name     string
	kind     string
	replicas int

	mu     sync.Mutex
	js     jetstream.JetStream
	stream jetstream.Stream
}

// newBucket returns the bucket name of the kind of store, such as cache.
func newBucket(c *conn, kind, name string, replicas int) *bucket {
	return &bucket{conn: c, name: name, kind: kind, replicas: max(replicas, 1)}
}

// ready connects and sets up the bucket the first time it is called.
func (b *bucket) ready(ctx context.Context) (jetstream.JetStream, jetstream.Stream, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stream != nil {
		return b.js, b.stream, nil
	}

	nc, err := b.conn.get()
	if err != nil {
		return nil, nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, nil, err
	}
	name := "KV_" + b.name
	subjects := []string{"$KV." + b.name + ".>"}
	// History 1 prevents an expired value from exposing an older revision.
	// Disable direct reads so the leader answers even just after a write.
	stream, err := js.Stream(ctx, name)
	switch {
	case errors.Is(err, jetstream.ErrStreamNotFound):
		stream, err = js.CreateStream(ctx, jetstream.StreamConfig{
			Name:              name,
			Subjects:          subjects,
			Storage:           jetstream.FileStorage,
			Replicas:          b.replicas,
			MaxMsgsPerSubject: 1,
			AllowRollup:       true,
			DenyDelete:        true,
			AllowMsgTTL:       true,
		})
	case err == nil:
		cfg := stream.CachedInfo().Config
		if !slices.Equal(cfg.Subjects, subjects) {
			return nil, nil, fmt.Errorf("laravelnats: stream %s uses subjects %q, expected %q: choose another %s bucket", name, cfg.Subjects, subjects, b.kind)
		}
		if cfg.Retention != jetstream.LimitsPolicy || cfg.SubjectTransform != nil {
			return nil, nil, fmt.Errorf("laravelnats: stream %s must use limits retention and no subject transform: choose another %s bucket", name, b.kind)
		}
		if !cfg.AllowRollup || !cfg.AllowMsgTTL || cfg.AllowDirect || cfg.MaxMsgsPerSubject != 1 || cfg.Replicas < b.replicas {
			cfg.AllowMsgTTL, cfg.AllowDirect, cfg.MaxMsgsPerSubject = true, false, 1
			cfg.AllowRollup = true
			cfg.Replicas = max(cfg.Replicas, b.replicas)
			stream, err = js.UpdateStream(ctx, cfg)
		}
		if cfg.MaxAge > 0 {
			slog.WarnContext(ctx, "the bucket has a max age, which removes keys before they expire",
				"store", b.kind, "bucket", b.name, "max_age", cfg.MaxAge)
		}
	}
	if err != nil {
		return nil, nil, fmt.Errorf("laravelnats: set up the %s bucket %s: %w", b.kind, b.name, err)
	}
	b.js, b.stream = js, stream

	return js, stream, nil
}

// gone returns err, and sets the bucket up again on the next call when err
// says the bucket no longer exists, such as after someone deleted it.
func (b *bucket) gone(err error) error {
	apiErr, ok := errors.AsType[*jetstream.APIError](err)
	if errors.Is(err, jetstream.ErrStreamNotFound) || errors.Is(err, jetstream.ErrNoStreamResponse) ||
		(ok && apiErr.ErrorCode == jetstream.ErrorCode(server.JSStreamNotMatchErr)) {
		b.mu.Lock()
		b.js, b.stream = nil, nil
		b.mu.Unlock()
	}

	return err
}

// key returns the subject of the key made of tokens.
func (b *bucket) key(tokens ...string) string {
	return "$KV." + b.name + "." + strings.Join(tokens, ".")
}

// entry is the last message of a key. A key without a message has
// sequence 0.
type entry struct {
	value   []byte
	expires time.Time
	seq     uint64
	live    bool
}

func (b *bucket) read(ctx context.Context, subject string) (entry, error) {
	_, stream, err := b.ready(ctx)
	if err != nil {
		return entry{}, err
	}
	msg, err := stream.GetLastMsgForSubject(ctx, subject)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return entry{}, nil
	}
	if err != nil {
		return entry{}, b.gone(err)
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
func (b *bucket) publish(ctx context.Context, msg *nats.Msg, seq *uint64) error {
	js, _, err := b.ready(ctx)
	if err != nil {
		return err
	}
	opts := []jetstream.PublishOpt{jetstream.WithExpectStream("KV_" + b.name)}
	if seq != nil {
		opts = append(opts, jetstream.WithExpectLastSequencePerSubject(*seq))
	}
	_, err = js.PublishMsg(ctx, msg, opts...)

	return b.gone(err)
}

// swap reads subject and writes the message that next returns for what it
// read, or nothing when next returns nil, and reports whether it wrote.
// When another process writes the key between the read and the write, swap
// reads it again.
func (b *bucket) swap(ctx context.Context, subject string, next func(current entry) (*nats.Msg, error)) (bool, error) {
	for {
		current, err := b.read(ctx, subject)
		if err != nil {
			return false, err
		}
		msg, err := next(current)
		if err != nil || msg == nil {
			return false, err
		}
		err = b.publish(ctx, msg, &current.seq)
		if !conflicts(err) {
			return err == nil, err
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
}

// purge removes every message of the keys that subject matches, and leaves
// no purge marker.
func (b *bucket) purge(ctx context.Context, subject string) error {
	_, stream, err := b.ready(ctx)
	if err != nil {
		return err
	}

	return b.gone(stream.Purge(ctx, jetstream.WithPurgeSubject(subject)))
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
	msg.Header.Set(jetstream.MsgRollup, jetstream.MsgRollupSubject)
	msg.Header.Set(jetstream.MsgTTLHeader, "1")

	return msg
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
	token := escapeToken(key)
	if len(token) > longKey {
		sum := sha256.Sum256([]byte(key))
		return "=H" + hex.EncodeToString(sum[:])
	}

	return token
}

func escapeToken(key string) string {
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

	return b.String()
}
