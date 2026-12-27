package laravelnats

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go.laravel.com/queue"
)

// Headers of the stores' messages. expiresHeader holds when a key expires
// in Unix milliseconds, because the server counts its TTL in whole
// seconds. operationHeader marks a removed key, as the nats CLI's KV
// commands do. fetchHeader holds the inbox of the fetch that claimed a job.
const (
	expiresHeader   = "Laravel-Expires"
	operationHeader = "KV-Operation"
	fetchHeader     = "Laravel-Fetch"
)

// bucket is the JetStream key-value bucket of a store. It connects and
// sets up the bucket the first time the store uses it.
type bucket struct {
	conn *conn
	// name is the bucket, whose keys are subjects under $KV.<name>.
	name string
	kind string
	// cfg is the stream that keeps the keys.
	cfg jetstream.StreamConfig

	mu     sync.Mutex
	setup  chan struct{}
	js     jetstream.JetStream
	stream jetstream.Stream
}

// storeStream returns the default configuration of the stream behind the
// bucket name, or one without a name when name is empty. History 1 prevents
// an expired value from exposing an older revision. Direct reads are off so
// the leader answers even just after a write. At a size limit, the stream
// refuses new keys rather than delete live locks or other keys, and still
// replaces a key with a value of the same size.
func storeStream(name string) jetstream.StreamConfig {
	if name != "" {
		name = "KV_" + name
	}

	return jetstream.StreamConfig{
		Name:              name,
		Storage:           jetstream.FileStorage,
		MaxMsgsPerSubject: 1,
		AllowRollup:       true,
		DenyDelete:        true,
		AllowMsgTTL:       true,
		Discard:           jetstream.DiscardNew,
	}
}

// leaseStream returns the default configuration of the stream behind the
// lease bucket. It allows direct reads, as jetstream.CreateKeyValue does,
// because a lease update checks the revision that it read.
func leaseStream() jetstream.StreamConfig {
	cfg := storeStream("")
	cfg.MaxAge, cfg.AllowMsgTTL, cfg.AllowDirect = 5*queue.Lease, false, true

	return cfg
}

// newBucket returns the bucket of the kind of store, such as cache, kept in
// the stream of cfg.
func newBucket(c *conn, kind string, cfg jetstream.StreamConfig) *bucket {
	name := strings.TrimPrefix(cfg.Name, "KV_")
	cfg.Subjects = []string{"$KV." + name + ".>"}

	return &bucket{conn: c, name: name, kind: kind, cfg: cfg}
}

// ready connects and sets up the bucket the first time it is called.
func (b *bucket) ready(ctx context.Context) (jetstream.JetStream, jetstream.Stream, error) {
	return b.setUp(ctx, provision)
}

// setUp is ready with provision, or a function like it.
func (b *bucket) setUp(ctx context.Context, provision func(context.Context, jetstream.JetStream, jetstream.StreamConfig, bool) (jetstream.Stream, error)) (jetstream.JetStream, jetstream.Stream, error) {
	b.mu.Lock()
	for b.setup != nil {
		done := b.setup
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-done:
		}
		b.mu.Lock()
	}
	if b.stream != nil {
		defer b.mu.Unlock()
		return b.js, b.stream, nil
	}
	b.setup = make(chan struct{})
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		close(b.setup)
		b.setup = nil
		b.mu.Unlock()
	}()

	js, err := b.conn.jetStream()
	if err != nil {
		return nil, nil, err
	}
	stream, err := provision(ctx, js, b.cfg, true)
	if err != nil {
		return nil, nil, fmt.Errorf("laravelnats: set up the %s bucket %s in the stream %s: %w", b.kind, b.name, b.cfg.Name, err)
	}
	if age := stream.CachedInfo().Config.MaxAge; age > 0 && b.kind != "lease" {
		slog.WarnContext(ctx, "the bucket has a max age, which removes keys before they expire",
			"store", b.kind, "bucket", b.name, "max_age", age)
	}
	b.mu.Lock()
	b.js, b.stream = js, stream
	b.mu.Unlock()

	return js, stream, nil
}

// gone returns err, and sets the bucket up again on the next call when err
// says the bucket no longer exists, such as after someone deleted it.
func (b *bucket) gone(err error) error {
	if streamGone(err) {
		b.forget()
	}

	return err
}

func (b *bucket) forget() {
	b.mu.Lock()
	b.js, b.stream = nil, nil
	b.mu.Unlock()
}

// streamGone reports whether err says that a stream no longer exists, or
// that another stream took its subjects. A direct read of a deleted stream
// gets no responders.
func streamGone(err error) bool {
	apiErr, ok := errors.AsType[*jetstream.APIError](err)

	return errors.Is(err, nats.ErrNoResponders) || errors.Is(err, jetstream.ErrStreamNotFound) || errors.Is(err, jetstream.ErrNoStreamResponse) ||
		ok && apiErr.ErrorCode == jetstream.ErrorCode(server.JSStreamNotMatchErr)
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
	// fetch is the message's fetchHeader.
	fetch string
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
	// The server leaves a marker for an expired key when the application's
	// callback sets SubjectDeleteMarkerTTL.
	removed := msg.Header.Get(operationHeader) != "" || msg.Header.Get(jetstream.MarkerReasonHeader) != ""
	e := entry{value: msg.Data, seq: msg.Sequence, live: !removed, fetch: msg.Header.Get(fetchHeader)}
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
	_, err := b.write(ctx, msg, seq)

	return err
}

// write is publish, and returns the message's sequence.
func (b *bucket) write(ctx context.Context, msg *nats.Msg, seq *uint64) (uint64, error) {
	js, _, err := b.ready(ctx)
	if err != nil {
		return 0, err
	}
	opts := []jetstream.PublishOpt{jetstream.WithExpectStream(b.cfg.Name)}
	if seq != nil {
		opts = append(opts, jetstream.WithExpectLastSequencePerSubject(*seq))
	}
	msg.Subject = b.conn.kvSubject(msg.Subject)
	ack, err := js.PublishMsg(ctx, msg, opts...)
	if err != nil {
		return 0, b.gone(err)
	}

	return ack.Sequence, nil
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

// purgeRevision removes the message of a key with sequence seq, and reports
// whether it was still there. The sequence bound of a purge is exclusive.
func (b *bucket) purgeRevision(ctx context.Context, subject string, seq uint64) (bool, error) {
	if _, _, err := b.ready(ctx); err != nil {
		return false, err
	}
	purged, err := b.conn.purge(ctx, b.cfg.Name, jetstream.StreamPurgeRequest{Subject: subject, Sequence: seq + 1})

	return purged > 0, b.gone(err)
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
	return hashLong(key, escapeBytes(key, "/"), longKey)
}

func escapeDotted(key string) string {
	if strings.HasPrefix(key, ".") || strings.HasSuffix(key, ".") || strings.Contains(key, "..") {
		return escape(key)
	}
	return hashLong(key, escapeBytes(key, "/."), longKey)
}

func hashLong(key, encoded string, limit int) string {
	if len(encoded) > limit {
		sum := sha256.Sum256([]byte(key))
		return "=H" + hex.EncodeToString(sum[:])
	}

	return encoded
}

func escapeBytes(key, extra string) string {
	if key == "" {
		return "="
	}
	var b strings.Builder
	for i := range len(key) {
		c := key[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9', c == '-', c == '_', strings.IndexByte(extra, c) >= 0:
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "=%02X", c)
		}
	}

	return b.String()
}
