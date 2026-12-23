package laravelnats

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nuid"

	"go.laravel.com/queue"
)

// bulkJobs is how many jobs PushBulk publishes before it waits for their
// acknowledgements.
const bulkJobs = 1000

// electionWait is how long Reserve retries a consumer that has no leader,
// as a replicated consumer has while it is created or loses a node.
const electionWait = 5 * time.Second

// duplicateWindow is how long the stream remembers a job's deduplication ID.
// It matches the five minutes of SQS that queue.DeduplicationID promises.
const duplicateWindow = 5 * time.Minute

// requestTimeout bounds a request to the server when ctx has no deadline.
const requestTimeout = 5 * time.Second

// Options configures a [Driver].
type Options struct {
	// Stream is the JetStream stream that keeps every queue's jobs. It
	// defaults to LARAVEL_QUEUES with reservations in LARAVEL_LEASES.
	// A custom stream uses LEASES_<stream> after ConfigureStream runs.
	Stream string
	// Subject prefixes the subjects of every queue. It defaults to
	// laravel.queues, so the default queue's jobs are on
	// laravel.queues.jobs.default.
	Subject string
	// Replicas is the number of replicas of the stream and the bucket. Zero
	// keeps the replicas of an existing stream or bucket, and gives a new
	// one 1. Any other value is applied exactly, so it can also lower them.
	Replicas int
	// BlockFor is how long Reserve waits for a job to be pushed when no job
	// is available. Zero returns at once, and the worker sleeps instead.
	BlockFor time.Duration
	// ConfigureStream changes the stream's configuration after the driver
	// fills it in from the settings above, such as to set MaxBytes. The
	// stream must cover Subject. The driver keeps work queue retention,
	// original subjects, acknowledgements, purges and scheduling enabled.
	ConfigureStream func(*jetstream.StreamConfig)
	// ConfigureLeases configures the lease bucket. The driver warns and
	// ignores changes to Bucket and TTL because each stream needs its own
	// reservation records for 5 times queue.Lease.
	ConfigureLeases func(*jetstream.KeyValueConfig)
}

// Driver is a NATS JetStream [queue.Driver], [queue.BulkPusher], and
// [queue.Sizer].
//
// One work-queue stream keeps the jobs of all queues. Each queue has a
// durable pull consumer whose AckWait is [queue.Lease]. Delayed jobs are
// message schedules that the server publishes to the queue when they come
// due. A key-value bucket records which delivery of each job holds its
// reservation, because the server accepts an acknowledgement from any
// delivery of a message.
type Driver struct {
	// stream and leases are the configurations of the stream and the lease
	// bucket, after Options.ConfigureStream and Options.ConfigureLeases.
	stream   jetstream.StreamConfig
	leases   jetstream.KeyValueConfig
	subject  string
	blockFor time.Duration
	lease    time.Duration
	conn     *conn
	// embedded reports whether the server runs in the application's
	// processes, for the log line that describes the connection.
	embedded bool
	// production reports whether the application runs in production, where
	// an embedded server gets a warning.
	production bool

	mu      sync.Mutex
	backend *backend
}

type backend struct {
	nc        *nats.Conn
	js        jetstream.JetStream
	stream    jetstream.Stream
	leases    jetstream.KeyValue
	lease     time.Duration
	consumers sync.Map
}

// New returns a [*Driver] that uses nc. The caller remains responsible for
// closing nc. The driver creates or updates its stream, bucket, and
// consumers on first use, and needs nats-server 2.14 or later.
func New(nc *nats.Conn, options Options) *Driver {
	return newDriver(&conn{connect: func() (*nats.Conn, error) { return nc, nil }}, options)
}

// Connect returns a [*Driver] that connects to the NATS servers at url on
// first use, and retries the connection on each later use until it
// succeeds. Once connected, it reconnects without limit, even after the
// server rejects its credentials, unless natsOptions set nats.MaxReconnects.
func Connect(url string, options Options, natsOptions ...nats.Option) *Driver {
	return newDriver(dial(url, natsOptions...), options)
}

// dial returns a conn that connects to the NATS servers at url and
// reconnects without limit, unless natsOptions set nats.MaxReconnects. By
// default the client closes the connection for good when a server rejects its
// credentials twice, as it can while credentials rotate.
func dial(url string, natsOptions ...nats.Option) *conn {
	natsOptions = append([]nats.Option{nats.MaxReconnects(-1), nats.IgnoreAuthErrorAbort()}, natsOptions...)

	return &conn{connect: func() (*nats.Conn, error) { return nats.Connect(url, natsOptions...) }, options: natsOptions, owns: true}
}

// Close closes the connection that [Connect] made, and stops the shared
// embedded server if this process runs it. The application closes each
// queue driver when it closes, so the driver closes the connection that the
// package's other features share.
func (d *Driver) Close() error {
	return d.conn.Close()
}

func newDriver(c *conn, options Options) *Driver {
	if options.Stream == "" {
		options.Stream = "LARAVEL_QUEUES"
	}
	if options.Subject == "" {
		options.Subject = "laravel.queues"
	}
	stream := jetstream.StreamConfig{
		Name:              options.Stream,
		Subjects:          []string{options.Subject + ".>"},
		Retention:         jetstream.WorkQueuePolicy,
		Storage:           jetstream.FileStorage,
		Replicas:          options.Replicas,
		Duplicates:        duplicateWindow,
		AllowRollup:       true,
		AllowMsgSchedules: true,
	}
	if options.ConfigureStream != nil {
		options.ConfigureStream(&stream)
		requireWritable(&stream)
		requireSetting(stream.Name, "Retention", &stream.Retention, jetstream.WorkQueuePolicy)
		requireSetting(stream.Name, "AllowMsgSchedules", &stream.AllowMsgSchedules, true)
		requireSetting(stream.Name, "AllowRollup", &stream.AllowRollup, true)
	}
	leases := jetstream.KeyValueConfig{
		Bucket:   "LEASES_" + stream.Name,
		TTL:      5 * queue.Lease,
		Storage:  jetstream.FileStorage,
		Replicas: options.Replicas,
	}
	if stream.Name == "LARAVEL_QUEUES" {
		leases.Bucket = "LARAVEL_LEASES"
	}
	if options.ConfigureLeases != nil {
		bucket, ttl := leases.Bucket, leases.TTL
		options.ConfigureLeases(&leases)
		if leases.Bucket != bucket {
			slog.Warn("laravelnats: ignoring custom lease bucket because each queue stream needs its own reservations",
				"requested", leases.Bucket, "actual", bucket)
			leases.Bucket = bucket
		}
		if leases.TTL != ttl {
			slog.Warn("laravelnats: ignoring custom lease TTL because reservation records must survive redelivery",
				"requested", leases.TTL, "actual", ttl)
			leases.TTL = ttl
		}
	}

	return &Driver{stream: stream, leases: leases, subject: options.Subject, blockFor: options.BlockFor, lease: queue.Lease, conn: c}
}

// ready connects and sets up the stream and the bucket the first time it
// is called.
func (d *Driver) ready(ctx context.Context) (*backend, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.backend != nil {
		return d.backend, nil
	}

	nc, err := d.conn.get()
	if err != nil {
		return nil, err
	}
	js, err := d.conn.jetStream(nc)
	if err != nil {
		return nil, err
	}
	stream, err := provision(ctx, js, d.stream, true)
	if err != nil {
		return nil, fmt.Errorf("laravelnats: set up the stream %s: %w", d.stream.Name, err)
	}
	if !stream.CachedInfo().Config.AllowMsgSchedules {
		return nil, fmt.Errorf("laravelnats: the server didn't enable message schedules on the stream %s, which delayed jobs need: use nats-server 2.14 or later", d.stream.Name)
	}
	cfg := d.leases
	var leases jetstream.KeyValue
	err = adopt(ctx, js, jetstream.StreamConfig{
		Name:      "KV_" + cfg.Bucket,
		Subjects:  []string{"$KV." + cfg.Bucket + ".>"},
		Retention: jetstream.LimitsPolicy,
		Replicas:  cfg.Replicas,
	}, true, func(stream jetstream.StreamConfig, exists bool) (err error) {
		cfg.Replicas = stream.Replicas
		if exists {
			leases, err = js.UpdateKeyValue(ctx, cfg)
		} else {
			leases, err = js.CreateKeyValue(ctx, cfg)
		}
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("laravelnats: set up the bucket %s: %w", cfg.Bucket, err)
	}
	d.backend = &backend{nc: nc, js: js, stream: stream, leases: leases, lease: d.lease}
	server := "embedded"
	if !d.embedded {
		server = nc.ConnectedUrlRedacted()
	}
	slog.InfoContext(ctx, "the nats queue connection is ready",
		"server", server, "stream", d.stream.Name, "replicas", stream.CachedInfo().Config.Replicas)
	if d.embedded && d.production {
		slog.WarnContext(ctx, "embedded NATS in production: jobs stay on this host")
	}

	return d.backend, nil
}

// check makes the next call set up the stream and the bucket again when err
// says that one no longer exists, such as after someone deleted it. A read
// from a deleted bucket gets no responders.
func (d *Driver) check(b *backend, err error) {
	if !streamGone(err) && !errors.Is(err, nats.ErrNoResponders) {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.backend == b {
		d.backend = nil
	}
}

func requireSetting[T comparable](stream, field string, value *T, required T) {
	if *value != required {
		slog.Warn("laravelnats: ignoring incompatible stream setting",
			"stream", stream, "field", field, "requested", *value, "actual", required)
		*value = required
	}
}

func requireAcknowledgements(cfg *jetstream.StreamConfig) {
	requireSetting(cfg.Name, "NoAck", &cfg.NoAck, false)
	requireSetting(cfg.Name, "Sealed", &cfg.Sealed, false)
}

func requireWritable(cfg *jetstream.StreamConfig) {
	requireAcknowledgements(cfg)
	requireSetting(cfg.Name, "SubjectTransform", &cfg.SubjectTransform, nil)
	requireSetting(cfg.Name, "DenyPurge", &cfg.DenyPurge, false)
	requireSetting(cfg.Name, "DiscardNewPerSubject", &cfg.DiscardNewPerSubject, false)
}

// provision creates the stream of cfg, or updates the existing stream of
// that name to cfg when [owned] accepts it. It never deletes a stream.
func provision(ctx context.Context, js jetstream.JetStream, cfg jetstream.StreamConfig, subjects bool) (jetstream.Stream, error) {
	var stream jetstream.Stream
	err := adopt(ctx, js, cfg, subjects, func(cfg jetstream.StreamConfig, exists bool) (err error) {
		if exists {
			stream, err = js.UpdateStream(ctx, cfg)
		} else {
			stream, err = js.CreateStream(ctx, cfg)
		}
		return err
	})

	return stream, err
}

// adopt checks the stream of want with [owned], then creates or updates
// it with apply. When another process creates or deletes the stream
// between the check and apply, adopt checks it again and applies once
// more, so it never updates a stream it didn't check.
func adopt(ctx context.Context, js jetstream.JetStream, want jetstream.StreamConfig, subjects bool, apply func(cfg jetstream.StreamConfig, exists bool) error) error {
	var err error
	for range 2 {
		var cfg jetstream.StreamConfig
		var exists bool
		if cfg, exists, err = owned(ctx, js, want, subjects); err != nil {
			return err
		}
		err = apply(cfg, exists)
		if !errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) && !errors.Is(err, jetstream.ErrStreamNotFound) &&
			!errors.Is(err, jetstream.ErrBucketNotFound) {
			return err
		}
	}

	return err
}

// owned returns an error when a stream named want.Name exists with other
// retention or subject transform than want, or other subjects when
// subjects is set, as it does when it belongs to something else.
// Otherwise it reports whether the stream exists, and returns want with
// the replicas and subjects to give it. Zero replicas keep the existing
// stream's, or give a new stream 1. Subjects that only the existing stream
// has stay, because an older or newer version of the application, or
// another application, may publish to them.
func owned(ctx context.Context, js jetstream.JetStream, want jetstream.StreamConfig, subjects bool) (jetstream.StreamConfig, bool, error) {
	s, err := js.Stream(ctx, want.Name)
	switch {
	case errors.Is(err, jetstream.ErrStreamNotFound):
		if want.Replicas == 0 {
			want.Replicas = 1
		}
		return want, false, nil
	case err != nil:
		return want, false, fmt.Errorf("look up the stream %s: %w", want.Name, err)
	}
	cfg := s.CachedInfo().Config
	if subjects && !sameSubjects(cfg.Subjects, want.Subjects) || cfg.Retention != want.Retention ||
		!reflect.DeepEqual(cfg.SubjectTransform, want.SubjectTransform) {
		return want, true, fmt.Errorf("the stream %s exists with subjects %q and %s retention, or another subject transform, and the configuration expects subjects %q and %s retention: choose another name or change the stream yourself",
			want.Name, cfg.Subjects, cfg.Retention, want.Subjects, want.Retention)
	}
	want.Subjects = mergeSubjects(cfg.Subjects, want.Subjects)
	if want.Replicas == 0 {
		want.Replicas = cfg.Replicas
	}

	return want, true, nil
}

// mergeSubjects returns the subjects of a and b without those that another
// one covers, because a stream refuses subjects that overlap.
func mergeSubjects(a, b []string) []string {
	var merged []string
	for _, subject := range slices.Concat(a, b) {
		if slices.ContainsFunc(merged, func(m string) bool { return server.SubjectMatchesFilter(subject, m) }) {
			continue
		}
		merged = slices.DeleteFunc(merged, func(m string) bool { return server.SubjectMatchesFilter(m, subject) })
		merged = append(merged, subject)
	}

	return merged
}

// sameSubjects reports whether a and b hold the same subjects in any order.
func sameSubjects(a, b []string) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)

	return slices.Equal(a, b)
}

// consumer returns the durable consumer named durable that reads filter.
// The consumer that reserves a queue's jobs is named after the queue's
// token, and the one Sizes counts delayed jobs with has the suffix
// =delayed, which no token has.
func (d *Driver) consumer(ctx context.Context, b *backend, durable, filter string) (jetstream.Consumer, error) {
	if c, ok := b.consumers.Load(durable); ok {
		return c.(jetstream.Consumer), nil
	}
	c, err := b.stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       durable,
		FilterSubject: filter,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       d.lease,
		MaxDeliver:    -1,
		MaxAckPending: -1,
	})
	if err != nil {
		return nil, fmt.Errorf("laravelnats: create the consumer %s: %w", durable, err)
	}
	b.consumers.Store(durable, c)

	return c, nil
}

// consumerInfo returns the state of a consumer that consumer creates. When
// it fails, the next call creates the consumer again if the server deleted
// it.
func (d *Driver) consumerInfo(ctx context.Context, b *backend, durable, filter string) (*jetstream.ConsumerInfo, error) {
	c, err := d.consumer(ctx, b, durable, filter)
	if err != nil {
		return nil, err
	}
	info, err := c.Info(ctx)
	if err != nil {
		b.consumers.Delete(durable)
		return nil, fmt.Errorf("laravelnats: read the consumer %s: %w", durable, err)
	}

	return info, nil
}

// Push stores payload on queue so it becomes available after delay. A
// delayed job is a message schedule that the server publishes to the queue
// when it comes due, so it is never delivered early.
func (d *Driver) Push(ctx context.Context, name string, payload []byte, delay time.Duration) (err error) {
	b, err := d.ready(ctx)
	if err != nil {
		return err
	}
	defer func() { d.check(b, err) }()
	if delay <= 0 {
		_, err = b.js.PublishMsg(ctx, d.jobMessage(name, d.jobs(name), payload), jetstream.WithExpectStream(d.stream.Name))
		return err
	}

	msg := d.jobMessage(name, d.delayed(name)+"."+nuid.Next(), payload)
	msg.Header.Set("Nats-Schedule", "@at "+time.Now().Add(delay).UTC().Format(time.RFC3339Nano))
	msg.Header.Set("Nats-Schedule-Target", d.jobs(name))
	_, err = b.js.PublishMsg(ctx, msg, jetstream.WithExpectStream(d.stream.Name))

	return err
}

// jobMessage returns the message that publishes payload, a job on queue, to
// subject. It gives the job's deduplication ID to the stream, scoped to the
// queue because one stream holds every queue. The server removes the ID
// from a delayed job when the job comes due.
func (d *Driver) jobMessage(queue, subject string, payload []byte) *nats.Msg {
	msg := nats.NewMsg(subject)
	msg.Data = payload
	var p struct {
		DeduplicationID string `json:"deduplication_id"`
	}
	if json.Unmarshal(payload, &p) == nil && p.DeduplicationID != "" {
		msg.Header.Set(jetstream.MsgIDHeader, d.jobs(queue)+" "+p.DeduplicationID)
	}

	return msg
}

// PushBulk publishes payloads to queue in order so they are immediately
// available to workers. If ctx has no deadline, PushBulk fails when the
// server stops acknowledging jobs for 5 seconds. The server may have stored
// some of the jobs when PushBulk returns an error.
func (d *Driver) PushBulk(ctx context.Context, name string, payloads [][]byte) (err error) {
	b, err := d.ready(ctx)
	if err != nil {
		return err
	}
	defer func() { d.check(b, err) }()
	for chunk := range slices.Chunk(payloads, bulkJobs) {
		acks := make([]jetstream.PubAckFuture, 0, len(chunk))
		for _, payload := range chunk {
			ack, err := b.js.PublishMsgAsync(d.jobMessage(name, d.jobs(name), payload), jetstream.WithExpectStream(d.stream.Name))
			if err != nil {
				return err
			}
			acks = append(acks, ack)
		}
		for _, ack := range acks {
			if err := stored(ctx, ack); err != nil {
				return err
			}
		}
	}

	return nil
}

// stored waits until the server acknowledges a job. Each job gets its own
// requestTimeout, so a slow bulk push that makes progress doesn't fail.
func stored(ctx context.Context, ack jetstream.PubAckFuture) error {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	select {
	case <-ack.Ok():
		return nil
	case err := <-ack.Err():
		return err
	case <-ctx.Done():
		return fmt.Errorf("laravelnats: wait for the server to store a job: %w", ctx.Err())
	}
}

// Reserve claims the next available job from the first queue in queues
// that has one. When no job is available and BlockFor is positive, it
// waits until a job is pushed to one of the queues, BlockFor elapses, or
// ctx is canceled. A job that comes due from a delay or a release doesn't
// end the wait early.
func (d *Driver) Reserve(ctx context.Context, queues []string) (_ queue.Reserved, err error) {
	if len(queues) == 0 {
		return nil, nil
	}
	b, err := d.ready(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { d.check(b, err) }()
	if d.blockFor <= 0 {
		return d.take(ctx, b, queues)
	}

	pushed := make(chan struct{}, 1)
	for _, name := range queues {
		sub, err := b.nc.Subscribe(d.jobs(name), func(*nats.Msg) {
			select {
			case pushed <- struct{}{}:
			default:
			}
		})
		if err != nil {
			return nil, err
		}
		defer func() { _ = sub.Unsubscribe() }()
	}
	timeout := time.NewTimer(d.blockFor)
	defer timeout.Stop()
	for {
		job, err := d.take(ctx, b, queues)
		if job != nil || err != nil {
			return job, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timeout.C:
			return nil, nil
		case <-pushed:
		}
	}
}

// take claims a job from the first queue that has one, without waiting.
func (d *Driver) take(ctx context.Context, b *backend, queues []string) (queue.Reserved, error) {
	for _, name := range queues {
		c, err := d.consumer(ctx, b, token(name), d.jobs(name))
		if err != nil {
			return nil, err
		}
		for {
			// A fetched message counts as a delivery, and the worker's
			// tries count deliveries, so don't fetch one this call can't
			// hand back.
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			start := time.Now()
			msg, err := next(ctx, c)
			if err != nil {
				b.consumers.Delete(token(name))
				return nil, fmt.Errorf("laravelnats: reserve from the queue %s: %w", name, err)
			}
			if msg == nil {
				break
			}
			job, err := d.claim(context.WithoutCancel(ctx), b, name, msg, start)
			if job != nil || err != nil {
				return job, err
			}
		}
	}

	return nil, nil
}

// next fetches the next message of c without waiting, or nil when there
// is none. It retries for up to electionWait while c has no leader.
func next(ctx context.Context, c jetstream.Consumer) (jetstream.Msg, error) {
	electing := time.Now().Add(electionWait)
	for {
		batch, err := c.FetchNoWait(1)
		if err != nil {
			return nil, err
		}
		if msg, ok := <-batch.Messages(); ok {
			return msg, nil
		}
		err = batch.Error()
		if !errors.Is(err, nats.ErrNoResponders) || !time.Now().Before(electing) {
			if errors.Is(err, jetstream.ErrNoMessages) {
				return nil, nil
			}
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// claim records that this delivery of msg holds the job's reservation. It
// returns nil when the delivery is stale: a later delivery holds the job,
// or an earlier one deleted it before its lease ran out.
func (d *Driver) claim(ctx context.Context, b *backend, name string, msg jetstream.Msg, fetched time.Time) (*job, error) {
	meta, err := msg.Metadata()
	if err != nil {
		return nil, err
	}
	// A stream that someone deleted and created again reuses the sequences,
	// while the records of the old jobs remain. The time that the stream
	// stored the job tells them apart.
	j := &job{
		b:        b,
		queue:    name,
		key:      fmt.Sprintf("%s.%d-%d", escapeDotted(name), meta.Sequence.Stream, meta.Timestamp.UnixNano()),
		reply:    msg.Reply(),
		attempts: meta.NumDelivered,
		payload:  msg.Data(),
		until:    fetched.Add(b.lease),
	}
	// A replica may answer Get with an older value, which makes Update
	// conflict and the loop read again. It can't show a newer one.
	for {
		entry, err := b.leases.Get(ctx, j.key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			j.rev, err = b.leases.Create(ctx, j.key, lease{state: held, attempts: j.attempts}.encode())
		} else if err == nil {
			current := decode(entry.Value())
			switch {
			case current.attempts >= j.attempts:
				return nil, nil
			case current.state == deleted:
				_, err := j.request(ctx, "+ACK")
				return nil, err
			}
			j.rev, err = b.leases.Update(ctx, j.key, lease{state: held, attempts: j.attempts}.encode(), entry.Revision())
		}
		switch {
		case conflict(err):
			continue
		case err != nil:
			return nil, fmt.Errorf("laravelnats: claim a job of the queue %s: %w", name, err)
		}

		return j, nil
	}
}

// Clear deletes every pending, delayed, and reserved job on queue and
// returns how many it deleted. Reservations of the deleted jobs end, so
// their Renew, Delete, and Release return false.
func (d *Driver) Clear(ctx context.Context, name string) (_ int64, err error) {
	b, err := d.ready(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { d.check(b, err) }()
	delayed, err := d.purge(ctx, b.nc, d.stream.Name, d.delayed(name)+".*")
	if err != nil {
		return 0, err
	}
	jobs, err := d.purge(ctx, b.nc, d.stream.Name, d.jobs(name))
	if err != nil {
		return 0, err
	}
	if _, err := d.purge(ctx, b.nc, "KV_"+d.leases.Bucket, "$KV."+d.leases.Bucket+"."+escapeDotted(name)+".*"); err != nil {
		return 0, err
	}

	return delayed + jobs, nil
}

// Sizes returns approximate job counts for the queue. Released jobs and
// jobs with expired leases count as Reserved while awaiting redelivery.
// OldestPending excludes them, and Pending can be zero even when a worker
// can reserve a job immediately.
func (d *Driver) Sizes(ctx context.Context, name string) (_ queue.Sizes, err error) {
	b, err := d.ready(ctx)
	if err != nil {
		return queue.Sizes{}, err
	}
	defer func() { d.check(b, err) }()
	info, err := d.consumerInfo(ctx, b, token(name), d.jobs(name))
	if err != nil {
		return queue.Sizes{}, err
	}
	// A consumer that never takes a message counts the delayed jobs, as
	// the server keeps a count of the messages each consumer hasn't had.
	delayed, err := d.consumerInfo(ctx, b, token(name)+delayedSuffix, d.delayed(name)+".*")
	if err != nil {
		return queue.Sizes{}, err
	}
	sizes := queue.Sizes{
		Pending:  int64(info.NumPending),
		Delayed:  int64(delayed.NumPending),
		Reserved: int64(info.NumAckPending),
	}
	if sizes.Pending == 0 {
		return sizes, nil
	}

	oldest, err := b.stream.GetMsg(ctx, info.Delivered.Stream+1, jetstream.WithGetMsgSubject(d.jobs(name)))
	switch {
	case errors.Is(err, jetstream.ErrMsgNotFound):
		return sizes, nil
	case err != nil:
		return queue.Sizes{}, err
	}
	var dispatched struct {
		DispatchedAt int64 `json:"dispatched_at"`
	}
	if json.Unmarshal(oldest.Data, &dispatched) == nil && dispatched.DispatchedAt > 0 {
		sizes.OldestPending = time.Unix(dispatched.DispatchedAt, 0)
	} else {
		sizes.OldestPending = oldest.Time
	}

	return sizes, nil
}

func (d *Driver) jobs(name string) string {
	return d.subject + ".jobs." + escapeDotted(name)
}

func (d *Driver) delayed(name string) string {
	return d.subject + ".delayed." + escapeDotted(name)
}

const delayedSuffix = "=delayed"

func token(name string) string {
	return hashLong(name, escapeBytes(name, ""), server.JSMaxNameLen-len(delayedSuffix))
}

// purge deletes the messages of stream on subject and returns how many it
// deleted.
func (d *Driver) purge(ctx context.Context, nc *nats.Conn, stream, subject string) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	req, err := json.Marshal(map[string]string{"filter": subject})
	if err != nil {
		return 0, err
	}
	msg, err := nc.RequestWithContext(ctx, d.conn.api("STREAM.PURGE."+stream), req)
	if err != nil {
		return 0, fmt.Errorf("laravelnats: purge %s: %w", subject, err)
	}
	var res struct {
		Purged int64               `json:"purged"`
		Error  *jetstream.APIError `json:"error"`
	}
	if err := json.Unmarshal(msg.Data, &res); err != nil {
		return 0, err
	}
	if res.Error != nil {
		return 0, fmt.Errorf("laravelnats: purge %s: %w", subject, res.Error)
	}

	return res.Purged, nil
}

type state byte

const (
	held     state = 'h'
	released state = 'r'
	deleted  state = 'd'
)

// lease is the record of which delivery of a job holds its reservation.
type lease struct {
	state    state
	attempts uint64
}

func (l lease) encode() []byte {
	return strconv.AppendUint([]byte{byte(l.state)}, l.attempts, 10)
}

func decode(b []byte) lease {
	if len(b) == 0 {
		return lease{}
	}
	attempts, _ := strconv.ParseUint(string(b[1:]), 10, 64)

	return lease{state: state(b[0]), attempts: attempts}
}

type job struct {
	b        *backend
	queue    string
	key      string
	reply    string
	attempts uint64
	payload  []byte
	// rev is the lease record's revision that this delivery last wrote
	// while holding the job.
	rev uint64
	// deleting is true when a Delete failed after it may have written the
	// lease record, such as when the server was lost before it answered the
	// update or the ack. The record then conflicts with this delivery's own
	// write, so a retried Delete reads it to tell the two apart.
	deleting bool
	// until is when the server's lease runs out at the earliest, measured
	// from before the request that started it.
	until time.Time
}

func (j *job) Queue() string   { return j.queue }
func (j *job) Payload() []byte { return j.payload }
func (j *job) Attempts() int   { return int(j.attempts) }

// Renew extends the lease if the server still has the job on this
// delivery's clock. Once a lease runs out, the server queues the job for
// redelivery, and renewing doesn't take it off that queue, so Renew reports
// false even before another worker takes the job.
func (j *job) Renew(ctx context.Context) (bool, error) {
	start := time.Now()
	if !start.Before(j.until) {
		return false, nil
	}
	ok, err := j.settle(ctx, held, "+WPI")
	if !ok || err != nil || !time.Now().Before(j.until) {
		return false, err
	}
	j.until = start.Add(j.b.lease)

	return true, nil
}

func (j *job) Delete(ctx context.Context) (bool, error) {
	return j.settle(ctx, deleted, "+ACK")
}

// Release returns false once the lease may have run out, because by then
// the server may have delivered the job again, and a NAK from this
// delivery would move the new delivery's lease.
func (j *job) Release(ctx context.Context, delay time.Duration) (bool, error) {
	if !time.Now().Before(j.until) {
		return false, nil
	}
	if delay <= 0 {
		return j.settle(ctx, released, "-NAK")
	}

	return j.settle(ctx, released, fmt.Sprintf(`-NAK {"delay":%d}`, delay.Nanoseconds()))
}

// settle moves the job's lease to next, if this delivery still holds it,
// and then sends ack to the server. It compares against the revision this
// delivery last wrote rather than reading the record, since a replica may
// answer a read with an older value. Any later write, such as another
// delivery's claim or Clear, makes the update conflict.
func (j *job) settle(ctx context.Context, next state, ack string) (bool, error) {
	rev, err := j.b.leases.Update(ctx, j.key, lease{state: next, attempts: j.attempts}.encode(), j.rev)
	switch {
	case conflict(err) && next == deleted && j.deleting:
		if ok, err := j.deletedHere(ctx); !ok || err != nil {
			return false, err
		}
	case conflict(err):
		return false, nil
	case err != nil:
		if next == deleted {
			j.deleting = true
		}
		return false, err
	}
	// Only a renewal keeps the job, so a Delete or Release ends this
	// handle's hold on it.
	if next == held {
		j.rev = rev
	}
	ok, err := j.request(ctx, ack)
	if next == deleted {
		j.deleting = err != nil
	}

	return ok, err
}

// deletedHere reports whether the lease record is the deleted record that
// this delivery wrote. No other delivery writes this delivery's attempts,
// and a later delivery that finds the record deleted acks the job without
// a write, so the ack can't take a job that another worker holds. A replica
// that answers with the revision this delivery last held, or an older one,
// is behind the update that conflicted.
func (j *job) deletedHere(ctx context.Context) (bool, error) {
	entry, err := j.b.leases.Get(ctx, j.key)
	switch {
	case errors.Is(err, jetstream.ErrKeyNotFound):
		return false, nil
	case err != nil:
		return false, err
	case entry.Revision() <= j.rev:
		return false, fmt.Errorf("laravelnats: a replica answered with an older lease of %s", j.key)
	}

	return decode(entry.Value()) == lease{state: deleted, attempts: j.attempts}, nil
}

// request sends ack on the delivery's reply subject and waits for the
// server to confirm it.
func (j *job) request(ctx context.Context, ack string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if _, err := j.b.nc.RequestWithContext(ctx, j.reply, []byte(ack)); err != nil {
		return false, fmt.Errorf("laravelnats: %s: %w", strings.Fields(ack)[0], err)
	}

	return true, nil
}

// conflict reports whether a compare-and-set on the leases bucket lost to
// another writer. Create reports it as ErrKeyExists and Update as
// ErrKeyRevisionMismatch, with a different server code on replicated
// buckets.
func conflict(err error) bool {
	return errors.Is(err, jetstream.ErrKeyExists) || errors.Is(err, jetstream.ErrKeyRevisionMismatch)
}
