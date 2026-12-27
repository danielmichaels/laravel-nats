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

	"go.laravel.com/cache"
	"go.laravel.com/queue"
)

// bulkJobs is how many jobs PushBulk publishes before it waits for their
// acknowledgements.
const bulkJobs = 1000

// electionWait is how long Reserve retries a consumer that has no leader, as
// a replicated one has while it is created or loses a node.
const electionWait = 5 * time.Second

// claimWait is how long Reserve tries to record the reservation of a job that
// it fetched. It is longer than electionWait, because the cluster first has to
// notice that a frozen leader is gone, and leaves most of the job's lease.
const claimWait = 15 * time.Second

// electionPause is how long Reserve waits between tries.
const electionPause = 50 * time.Millisecond

// duplicateWindow is how long the stream remembers a job's deduplication ID.
// It matches the five minutes of SQS that queue.DeduplicationID promises.
const duplicateWindow = 5 * time.Minute

// requestTimeout bounds a request to the server unless ctx ends sooner.
const requestTimeout = 5 * time.Second

// driver is a NATS JetStream [queue.Driver], [queue.BulkPusher], and
// [queue.Sizer].
//
// One work-queue stream keeps the jobs of all queues. Each queue has a
// durable pull consumer whose AckWait is [queue.Lease]. Delayed jobs are
// message schedules that the server publishes to the queue when they come
// due. A key-value bucket records which delivery of each job holds its
// reservation, because the server accepts an acknowledgement from any
// delivery of a message.
type driver struct {
	// stream is Config.QueueStream.
	stream   jetstream.StreamConfig
	leases   *bucket
	subject  string
	blockFor time.Duration
	lease    time.Duration
	conn     *conn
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
	leases    *bucket
	lease     time.Duration
	consumers sync.Map
}

// dial returns a conn that connects to the NATS servers at url and
// reconnects without limit, unless natsOptions set nats.MaxReconnects. By
// default the client closes the connection for good when a server rejects its
// credentials twice, as it can while credentials rotate.
func dial(url string, natsOptions ...nats.Option) *conn {
	natsOptions = append([]nats.Option{nats.MaxReconnects(-1), nats.IgnoreAuthErrorAbort()}, natsOptions...)

	return &conn{connect: func() (*nats.Conn, error) { return nats.Connect(url, natsOptions...) }, options: natsOptions}
}

// Close closes the connection that the package made, and stops the shared
// embedded server if this process runs it. The application closes each
// queue driver when it closes, so the driver closes the connection that the
// package's other features share.
func (d *driver) Close() error {
	return d.conn.Close()
}

func newDriver(c *conn, cfg Config) *driver {
	return &driver{stream: cfg.QueueStream, leases: newBucket(c, "lease", cfg.QueueLeases), subject: cfg.QueueSubject, blockFor: cfg.QueueBlockFor, lease: queue.Lease, conn: c}
}

// ready connects and sets up the stream and the bucket the first time it
// is called.
func (d *driver) ready(ctx context.Context) (*backend, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.backend != nil {
		return d.backend, nil
	}

	js, err := d.conn.jetStream()
	if err != nil {
		return nil, err
	}
	nc := js.Conn()
	stream, err := provision(ctx, js, d.stream, true)
	if err != nil {
		return nil, fmt.Errorf("laravelnats: set up the stream %s: %w", d.stream.Name, err)
	}
	if !stream.CachedInfo().Config.AllowMsgSchedules {
		return nil, fmt.Errorf("laravelnats: the server didn't enable message schedules on the stream %s, which delayed jobs need: use nats-server 2.14 or later", d.stream.Name)
	}
	if _, _, err := d.leases.ready(ctx); err != nil {
		return nil, err
	}
	d.backend = &backend{nc: nc, js: js, stream: stream, leases: d.leases, lease: d.lease}
	server := "embedded"
	if d.conn.shared == nil {
		server = nc.ConnectedUrlRedacted()
	}
	slog.InfoContext(ctx, "the nats queue connection is ready",
		"server", server, "stream", d.stream.Name, "replicas", stream.CachedInfo().Config.Replicas)
	if d.conn.shared != nil && d.production {
		slog.WarnContext(ctx, "embedded NATS in production: jobs stay on this host")
	}

	return d.backend, nil
}

// check makes the next call set up the stream and the bucket again when err
// says that one no longer exists, such as after someone deleted it.
func (d *driver) check(b *backend, err error) {
	if streamGone(err) {
		d.forget(b)
	}
}

// forget makes the next call set up the stream and the bucket again.
func (d *driver) forget(b *backend) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.backend == b {
		d.backend = nil
	}
}

// provision checks the stream of want with [owned], then creates or updates
// it. When another process creates or deletes the stream between the two,
// provision checks it again and applies once more, so it never updates a
// stream it didn't check. It never deletes a stream.
func provision(ctx context.Context, js jetstream.JetStream, want jetstream.StreamConfig, subjects bool) (stream jetstream.Stream, err error) {
	for range 2 {
		cfg, exists, checkErr := owned(ctx, js, want, subjects)
		if checkErr != nil {
			return nil, checkErr
		}
		if exists {
			stream, err = js.UpdateStream(ctx, cfg)
		} else {
			stream, err = js.CreateStream(ctx, cfg)
		}
		if !errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) && !errors.Is(err, jetstream.ErrStreamNotFound) {
			break
		}
	}

	return stream, err
}

// During an election, a stream lookup or update may never get a reply.
// Leave time for persist to try again. Creation gets the full deadline.
func reprovision(ctx context.Context, js jetstream.JetStream, want jetstream.StreamConfig, subjects bool) (jetstream.Stream, error) {
	return provision(ctx, impatient{js}, want, subjects)
}

type impatient struct{ jetstream.JetStream }

func (js impatient) Stream(ctx context.Context, name string) (jetstream.Stream, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	return js.JetStream.Stream(ctx, name)
}

func (js impatient) UpdateStream(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	return js.JetStream.UpdateStream(ctx, cfg)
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
func (d *driver) consumer(ctx context.Context, b *backend, durable, filter string) (jetstream.Consumer, error) {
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
func (d *driver) consumerInfo(ctx context.Context, b *backend, durable, filter string) (*jetstream.ConsumerInfo, error) {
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
//
// When the stream drops a job for its repeated deduplication ID, Push releases
// the job's unique lock, because no worker will. It returns no error, because
// Laravel would then skip the other work that waits for the same commit.
func (d *driver) Push(ctx context.Context, name string, payload []byte, delay time.Duration) (err error) {
	b, err := d.ready(ctx)
	if err != nil {
		return err
	}
	defer func() { d.check(b, err) }()
	subject := d.jobs(name)
	if delay > 0 {
		subject = d.delayed(name) + "." + nuid.Next()
	}
	msg, lock := d.jobMessage(name, subject, payload)
	if delay > 0 {
		msg.Header.Set("Nats-Schedule", "@at "+time.Now().Add(delay).UTC().Format(time.RFC3339Nano))
		msg.Header.Set("Nats-Schedule-Target", d.jobs(name))
	}
	ack, err := b.js.PublishMsg(ctx, msg, jetstream.WithExpectStream(d.stream.Name))
	if err != nil {
		return err
	}
	if ack.Duplicate && lock != nil {
		// Release panics when ctx doesn't carry the application.
		err := recovered("lock release", func() error { _, err := lock.Release(ctx); return err })
		if err != nil {
			slog.WarnContext(ctx, "couldn't release the unique lock of a job that the stream dropped", "queue", name, "error", err)
		}
	}

	return nil
}

// jobMessage returns the message that publishes payload, a job on queue, to
// subject. It gives the job's deduplication ID to the stream, scoped to the
// queue because one stream holds every queue. The server removes the ID
// from a delayed job when the job comes due. It also returns the
// job's unique lock, or nil when the job isn't unique. Laravel doesn't export
// the lock's name, so this repeats the format of its queue package.
func (d *driver) jobMessage(queue, subject string, payload []byte) (msg *nats.Msg, lock *cache.AtomicLock) {
	msg = nats.NewMsg(subject)
	msg.Data = payload
	var p struct {
		DeduplicationID string `json:"deduplication_id"`
		Job             string `json:"job"`
		Unique          *struct {
			ID    string `json:"id"`
			Owner string `json:"owner"`
		} `json:"unique"`
	}
	if json.Unmarshal(payload, &p) != nil || p.DeduplicationID == "" {
		return msg, nil
	}
	msg.Header.Set(jetstream.MsgIDHeader, d.jobs(queue)+" "+p.DeduplicationID)
	if p.Unique != nil {
		lock = cache.RestoreLock(fmt.Sprintf("laravel:unique:%d:%s:%s", len(p.Job), p.Job, p.Unique.ID), p.Unique.Owner)
	}

	return msg, lock
}

// PushBulk publishes payloads to queue in order so they are immediately
// available to workers. If ctx has no deadline, PushBulk fails when the
// server stops acknowledging jobs for 5 seconds. The server may have stored
// some of the jobs when PushBulk returns an error. Laravel sends unique jobs
// to Push instead.
func (d *driver) PushBulk(ctx context.Context, name string, payloads [][]byte) (err error) {
	b, err := d.ready(ctx)
	if err != nil {
		return err
	}
	defer func() { d.check(b, err) }()
	for chunk := range slices.Chunk(payloads, bulkJobs) {
		acks := make([]jetstream.PubAckFuture, 0, len(chunk))
		for _, payload := range chunk {
			msg, _ := d.jobMessage(name, d.jobs(name), payload)
			ack, err := b.js.PublishMsgAsync(msg, jetstream.WithExpectStream(d.stream.Name))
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
func (d *driver) Reserve(ctx context.Context, queues []string) (_ queue.Reserved, err error) {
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
func (d *driver) take(ctx context.Context, b *backend, queues []string) (queue.Reserved, error) {
	for _, name := range queues {
		if _, err := d.consumer(ctx, b, token(name), d.jobs(name)); err != nil {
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
			msg, err := d.next(ctx, b, name)
			if err != nil {
				b.consumers.Delete(token(name))
				return nil, fmt.Errorf("laravelnats: reserve from the queue %s: %w", name, err)
			}
			if msg == nil {
				break
			}
			deadline := start.Add(b.lease)
			if wait := time.Now().Add(claimWait); wait.Before(deadline) {
				deadline = wait
			}
			claimCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
			var reserved *job
			err = persist(claimCtx, func() (err error) {
				reserved, err = d.claim(claimCtx, b, name, msg, start)
				return err
			})
			cancel()
			if err != nil {
				// The next fetch costs another job an attempt, so check the
				// bucket before it.
				b.leases.forget()
				d.forget(b)
				return nil, err
			}
			if reserved != nil && !time.Now().Before(reserved.until) {
				return nil, fmt.Errorf("laravelnats: the lease expired while claiming a job of the queue %s: %w", name, context.DeadlineExceeded)
			}
			if reserved != nil {
				return reserved, nil
			}
		}
	}

	return nil, nil
}

// persist calls try again while the cluster has no leader or doesn't answer,
// until ctx, which has a deadline, is about to end. It stops early enough to
// return an error that says what is wrong, before the deadline replaces it.
func persist(ctx context.Context, try func() error) error {
	for {
		err := try()
		retry := unavailable(err) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errOldLease)
		if !retry || !pause(ctx) {
			return err
		}
	}
}

func pause(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= electionPause {
		return false
	}
	t := time.NewTimer(electionPause)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// next fetches the next job of the queue name without waiting for one to be
// pushed, or nil when there is none. It retries for up to electionWait while
// the queue's consumer has no leader.
func (d *driver) next(ctx context.Context, b *backend, name string) (*nats.Msg, error) {
	electing := time.Now().Add(electionWait)
	for {
		msg, err := d.fetch(b, name)
		if !errors.Is(err, nats.ErrNoResponders) || !time.Now().Before(electing) {
			return msg, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(electionPause):
		}
	}
}

// fetch asks the server for one job. The server answers at once, also when
// there is none, so only a slow or lost answer takes long. Consumer.FetchNoWait
// gives up on the answer after a second and reports no job, but the server
// counts an attempt when it sends one. The answer has its own subscription,
// because the server doesn't send a job once that is gone.
func (d *driver) fetch(b *backend, name string) (*nats.Msg, error) {
	sub, err := b.nc.SubscribeSync(b.nc.NewInbox())
	if err != nil {
		return nil, err
	}
	defer func() { _ = sub.Unsubscribe() }()
	subject := d.conn.api("CONSUMER.MSG.NEXT." + d.stream.Name + "." + token(name))
	if err := b.nc.PublishRequest(subject, sub.Subject, []byte(`{"batch":1,"no_wait":true}`)); err != nil {
		return nil, err
	}
	msg, err := sub.NextMsg(requestTimeout)
	if err != nil {
		return nil, err
	}
	status := msg.Header.Get("Status")
	switch {
	case len(msg.Data) > 0 || status == "":
		return msg, nil
	case status == "404" || status == "408":
		// There is no job, or other workers' requests take the ones there are.
		return nil, nil
	default:
		return nil, fmt.Errorf("the server answered %s %s", status, msg.Header.Get("Description"))
	}
}

// unavailable reports whether err says that a stream has no leader, or that
// the server can't answer yet. A full stream has the same status code, but
// waiting doesn't empty it.
func unavailable(err error) bool {
	apiErr, ok := errors.AsType[*jetstream.APIError](err)

	return errors.Is(err, nats.ErrNoResponders) || errors.Is(err, jetstream.ErrNoStreamResponse) ||
		ok && apiErr.Code == 503 && apiErr.ErrorCode != jetstream.ErrorCode(server.JSStreamStoreFailedF)
}

// claim records that this delivery of msg holds the job's reservation. It
// returns nil when the delivery is stale: a later delivery holds the job,
// or an earlier one deleted it before its lease ran out.
func (d *driver) claim(ctx context.Context, b *backend, name string, msg *nats.Msg, fetched time.Time) (*job, error) {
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
		key:      b.leases.key(escapeDotted(name), fmt.Sprintf("%d-%d", meta.Sequence.Stream, meta.Timestamp.UnixNano())),
		fetch:    msg.Sub.Subject,
		reply:    msg.Reply,
		attempts: meta.NumDelivered,
		payload:  msg.Data,
		until:    fetched.Add(b.lease),
	}
	if _, _, err := b.leases.setUp(ctx, reprovision); err != nil {
		return nil, fmt.Errorf("laravelnats: claim a job of the queue %s: %w", name, err)
	}
	// A first delivery has no record yet, so it writes without a read. A
	// replica may answer a read with an older value, which makes the write
	// conflict and the loop read again. It can't show a newer one.
	//
	// A write without an answer may still be stored. The record names the
	// fetch that wrote it, because a consumer that someone deleted and created
	// again repeats the attempts of other workers' deliveries.
	var current entry
	var conflicted bool
	var tried uint64
	for read := j.attempts > 1; ; read = true {
		if read {
			readCtx, cancel := context.WithTimeout(ctx, requestTimeout)
			current, err = b.leases.read(readCtx, j.key)
			cancel()
			if err != nil {
				return nil, fmt.Errorf("laravelnats: claim a job of the queue %s: %w", name, err)
			}
			if conflicted && (current.seq == tried || current.live && current.seq < tried) {
				if !pause(ctx) {
					return nil, fmt.Errorf("laravelnats: claim a job of the queue %s: %w", name, errOldLease)
				}
				continue
			}
		}
		if current.live {
			l := decode(current.value)
			switch {
			case current.fetch == j.fetch:
				j.rev = current.seq
				return j, nil
			case l.attempts >= j.attempts:
				return nil, nil
			case l.state == deleted:
				_, err := j.request(ctx, "+ACK")
				return nil, err
			}
		}
		j.rev, err = j.write(ctx, held, current.seq)
		switch {
		case conflicts(err):
			conflicted, tried = true, current.seq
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
func (d *driver) Clear(ctx context.Context, name string) (_ int64, err error) {
	b, err := d.ready(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { d.check(b, err) }()
	delayed, err := d.conn.purge(ctx, d.stream.Name, jetstream.StreamPurgeRequest{Subject: d.delayed(name) + ".*"})
	if err != nil {
		return 0, err
	}
	jobs, err := d.conn.purge(ctx, d.stream.Name, jetstream.StreamPurgeRequest{Subject: d.jobs(name)})
	if err != nil {
		return 0, err
	}
	if err := d.leases.purge(ctx, d.leases.key(escapeDotted(name), "*")); err != nil {
		return 0, err
	}

	return delayed + jobs, nil
}

// Sizes returns approximate job counts for the queue. Released jobs and
// jobs with expired leases count as Reserved while awaiting redelivery.
// OldestPending excludes them, and Pending can be zero even when a worker
// can reserve a job immediately.
func (d *driver) Sizes(ctx context.Context, name string) (_ queue.Sizes, err error) {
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

func (d *driver) jobs(name string) string {
	return d.subject + ".jobs." + escapeDotted(name)
}

func (d *driver) delayed(name string) string {
	return d.subject + ".delayed." + escapeDotted(name)
}

const delayedSuffix = "=delayed"

func token(name string) string {
	return hashLong(name, escapeBytes(name, ""), server.JSMaxNameLen-len(delayedSuffix))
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
	b     *backend
	queue string
	key   string
	// fetch is the inbox of the fetch that got this delivery, which marks
	// the lease records that this delivery wrote.
	fetch    string
	reply    string
	attempts uint64
	payload  []byte
	// rev is the lease record's revision that this delivery last wrote
	// while holding the job.
	rev uint64
	// deleting is true when a Delete failed after it may have written the
	// lease record, such as when the server was lost before it answered the
	// update or the ack. Another try then finds the record deleted by this
	// delivery, and still has to send the ack.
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

// Delete tries until the lease runs out, because the worker calls it once,
// and a finished job that stays on the queue runs again, or fails for having
// no tries left. It gets at least requestTimeout.
func (j *job) Delete(ctx context.Context) (ok bool, err error) {
	deadline := time.Now().Add(requestTimeout)
	if j.until.After(deadline) {
		deadline = j.until
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	err = persist(ctx, func() (err error) {
		if _, _, err = j.b.leases.setUp(ctx, reprovision); err != nil {
			return err
		}
		ok, err = j.settle(ctx, deleted, "+ACK")
		return err
	})

	return ok, err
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

// errOldLease is a replica that hasn't caught up with this delivery's writes.
var errOldLease = errors.New("a replica answered with an older lease")

// settle moves the job's lease to next, if this delivery still holds it,
// and then sends ack to the server.
// It compares against the revision this delivery last wrote rather than
// reading the record, since a replica may answer a read with an older value.
// Any later write, such as another delivery's claim or Clear, makes the
// update conflict. So does an earlier write of this delivery that lost its
// reply, such as a renewal that the worker canceled when the job finished.
func (j *job) settle(ctx context.Context, next state, ack string) (bool, error) {
	for {
		rev, err := j.write(ctx, next, j.rev)
		if err == nil {
			// Only a renewal keeps the job, so a Delete or Release ends
			// this handle's hold on it.
			if next == held {
				j.rev = rev
			}
			break
		}
		if !conflicts(err) {
			if next == deleted {
				j.deleting = true
			}
			return false, err
		}
		mine, err := j.written(ctx)
		if err != nil {
			return false, err
		}
		if mine == deleted && next == deleted && j.deleting {
			break
		}
		if mine != held {
			return false, nil
		}
	}
	ok, err := j.request(ctx, ack)
	if next == deleted {
		j.deleting = err != nil
	}

	return ok, err
}

// write records state as this delivery's, if seq is still the record's last
// revision.
func (j *job) write(ctx context.Context, state state, seq uint64) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	record := message(j.key, lease{state, j.attempts}.encode(), time.Time{})
	record.Header.Set(fetchHeader, j.fetch)

	return j.b.leases.write(ctx, record, &seq)
}

// written returns the state of the lease record that conflicted with a write
// if this delivery wrote it, and 0 if it didn't. While this delivery holds the
// job, the next write replaces that record.
func (j *job) written(ctx context.Context) (state, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	for {
		current, err := j.b.leases.read(ctx, j.key)
		switch {
		case err != nil:
			return 0, err
		case !current.live && j.deleting:
			// Someone deleted the bucket while Delete tried, or cleared the queue.
			return 0, fmt.Errorf("laravelnats: the lease %s is gone, so its job may run again", j.key)
		case !current.live:
			return 0, nil
		case current.seq <= j.rev:
			if !pause(ctx) {
				return 0, fmt.Errorf("laravelnats: read %s: %w", j.key, errOldLease)
			}
			continue
		case current.fetch != j.fetch:
			return 0, nil
		}
		l := decode(current.value)
		if l.state == held {
			j.rev = current.seq
		}

		return l.state, nil
	}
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
