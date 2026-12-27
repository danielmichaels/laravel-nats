package laravelnats

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.laravel.com/queue"
)

const shortLease = time.Second

func push(t *testing.T, d *driver, name, payload string, delay time.Duration) {
	t.Helper()
	if err := d.Push(t.Context(), name, []byte(payload), delay); err != nil {
		t.Fatal(err)
	}
}

func reserve(t *testing.T, d *driver, queues ...string) queue.Reserved {
	t.Helper()
	job, err := d.Reserve(t.Context(), queues)
	if err != nil {
		t.Fatal(err)
	}

	return job
}

// eventually reserves a job from queues within four seconds.
func eventually(t *testing.T, d *driver, queues ...string) queue.Reserved {
	t.Helper()
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if job := reserve(t, d, queues...); job != nil {
			return job
		}
	}
	t.Fatal("Reserve found no job within four seconds")

	return nil
}

func TestALapsedReservationLosesTheJobToTheNextWorker(t *testing.T) {
	d := testDriver(t, shortLease)
	push(t, d, "q", "job", 0)

	stale := reserve(t, d, "q")
	if job := reserve(t, d, "q"); job != nil {
		t.Fatalf("Reserve returned a job during its lease, want nil")
	}
	current := eventually(t, d, "q")
	if current.Attempts() != 2 {
		t.Errorf("the redelivery is attempt %d, want 2", current.Attempts())
	}

	for method, settle := range map[string]func() (bool, error){
		"Renew":   func() (bool, error) { return stale.Renew(t.Context()) },
		"Release": func() (bool, error) { return stale.Release(t.Context(), 0) },
		"Delete":  func() (bool, error) { return stale.Delete(t.Context()) },
	} {
		if ok, err := settle(); ok || err != nil {
			t.Errorf("%s on the lapsed reservation returned %t, %v, want false", method, ok, err)
		}
	}
	if ok, err := current.Delete(t.Context()); !ok || err != nil {
		t.Errorf("Delete on the current reservation returned %t, %v, want true", ok, err)
	}
	time.Sleep(2 * shortLease)
	if job := reserve(t, d, "q"); job != nil {
		t.Errorf("Reserve returned attempt %d after Delete, want nil", job.Attempts())
	}
}

// lostReply writes the update but reports an error, as when the server is
// lost before it answers.
type lostReply struct{ jetstream.JetStream }

func (l lostReply) PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if _, err := l.JetStream.PublishMsg(ctx, msg, opts...); err != nil {
		return nil, err
	}

	return nil, nats.ErrTimeout
}

type electingLease struct {
	jetstream.JetStream
	unavailable bool
}

func (l *electingLease) PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if l.unavailable {
		l.unavailable = false
		return nil, jetstream.ErrNoStreamResponse
	}
	return l.JetStream.PublishMsg(ctx, msg, opts...)
}

type electingLeaseReader struct {
	jetstream.Stream
	unavailable bool
}

func (l *electingLeaseReader) GetLastMsgForSubject(ctx context.Context, subject string) (*jetstream.RawStreamMsg, error) {
	if l.unavailable {
		l.unavailable = false
		return nil, nats.ErrNoResponders
	}
	return l.Stream.GetLastMsgForSubject(ctx, subject)
}

func TestReserveWaitsForTheLeaseLeaderWithoutAnotherDelivery(t *testing.T) {
	for _, operation := range []string{"publish", "read"} {
		t.Run(operation, func(t *testing.T) {
			d := testDriver(t, shortLease)
			push(t, d, "q", "job", 0)
			want := 1
			if operation == "read" {
				first := reserve(t, d, "q")
				if ok, err := first.Release(t.Context(), 0); !ok || err != nil {
					t.Fatalf("Release returned %t, %v", ok, err)
				}
				d.backend.leases.stream = &electingLeaseReader{Stream: d.backend.leases.stream, unavailable: true}
				want = 2
			} else {
				d.backend.leases.js = &electingLease{JetStream: d.backend.leases.js, unavailable: true}
			}
			j := reserve(t, d, "q")
			if j == nil || j.Attempts() != want {
				t.Fatalf("Reserve returned %v, want delivery %d", j, want)
			}
			if ok, err := j.Delete(t.Context()); !ok || err != nil {
				t.Fatalf("Delete returned %t, %v", ok, err)
			}
		})
	}
}

// silentLease gives no answer to the first write, which it stores if stored
// is set, as a leader that freezes before or after it stores a message.
type silentLease struct {
	jetstream.JetStream
	stored bool
	calls  int
}

func (l *silentLease) PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	l.calls++
	if l.calls > 1 {
		return l.JetStream.PublishMsg(ctx, msg, opts...)
	}
	if l.stored {
		if _, err := l.JetStream.PublishMsg(ctx, msg, opts...); err != nil {
			return nil, err
		}
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestReserveKeepsTheJobWhenItsLeaseWriteGetsNoAnswer(t *testing.T) {
	for name, stored := range map[string]bool{"lost write": false, "lost reply": true} {
		t.Run(name, func(t *testing.T) {
			d := testDriver(t, queue.Lease)
			push(t, d, "q", "job", 0)
			if _, err := d.ready(t.Context()); err != nil {
				t.Fatal(err)
			}
			d.leases.js = &silentLease{JetStream: d.leases.js, stored: stored}

			job := reserve(t, d, "q")
			if job == nil || job.Attempts() != 1 {
				t.Fatalf("Reserve returned %v, want the job on attempt 1", job)
			}
			if ok, err := job.Renew(t.Context()); !ok || err != nil {
				t.Errorf("Renew returned %t, %v, want true", ok, err)
			}
			if ok, err := job.Delete(t.Context()); !ok || err != nil {
				t.Errorf("Delete returned %t, %v, want true", ok, err)
			}
		})
	}
}

// The worker calls Delete once, so a job that it leaves behind runs again.
func TestDeleteTriesAgainWhenItsLeaseWriteGetsNoAnswer(t *testing.T) {
	for name, stored := range map[string]bool{"lost write": false, "lost reply": true} {
		t.Run(name, func(t *testing.T) {
			d := testDriver(t, queue.Lease)
			push(t, d, "q", "job", 0)
			job := reserve(t, d, "q")
			d.leases.js = &silentLease{JetStream: d.leases.js, stored: stored}

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if ok, err := job.Delete(ctx); !ok || err != nil {
				t.Errorf("Delete returned %t, %v, want true", ok, err)
			}
			if sizes, err := d.Sizes(t.Context(), "q"); err != nil || sizes.Total() != 0 {
				t.Errorf("after Delete the queue holds %d jobs, %v, want 0", sizes.Total(), err)
			}
		})
	}
}

// The worker cancels a renewal that is under way when the job finishes, and
// the server may already have stored it.
func TestDeleteAfterARenewalThatLostItsReplyDeletesTheJob(t *testing.T) {
	d := testDriver(t, queue.Lease)
	push(t, d, "q", "job", 0)
	job := reserve(t, d, "q")
	d.leases.js = &silentLease{JetStream: d.leases.js, stored: true}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	if ok, err := job.Renew(ctx); ok || err == nil {
		t.Fatalf("Renew without an answer returned %t, %v, want an error", ok, err)
	}

	if ok, err := job.Delete(t.Context()); !ok || err != nil {
		t.Errorf("Delete returned %t, %v, want true", ok, err)
	}
	if sizes, err := d.Sizes(t.Context(), "q"); err != nil || sizes.Total() != 0 {
		t.Errorf("after Delete the queue holds %d jobs, %v, want 0", sizes.Total(), err)
	}
}

// While a cluster elects a leader, its servers can leave a request for a
// stream's info or update unanswered, and answer the next one.
func TestReserveAsksAgainWhenLeaseSetupGetsNoAnswer(t *testing.T) {
	d := testDriver(t, queue.Lease)
	nc := d.conn.nc
	var mu sync.Mutex
	unanswered := map[string]bool{}
	lookup := make(chan struct{})
	if _, err := nc.Subscribe("ELECTING.>", func(msg *nats.Msg) {
		subject := strings.TrimPrefix(msg.Subject, "ELECTING.")
		mu.Lock()
		drop := unanswered[subject]
		delete(unanswered, subject)
		mu.Unlock()
		if drop {
			if subject == "STREAM.INFO.KV_LARAVEL_LEASES" {
				close(lookup)
			}
			return
		}
		if !strings.HasPrefix(subject, "$KV.") {
			subject = "$JS.API." + subject
		}
		if err := nc.PublishMsg(&nats.Msg{Subject: subject, Reply: msg.Reply, Header: msg.Header, Data: msg.Data}); err != nil {
			t.Error(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	d.leases.conn = &conn{nc: nc, apiPrefix: "ELECTING"}
	push(t, d, "other", "running", 0)
	running := reserve(t, d, "other")
	push(t, d, "q", "job", 0)
	if ok, err := reserve(t, d, "q").Release(t.Context(), 0); !ok || err != nil {
		t.Fatalf("Release returned %t, %v", ok, err)
	}

	_ = d.leases.gone(nats.ErrNoResponders)
	mu.Lock()
	unanswered["STREAM.INFO.KV_LARAVEL_LEASES"] = true
	unanswered["STREAM.UPDATE.KV_LARAVEL_LEASES"] = true
	mu.Unlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		j, err := d.Reserve(t.Context(), []string{"q"})
		if err != nil || j == nil || j.Attempts() != 2 {
			t.Errorf("Reserve returned %v, %v, want delivery 2", j, err)
		}
	}()
	select {
	case <-lookup:
	case <-done:
		t.Fatal("Reserve did not look up the lease bucket")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	if ok, err := running.Renew(ctx); ok || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
		t.Errorf("Renew returned %t, %v after %v, want its own deadline", ok, err, time.Since(start))
	}
	<-done
	mu.Lock()
	defer mu.Unlock()
	if len(unanswered) != 0 {
		t.Errorf("setup never sent %v", unanswered)
	}
}

// stallingConn holds back what it reads next for stall, once.
type stallingConn struct {
	net.Conn
	stall *atomic.Int64
}

func (c stallingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	time.Sleep(time.Duration(c.stall.Swap(0)))
	return n, err
}

type stallingDialer struct{ stall *atomic.Int64 }

func (d stallingDialer) Dial(network, address string) (net.Conn, error) {
	c, err := net.Dial(network, address)
	return stallingConn{c, d.stall}, err
}

// The server counts an attempt when it sends a job, so a job that arrives
// slowly must still reach the Reserve that asked for it.
func TestReserveWaitsForASlowDelivery(t *testing.T) {
	var stall atomic.Int64
	d := testDriver(t, queue.Lease)
	d.conn.nc = connect(t, d.conn.nc.ConnectedUrl(), nats.SetCustomDialer(stallingDialer{&stall}))
	if job := reserve(t, d, "q"); job != nil {
		t.Fatal("Reserve returned a job from an empty queue")
	}
	push(t, d, "q", "job", 0)

	stall.Store(int64(1500 * time.Millisecond))
	if job := reserve(t, d, "q"); job == nil || job.Attempts() != 1 {
		t.Errorf("Reserve returned %v, want the job on attempt 1", job)
	}
}

// staleLeaseReader returns stale for lags calls, or ErrMsgNotFound for lagFor
// starting at the first read, before reading the stream, as a direct-read
// replica that hasn't caught up with the leader.
type staleLeaseReader struct {
	jetstream.Stream
	stale  *jetstream.RawStreamMsg
	lags   int
	lagFor time.Duration
	until  time.Time
	reads  atomic.Int64
}

func (l *staleLeaseReader) GetLastMsgForSubject(ctx context.Context, subject string) (*jetstream.RawStreamMsg, error) {
	l.reads.Add(1)
	if l.lags > 0 {
		l.lags--
		if l.stale == nil {
			return nil, jetstream.ErrMsgNotFound
		}
		return l.stale, nil
	}
	if l.lagFor > 0 {
		if l.until.IsZero() {
			l.until = time.Now().Add(l.lagFor)
		}
		if time.Now().Before(l.until) {
			return nil, jetstream.ErrMsgNotFound
		}
	}
	return l.Stream.GetLastMsgForSubject(ctx, subject)
}

func TestReleaseAfterARenewalThatLostItsReplyWaitsForAReplica(t *testing.T) {
	d := testDriver(t, queue.Lease)
	push(t, d, "q", "job", 0)
	j := reserve(t, d, "q").(*job)
	stale, err := d.leases.stream.GetLastMsgForSubject(t.Context(), j.key)
	if err != nil {
		t.Fatal(err)
	}
	d.leases.js = &silentLease{JetStream: d.leases.js, stored: true}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	if ok, err := j.Renew(ctx); ok || err == nil {
		t.Fatalf("Renew without an answer returned %t, %v, want an error", ok, err)
	}
	d.leases.stream = &staleLeaseReader{Stream: d.leases.stream, stale: stale, lags: 2}

	if ok, err := j.Release(t.Context(), 0); !ok || err != nil {
		t.Fatalf("Release returned %t, %v, want true", ok, err)
	}
	next := eventually(t, d, "q")
	if next.Attempts() != 2 {
		t.Errorf("Reserve returned attempt %d, want 2", next.Attempts())
	}
}

type lostReply503 struct {
	jetstream.JetStream
	lost bool
}

func (l *lostReply503) PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if l.lost {
		l.lost = false
		if _, err := l.JetStream.PublishMsg(ctx, msg, opts...); err != nil {
			return nil, err
		}
		return nil, &jetstream.APIError{Code: 503, ErrorCode: 10008, Description: "temporarily unavailable"}
	}
	return l.JetStream.PublishMsg(ctx, msg, opts...)
}

func TestClaimPausesWhenAReplicaLagsAfterAConflict(t *testing.T) {
	d := testDriver(t, shortLease)
	push(t, d, "q", "job", 0)
	if _, err := d.ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	d.leases.js = &lostReply503{JetStream: d.leases.js, lost: true}
	reader := &staleLeaseReader{Stream: d.leases.stream, lagFor: 200 * time.Millisecond}
	d.leases.stream = reader

	j := reserve(t, d, "q")
	if j == nil || j.Attempts() != 1 {
		t.Fatalf("Reserve returned %v, want attempt 1", j)
	}
	if n := reader.reads.Load(); n < 2 || n > 10 {
		t.Errorf("claim read %d times while waiting for a lagging replica, want between 2 and 10", n)
	}
	if ok, err := j.Delete(t.Context()); !ok || err != nil {
		t.Errorf("Delete returned %t, %v, want true", ok, err)
	}
}

type hangingLease struct{ jetstream.JetStream }

func (l hangingLease) PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// Each fetch costs a job an attempt, so while the lease bucket can't be set
// up, only the Reserve that finds out may fetch one.
func TestReserveFetchesNoJobWhileTheLeaseBucketIsUnusable(t *testing.T) {
	for _, mode := range []string{"replaced", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			lease := queue.Lease
			if mode == "timeout" {
				lease = shortLease
			}
			d := testDriver(t, lease)
			for range 3 {
				push(t, d, "q", "job", 0)
			}
			if ok, err := reserve(t, d, "q").Delete(t.Context()); !ok || err != nil {
				t.Fatalf("Delete returned %t, %v", ok, err)
			}
			js, queues := d.backend.js, d.backend.stream
			if err := js.DeleteStream(t.Context(), d.leases.cfg.Name); err != nil {
				t.Fatal(err)
			}
			if _, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: d.leases.cfg.Name, Subjects: []string{"other"}}); err != nil {
				t.Fatal(err)
			}
			if mode == "timeout" {
				d.leases.js = hangingLease{d.leases.js}
			}

			for range 2 {
				if job, err := d.Reserve(t.Context(), []string{"q"}); job != nil || err == nil {
					t.Fatalf("Reserve returned %v, %v, want an error", job, err)
				}
			}
			c, err := queues.Consumer(t.Context(), token("q"))
			if err != nil {
				t.Fatal(err)
			}
			if n := c.CachedInfo().NumAckPending; n != 1 {
				t.Errorf("two failed calls to Reserve fetched %d jobs, want 1", n)
			}
		})
	}
}

func TestRetryingADeleteThatLostItsReplyDeletesTheJob(t *testing.T) {
	for name, lose := range map[string]func(j *job) (restore func()){
		"update": func(j *job) func() {
			js := j.b.leases.js
			j.b.leases.js = lostReply{js}
			return func() { j.b.leases.js = js }
		},
		"ack": func(j *job) func() {
			reply := j.reply
			j.reply = "nobody.listens"
			return func() { j.reply = reply }
		},
	} {
		t.Run(name, func(t *testing.T) {
			d := testDriver(t, shortLease)
			push(t, d, "q", "job", 0)

			j := reserve(t, d, "q").(*job)
			restore := lose(j)
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			if _, err := j.Delete(ctx); err == nil {
				t.Fatal("Delete that lost its reply returned no error")
			}
			restore()
			if ok, err := j.Delete(t.Context()); !ok || err != nil {
				t.Errorf("the retried Delete returned %t, %v, want true", ok, err)
			}
			if ok, err := j.Release(t.Context(), 0); ok || err != nil {
				t.Errorf("Release after Delete returned %t, %v, want false", ok, err)
			}
			time.Sleep(2 * shortLease)
			if job := reserve(t, d, "q"); job != nil {
				t.Errorf("Reserve returned attempt %d after Delete, want nil", job.Attempts())
			}
		})
	}
}

func TestRenewingKeepsTheJobPastItsLease(t *testing.T) {
	d := testDriver(t, shortLease)
	push(t, d, "q", "job", 0)

	job := reserve(t, d, "q")
	for range 4 {
		time.Sleep(shortLease / 2)
		if ok, err := job.Renew(t.Context()); !ok || err != nil {
			t.Fatalf("Renew returned %t, %v, want true", ok, err)
		}
		if other := reserve(t, d, "q"); other != nil {
			t.Fatalf("Reserve took a renewed job on attempt %d", other.Attempts())
		}
	}
	if ok, err := job.Delete(t.Context()); !ok || err != nil {
		t.Errorf("Delete returned %t, %v, want true", ok, err)
	}
}

// The server redelivers a job whose lease ran out even when it is renewed
// later, so a late Renew must not claim the job is still held.
func TestALateRenewReportsTheLeaseLost(t *testing.T) {
	d := testDriver(t, shortLease)
	push(t, d, "q", "job", 0)

	job := reserve(t, d, "q")
	time.Sleep(shortLease + 300*time.Millisecond)
	if ok, err := job.Renew(t.Context()); ok || err != nil {
		t.Errorf("a late Renew returned %t, %v, want false", ok, err)
	}
	if again := eventually(t, d, "q"); again.Attempts() != 2 {
		t.Errorf("the redelivery is attempt %d, want 2", again.Attempts())
	}
}

func TestAttemptsCountReleasesAndLapsesButNotDelays(t *testing.T) {
	d := testDriver(t, shortLease)
	push(t, d, "q", "job", 1500*time.Millisecond)

	first := eventually(t, d, "q")
	if first.Attempts() != 1 {
		t.Fatalf("a delayed job's first run is attempt %d, want 1", first.Attempts())
	}
	if ok, err := first.Release(t.Context(), 0); !ok || err != nil {
		t.Fatalf("Release returned %t, %v", ok, err)
	}
	second := eventually(t, d, "q")
	if second.Attempts() != 2 {
		t.Fatalf("after a release the job is on attempt %d, want 2", second.Attempts())
	}
	// Let the lease lapse instead of settling.
	third := eventually(t, d, "q")
	if third.Attempts() != 3 {
		t.Fatalf("after a lapse the job is on attempt %d, want 3", third.Attempts())
	}
	if ok, err := third.Release(t.Context(), 1500*time.Millisecond); !ok || err != nil {
		t.Fatalf("Release returned %t, %v", ok, err)
	}
	if job := reserve(t, d, "q"); job != nil {
		t.Fatal("Reserve returned the job during its release delay")
	}
	if fourth := eventually(t, d, "q"); fourth.Attempts() != 4 {
		t.Errorf("after a delayed release the job is on attempt %d, want 4", fourth.Attempts())
	}
}

func TestADelayedJobIsNotDeliveredEarly(t *testing.T) {
	d := testDriver(t, queue.Lease)
	pushed := time.Now()
	push(t, d, "q", "later", 2*time.Second)
	push(t, d, "q", "now", 0)

	if job := reserve(t, d, "q"); job == nil || string(job.Payload()) != "now" {
		t.Fatalf("Reserve returned %v, want the immediate job", job)
	}
	job := eventually(t, d, "q")
	if waited := time.Since(pushed); waited < 2*time.Second {
		t.Errorf("the delayed job came after %s, want at least 2s", waited)
	}
	if string(job.Payload()) != "later" || job.Attempts() != 1 {
		t.Errorf("Reserve returned %q on attempt %d, want the delayed job on attempt 1", job.Payload(), job.Attempts())
	}
}

func TestReserveTakesFromQueuesInPriorityOrder(t *testing.T) {
	d := testDriver(t, queue.Lease)
	push(t, d, "low", "l1", 0)
	push(t, d, "high", "h1", 0)
	push(t, d, "low", "l2", 0)
	push(t, d, "high", "h2", 0)

	var got []string
	for range 4 {
		job := reserve(t, d, "high", "low")
		got = append(got, string(job.Payload()))
		if ok, err := job.Delete(t.Context()); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	if want := []string{"h1", "h2", "l1", "l2"}; !slices.Equal(got, want) {
		t.Errorf("Reserve returned %q, want %q", got, want)
	}
}

func TestClearCountsPendingDelayedAndReservedJobs(t *testing.T) {
	d := testDriver(t, queue.Lease)
	push(t, d, "q", "pending", 0)
	push(t, d, "q", "reserved", 0)
	push(t, d, "q", "released", 0)
	push(t, d, "q", "delayed", time.Hour)
	push(t, d, "q.other", "reserved", 0)
	other := reserve(t, d, "q.other")
	push(t, d, "q.other", "kept", 0)
	push(t, d, "q.other", "later", time.Hour)
	info, err := d.backend.stream.Info(t.Context(), jetstream.WithSubjectFilter("laravel.queues.delayed.q.other.*"))
	if err != nil || len(info.State.Subjects) != 1 {
		t.Fatalf("expected one schedule for q.other, got %v, %v", info, err)
	}
	if _, err := d.backend.stream.GetLastMsgForSubject(t.Context(), "laravel.queues.jobs.q.other"); err != nil {
		t.Fatal(err)
	}
	if sizes, err := d.Sizes(t.Context(), "q"); err != nil || sizes.Delayed != 1 {
		t.Fatalf("Sizes(q) returned %v, %v, want one delayed job", sizes, err)
	}
	reserve(t, d, "q")
	reserved := reserve(t, d, "q")
	released := reserve(t, d, "q")
	if ok, err := released.Release(t.Context(), time.Hour); !ok || err != nil {
		t.Fatal(ok, err)
	}

	if n, err := d.Clear(t.Context(), "q"); n != 4 || err != nil {
		t.Errorf("Clear returned %d, %v, want 4", n, err)
	}
	if ok, err := reserved.Delete(t.Context()); ok || err != nil {
		t.Errorf("Delete on a cleared job returned %t, %v, want false", ok, err)
	}
	if n, err := d.Clear(t.Context(), "q"); n != 0 || err != nil {
		t.Errorf("a second Clear returned %d, %v, want 0", n, err)
	}
	if ok, err := other.Delete(t.Context()); !ok || err != nil {
		t.Errorf("Delete on q.other after Clear(q) returned %t, %v, want true", ok, err)
	}
	if sizes, err := d.Sizes(t.Context(), "q.other"); err != nil || sizes.Delayed != 1 {
		t.Errorf("Sizes(q.other) returned %v, %v, want one delayed job", sizes, err)
	}
	if job := reserve(t, d, "q.other"); job == nil {
		t.Error("Clear deleted a job of another queue whose name starts the same")
	}
	push(t, d, "q", "new", 0)
	if job := reserve(t, d, "q"); job == nil || job.Attempts() != 1 {
		t.Errorf("Reserve after Clear returned %v, want the new job on attempt 1", job)
	}
}

func TestABlockedReserveTakesAPushedJobAtOnce(t *testing.T) {
	d := testDriver(t, queue.Lease, func(cfg *Config) { cfg.QueueBlockFor = 10 * time.Second })

	pushed := make(chan time.Time, 1)
	go func() {
		time.Sleep(200 * time.Millisecond)
		pushed <- time.Now()
		_ = d.Push(context.Background(), "low", []byte("job"), 0)
	}()
	job := reserve(t, d, "high", "low")
	took := time.Now()
	if job == nil || job.Queue() != "low" {
		t.Fatalf("Reserve returned %v, want the job pushed to low", job)
	}
	if wait := took.Sub(<-pushed); wait > time.Second {
		t.Errorf("Reserve took the job %s after it was pushed, want at once", wait)
	}
}

func TestABlockedReserveReturnsWhenItsContextEnds(t *testing.T) {
	d := testDriver(t, queue.Lease, func(cfg *Config) { cfg.QueueBlockFor = time.Minute })
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()
	job, err := d.Reserve(ctx, []string{"q"})
	if job != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Reserve returned %v, %v, want the context's error", job, err)
	}
	if waited := time.Since(start); waited > time.Second {
		t.Errorf("Reserve returned after %s, want it to stop with its context", waited)
	}
}

func TestSizesLeavesAQueueNamedLikeItsCounterAlone(t *testing.T) {
	d := testDriver(t, queue.Lease)
	push(t, d, "foo-delayed", "a", 0)
	push(t, d, "foo-delayed", "b", 0)
	reserve(t, d, "foo-delayed")

	if _, err := d.Sizes(t.Context(), "foo"); err != nil {
		t.Fatal(err)
	}
	if job := reserve(t, d, "foo-delayed"); job == nil {
		t.Error("Reserve found no job on foo-delayed after Sizes(foo)")
	}
}

// The worker's tries count deliveries, and Tries defaults to 1, so a
// Reserve that a stopping worker abandons must not deliver the job.
func TestAStoppedReserveLeavesTheJobOnItsFirstAttempt(t *testing.T) {
	d := testDriver(t, shortLease)
	reserve(t, d, "q")
	push(t, d, "q", "job", 0)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if job, err := d.Reserve(ctx, []string{"q"}); job != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("Reserve returned %v, %v, want the context's error", job, err)
	}
	if job := reserve(t, d, "q"); job == nil || job.Attempts() != 1 {
		t.Errorf("the next Reserve returned %v, want the job at once on attempt 1", job)
	}
}

func TestReserveRecreatesADeletedConsumer(t *testing.T) {
	d := testDriver(t, queue.Lease)
	reserve(t, d, "q")
	push(t, d, "q", "job", 0)
	if err := d.backend.stream.DeleteConsumer(t.Context(), "q"); err != nil {
		t.Fatal(err)
	}

	_, _ = d.Reserve(t.Context(), []string{"q"})
	if job := reserve(t, d, "q"); job == nil {
		t.Error("Reserve found no job once the consumer was deleted, want it to recreate the consumer")
	}
}
