package laravelnats

import (
	"context"
	"errors"
	"slices"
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
	d := testDriver(t, shortLease, QueueOptions{})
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
type lostReply struct{ jetstream.KeyValue }

func (l lostReply) Update(ctx context.Context, key string, value []byte, rev uint64) (uint64, error) {
	if _, err := l.KeyValue.Update(ctx, key, value, rev); err != nil {
		return 0, err
	}

	return 0, nats.ErrTimeout
}

func TestRetryingADeleteThatLostItsReplyDeletesTheJob(t *testing.T) {
	for name, lose := range map[string]func(j *job) (restore func()){
		"update": func(j *job) func() {
			leases := j.b.leases
			j.b.leases = lostReply{leases}
			return func() { j.b.leases = leases }
		},
		"ack": func(j *job) func() {
			reply := j.reply
			j.reply = "nobody.listens"
			return func() { j.reply = reply }
		},
	} {
		t.Run(name, func(t *testing.T) {
			d := testDriver(t, shortLease, QueueOptions{})
			push(t, d, "q", "job", 0)

			j := reserve(t, d, "q").(*job)
			restore := lose(j)
			if _, err := j.Delete(t.Context()); err == nil {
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
	d := testDriver(t, shortLease, QueueOptions{})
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
	d := testDriver(t, shortLease, QueueOptions{})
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
	d := testDriver(t, shortLease, QueueOptions{})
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
	d := testDriver(t, queue.Lease, QueueOptions{})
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
	d := testDriver(t, queue.Lease, QueueOptions{})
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
	d := testDriver(t, queue.Lease, QueueOptions{})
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
	d := testDriver(t, queue.Lease, QueueOptions{BlockFor: 10 * time.Second})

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
	d := testDriver(t, queue.Lease, QueueOptions{BlockFor: time.Minute})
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
	d := testDriver(t, queue.Lease, QueueOptions{})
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
	d := testDriver(t, shortLease, QueueOptions{})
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
	d := testDriver(t, queue.Lease, QueueOptions{})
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
