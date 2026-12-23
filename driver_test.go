package laravelnats

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"

	"go.laravel.com/queue"
	"go.laravel.com/queuetest"
)

func TestTheDriverKeepsTheDriverContract(t *testing.T) {
	queuetest.TestDriver(t, testDriver(t, queue.Lease, QueueOptions{}))
}

func TestCustomRetentionKeepsJobsPushedBeforeAWorkerStarts(t *testing.T) {
	d := testDriver(t, queue.Lease, QueueOptions{
		ConfigureStream: func(cfg *jetstream.StreamConfig) { cfg.Retention = jetstream.InterestPolicy },
	})
	push(t, d, "q", "job", 0)
	if job := reserve(t, d, "q"); job == nil || string(job.Payload()) != "job" {
		t.Fatal("the first worker didn't receive the queued job")
	}
}

func TestTheStreamDropsARepeatedDeduplicationID(t *testing.T) {
	d := testDriver(t, queue.Lease, QueueOptions{})
	push(t, d, "q", `{"n":1,"deduplication_id":"a"}`, 0)
	push(t, d, "q", `{"n":2,"deduplication_id":"a"}`, 0)
	push(t, d, "q", `{"n":3,"deduplication_id":"b"}`, time.Second)
	push(t, d, "q", `{"n":4,"deduplication_id":"b"}`, time.Second)
	push(t, d, "q", `{"n":5}`, 0)
	push(t, d, "q", `{"n":6}`, 0)
	push(t, d, "other", `{"n":7,"deduplication_id":"a"}`, 0)

	var got []string
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if job := reserve(t, d, "q", "other"); job != nil {
			got = append(got, string(job.Payload()))
			if _, err := job.Delete(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
	}

	want := []string{`{"n":1,"deduplication_id":"a"}`, `{"n":5}`, `{"n":6}`, `{"n":7,"deduplication_id":"a"}`, `{"n":3,"deduplication_id":"b"}`}
	if !slices.Equal(got, want) {
		t.Errorf("the queue gave %q, want %q", got, want)
	}
}

func TestAFailedSetupKeepsOneConnection(t *testing.T) {
	s := runServer(t, func(o *server.Options) { o.JetStream = false })
	d := newDriver(dial(s.ClientURL()), QueueOptions{}, 0)
	for range 3 {
		if err := d.Push(t.Context(), "q", []byte("job"), 0); err == nil {
			t.Fatal("Push succeeded without JetStream")
		}
	}
	if n := s.NumClients(); n != 1 {
		t.Errorf("the server has %d connections after 3 failed pushes, want 1", n)
	}
}

func TestTheDriverUsesTheConfiguredStreamAndBucket(t *testing.T) {
	options := QueueOptions{
		Subject: "custom.jobs",
		ConfigureStream: func(cfg *jetstream.StreamConfig) {
			cfg.Name = "RENAMED"
			cfg.MaxBytes = 1 << 20
			cfg.SubjectTransform = &jetstream.SubjectTransformConfig{Source: "custom.jobs.>", Destination: "other.>"}
			cfg.NoAck, cfg.Sealed, cfg.DenyPurge = true, true, true
			cfg.AllowMsgSchedules, cfg.AllowRollup = false, false
		},
		ConfigureLeases: func(cfg *jetstream.KeyValueConfig) {
			cfg.Bucket = "SHARED"
			cfg.MaxBytes = 2 << 20
			cfg.TTL = 30 * time.Minute
		},
	}
	nc := mustConnect(t, runServer(t).ClientURL())
	d := newDriver(&conn{nc: nc}, options, 0)
	queuetest.TestDriver(t, d)

	again := newDriver(d.conn, options, 0)
	if _, err := again.ready(t.Context()); err != nil {
		t.Fatalf("a second start with the same configuration returned %v", err)
	}
	for name, want := range map[string]int64{"RENAMED": 1 << 20, "KV_LEASES_RENAMED": 2 << 20} {
		s, err := d.backend.js.Stream(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		if got := s.CachedInfo().Config.MaxBytes; got != want {
			t.Errorf("%s has max bytes %d, want %d", name, got, want)
		}
	}
	leases, err := d.backend.js.Stream(t.Context(), "KV_LEASES_RENAMED")
	if err != nil {
		t.Fatal(err)
	}
	if got := leases.CachedInfo().Config.MaxAge; got != 5*queue.Lease {
		t.Errorf("the lease bucket keeps leases for %v, want the driver's %v", got, 5*queue.Lease)
	}
	if _, err := d.backend.js.Stream(t.Context(), "LARAVEL_QUEUES"); !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Errorf("the driver made the default stream too: %v", err)
	}
}

// Each start applies its configuration, and the server's refusal leaves
// the stream and its jobs as they were.
func TestEachStartAppliesTheConfigurationWithoutReplacingTheStream(t *testing.T) {
	limited := testDriver(t, queue.Lease, QueueOptions{ConfigureStream: func(cfg *jetstream.StreamConfig) { cfg.MaxBytes = 1 << 20 }})
	push(t, limited, "q", "kept", 0)
	js := limited.backend.js
	start := func(options QueueOptions) error {
		_, err := newDriver(limited.conn, options, 0).ready(t.Context())
		return err
	}
	stream := func() jetstream.StreamConfig {
		s, err := js.Stream(t.Context(), "LARAVEL_QUEUES")
		if err != nil {
			t.Fatal(err)
		}
		if n := s.CachedInfo().State.Msgs; n != 1 {
			t.Errorf("the stream has %d jobs, want the one it kept", n)
		}
		return s.CachedInfo().Config
	}

	if err := start(QueueOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := stream().MaxBytes; got != -1 {
		t.Errorf("a start without a limit left max bytes %d, want -1", got)
	}
	err := start(QueueOptions{ConfigureStream: func(cfg *jetstream.StreamConfig) { cfg.Storage = jetstream.MemoryStorage }})
	if err == nil {
		t.Error("the server changed the storage of the stream")
	}
	if got := stream().Storage; got != jetstream.FileStorage {
		t.Errorf("the stream has %v storage after a refused change", got)
	}
	err = start(QueueOptions{ConfigureStream: func(cfg *jetstream.StreamConfig) { cfg.Name = "RENAMED" }})
	if apiErr, ok := errors.AsType[*jetstream.APIError](err); !ok || apiErr.ErrorCode != jetstream.ErrorCode(server.JSStreamSubjectOverlapErr) {
		t.Errorf("a new name for the same subjects returned %v, want the subject overlap error", err)
	}
	stream()
	err = start(QueueOptions{Subject: "other", ConfigureStream: func(cfg *jetstream.StreamConfig) { cfg.Name = "LARAVEL_QUEUES" }})
	if err == nil {
		t.Error("the driver took over a stream with other subjects")
	}
	if got := stream().Subjects; !slices.Equal(got, []string{"laravel.queues.>"}) {
		t.Errorf("the stream has subjects %q after a refused start", got)
	}
}

// When another stream takes the queue's subjects, such as after someone
// deletes the queue's stream, pushes fail and store nothing in it.
func TestPushesRefuseAStreamThatReplacedTheQueue(t *testing.T) {
	d := testDriver(t, queue.Lease, QueueOptions{})
	push(t, d, "q", "first", 0)
	ctx, js := t.Context(), d.backend.js
	if err := js.DeleteStream(ctx, "LARAVEL_QUEUES"); err != nil {
		t.Fatal(err)
	}
	other, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "OTHER", Subjects: []string{"laravel.queues.>"}, AllowMsgSchedules: true})
	if err != nil {
		t.Fatal(err)
	}
	for name, push := range map[string]func() error{
		"immediate": func() error { return d.Push(ctx, "q", []byte("job"), 0) },
		"delayed":   func() error { return d.Push(ctx, "q", []byte("job"), time.Hour) },
		"bulk":      func() error { return d.PushBulk(ctx, "q", [][]byte{[]byte("job")}) },
	} {
		if err := push(); err == nil {
			t.Errorf("the %s push succeeded on another stream", name)
		}
	}
	info, err := other.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != 0 {
		t.Errorf("the other stream has %d messages, want none", info.State.Msgs)
	}
}

// A worker that waits with BlockFor subscribes to the queue's subject, so a
// push after the stream is gone gets no reply instead of a refusal.
func TestABulkPushFailsWhenTheServerStopsAcknowledging(t *testing.T) {
	d := testDriver(t, time.Minute, QueueOptions{})
	push(t, d, "q", "first", 0)
	if err := d.backend.js.DeleteStream(t.Context(), d.stream.Name); err != nil {
		t.Fatal(err)
	}
	if _, err := d.backend.nc.SubscribeSync(d.jobs("q")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- d.PushBulk(context.Background(), "q", [][]byte{[]byte("a"), []byte("b")}) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("PushBulk returned %v, want a timeout", err)
		}
	case <-time.After(2 * requestTimeout):
		t.Error("PushBulk still waits for an acknowledgement")
	}
}

// The new stream counts from 1 again, so its first job has the sequence of a
// job whose lease record says that it was deleted.
func TestTheQueueRecoversWhenSomeoneDeletesItsStreams(t *testing.T) {
	for _, name := range []string{"LARAVEL_QUEUES", "KV_LARAVEL_LEASES"} {
		t.Run(name, func(t *testing.T) {
			d := testDriver(t, 2*time.Second, QueueOptions{})
			ctx := t.Context()
			push(t, d, "q", "old", 0)
			if ok, err := reserve(t, d, "q").Delete(ctx); !ok || err != nil {
				t.Fatalf("Delete returned %v, %v", ok, err)
			}
			if err := d.backend.js.DeleteStream(ctx, name); err != nil {
				t.Fatal(err)
			}

			// The first call that needs the stream fails, and finds it gone.
			_ = d.Push(ctx, "q", []byte("first"), 0)
			_, _ = d.Reserve(ctx, []string{"q"})
			push(t, d, "q", "second", 0)
			got := map[string]bool{}
			for deadline := time.Now().Add(10 * time.Second); !got["second"]; time.Sleep(50 * time.Millisecond) {
				job, err := d.Reserve(ctx, []string{"q"})
				if err != nil {
					t.Fatal(err)
				}
				if job != nil {
					got[string(job.Payload())] = true
				}
				if time.Now().After(deadline) {
					t.Fatalf("Reserve returned the jobs %v, want the second one too", got)
				}
			}
		})
	}
}

func TestSizesRecoversWhenSomeoneDeletesAConsumer(t *testing.T) {
	d := testDriver(t, queue.Lease, QueueOptions{})
	push(t, d, "q", "later", time.Hour)
	if _, err := d.Sizes(t.Context(), "q"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"q", "q=delayed"} {
		if err := d.backend.stream.DeleteConsumer(t.Context(), name); err != nil {
			t.Fatal(err)
		}
		_, _ = d.Sizes(t.Context(), "q")
	}
	if sizes, err := d.Sizes(t.Context(), "q"); err != nil || sizes.Delayed != 1 {
		t.Errorf("Sizes returned %+v, %v, want one delayed job", sizes, err)
	}
}
