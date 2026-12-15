package laravelnats

import (
	"context"
	"sync"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/laraveltest"
	"go.laravel.com/queue"
	"go.laravel.com/workflow"
)

var handled sync.Map

type recordJob struct {
	Key string `json:"key"`
}

func (j recordJob) Handle(ctx context.Context) error {
	n, _ := handled.LoadOrStore(j.Key, new(int))
	*n.(*int)++

	return nil
}

type napFlow struct {
	Key string `json:"key"`
}

func (f napFlow) Handle(run *workflow.Run) error {
	if err := run.Do("before", func(context.Context) error { handled.Store(f.Key+":before", true); return nil }); err != nil {
		return err
	}
	if err := run.Sleep(2 * time.Second); err != nil {
		return err
	}

	return run.Do("after", func(context.Context) error { handled.Store(f.Key+":after", true); return nil })
}

// newApp returns an application whose default queue connection is nats,
// with env added to its environment.
func newApp(t *testing.T, env map[string]string, configure ...func(cfg *Config)) *laraveltest.Client {
	t.Helper()

	return laraveltest.New(t, laravel.Options{
		Packages:  []laravel.Package{Install(configure...)},
		Jobs:      []any{recordJob{}},
		Workflows: []any{napFlow{}},
	}, laraveltest.Env(env), laraveltest.Queue("nats"))
}

// assertWorkerRuns dispatches a job to client's nats connection and checks
// that a worker runs it once.
func assertWorkerRuns(t *testing.T, client *laraveltest.Client) {
	t.Helper()
	assertWorkerRunsFrom(t, client, client)
}

// assertWorkerRunsFrom dispatches a job from one application and checks
// that a worker of another runs it once.
func assertWorkerRunsFrom(t *testing.T, client, worker *laraveltest.Client) {
	t.Helper()
	key := t.Name()
	if _, err := queue.Dispatch(client.Context(), recordJob{Key: key}); err != nil {
		t.Fatal(err)
	}
	if _, ok := handled.Load(key); ok {
		t.Fatal("the job ran when it was dispatched, want it to wait for the worker")
	}
	worker.Command("queue:work --stop-when-empty").AssertSuccessful()

	n, ok := handled.Load(key)
	if !ok || *n.(*int) != 1 {
		t.Fatalf("the worker ran the job %v times, want once", n)
	}
}

func TestAWorkerRunsAJobDispatchedToNATS(t *testing.T) {
	client := newApp(t, map[string]string{"NATS_URL": runServer(t).ClientURL()})
	assertWorkerRuns(t, client)
	if n, err := queue.From(client.Context()).Clear(client.Context(), "nats", ""); n != 0 || err != nil {
		t.Errorf("the queue still held %d jobs, %v, want none", n, err)
	}
}

func TestTheQueueAndConnectionShareOneConnection(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()})
	nc, err := Connection(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Dispatch(client.Context(), recordJob{Key: t.Name()}); err != nil {
		t.Fatal(err)
	}
	if !nc.IsConnected() || s.NumClients() != 1 {
		t.Errorf("the server has %d connections, want the one Connection returned", s.NumClients())
	}
}

func TestAWorkflowWakesFromItsSleepOnNATS(t *testing.T) {
	client := newApp(t, map[string]string{"NATS_URL": runServer(t).ClientURL()})
	ctx := client.Context()
	key := t.Name()
	if !queue.From(ctx).Delays("nats") {
		t.Fatal("Delays(nats) is false, want true so workflows queue their wake-ups")
	}

	id, err := workflow.Start(ctx, napFlow{Key: key})
	if err != nil {
		t.Fatal(err)
	}
	client.Command("queue:work --stop-when-empty").AssertSuccessful()
	info, _, _ := workflow.Find(ctx, id)
	if _, ran := handled.Load(key + ":before"); !ran || info.Status != workflow.Waiting {
		t.Fatalf("the run is %s after its first advance, want waiting", info.Status)
	}

	for deadline := time.Now().Add(6 * time.Second); info.Status != workflow.Completed && time.Now().Before(deadline); {
		time.Sleep(200 * time.Millisecond)
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		info, _, _ = workflow.Find(ctx, id)
	}
	if _, ran := handled.Load(key + ":after"); !ran || info.Status != workflow.Completed {
		t.Errorf("the run is %s, want completed after its sleep", info.Status)
	}
	if info.CreatedAt.IsZero() || time.Since(info.CreatedAt) < 2*time.Second {
		t.Errorf("the run woke %s after it started, want at least its 2s sleep", time.Since(info.CreatedAt))
	}
}
