package laravelnats

import (
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	"go.laravel.com/queue"
	"go.laravel.com/queuetest"
)

func TestTheDriverKeepsTheDriverContract(t *testing.T) {
	queuetest.TestDriver(t, testDriver(t, queue.Lease, Options{}))
}

func TestTheStreamDropsARepeatedDeduplicationID(t *testing.T) {
	d := testDriver(t, queue.Lease, Options{})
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
	d := Connect(s.ClientURL(), Options{})
	for range 3 {
		if err := d.Push(t.Context(), "q", []byte("job"), 0); err == nil {
			t.Fatal("Push succeeded without JetStream")
		}
	}
	if n := s.NumClients(); n != 1 {
		t.Errorf("the server has %d connections after 3 failed pushes, want 1", n)
	}
}
