package laravelnats

import (
	"testing"

	"github.com/nats-io/nats-server/v2/server"

	"go.laravel.com/queue"
	"go.laravel.com/queuetest"
)

func TestTheDriverKeepsTheDriverContract(t *testing.T) {
	queuetest.TestDriver(t, testDriver(t, queue.Lease, Options{}))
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
