package laravelnats

import (
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

// runServer starts an embedded nats-server with JetStream for the test,
// after configure changes its options.
func runServer(t testing.TB, configure ...func(*server.Options)) *server.Server {
	t.Helper()
	opts := &server.Options{
		Host:      "127.0.0.1",
		Port:      -1,
		JetStream: true,
		StoreDir:  t.TempDir(),
		NoLog:     true,
		NoSigs:    true,
	}
	for _, change := range configure {
		change(opts)
	}
	s, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats-server didn't start")
	}
	t.Cleanup(s.Shutdown)

	return s
}

// testDriver returns a driver on a new embedded server whose leases last
// lease.
func testDriver(t testing.TB, lease time.Duration, options QueueOptions) *driver {
	t.Helper()
	nc, err := nats.Connect(runServer(t).ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	d := newDriver(&conn{nc: nc}, options, 0)
	d.lease = lease
	d.leases.TTL = 5 * lease

	return d
}
