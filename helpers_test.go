package laravelnats

import (
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go.laravel.com/config"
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

// connect returns a client connection to url that closes with the test.
func connect(t testing.TB, url string, options ...nats.Option) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(url, options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)

	return nc
}

func openJetStream(t testing.TB, nc *nats.Conn) jetstream.JetStream {
	t.Helper()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}

	return js
}

// testConfig returns the settings of an application without an environment,
// after configure changes them.
func testConfig(t testing.TB, configure ...func(*Config)) Config {
	t.Helper()
	cfg := defaults(config.NewEnv(nil), t.TempDir())
	for _, change := range configure {
		change(&cfg)
	}
	if err := cfg.complete(); err != nil {
		t.Fatal(err)
	}

	return cfg
}

// testStore returns the default stream of the bucket name with replicas.
func testStore(name string, replicas int) jetstream.StreamConfig {
	cfg := storeStream(name)
	cfg.Replicas = replicas

	return cfg
}

// testDriver returns a driver on a new embedded server whose leases last
// lease.
func testDriver(t testing.TB, lease time.Duration, configure ...func(*Config)) *driver {
	t.Helper()
	nc := connect(t, runServer(t).ClientURL())
	d := newDriver(&conn{nc: nc}, testConfig(t, configure...))
	d.lease = lease
	d.leases.cfg.MaxAge = 5 * lease

	return d
}
