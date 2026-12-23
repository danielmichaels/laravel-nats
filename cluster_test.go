package laravelnats

import (
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go.laravel.com/queue"
	"go.laravel.com/queuetest"
)

// runCluster starts a three-node JetStream cluster for the test.
func runCluster(t *testing.T) []*server.Server {
	t.Helper()
	ports := make([]int, 3)
	var routes []string
	for i := range ports {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ports[i] = l.Addr().(*net.TCPAddr).Port
		_ = l.Close()
		routes = append(routes, fmt.Sprintf("nats://127.0.0.1:%d", ports[i]))
	}
	var nodes []*server.Server
	for i, port := range ports {
		s, err := server.NewServer(&server.Options{
			ServerName: fmt.Sprintf("n%d", i+1),
			Host:       "127.0.0.1",
			Port:       -1,
			JetStream:  true,
			StoreDir:   t.TempDir(),
			NoLog:      true,
			NoSigs:     true,
			Cluster:    server.ClusterOpts{Name: "laravel", Host: "127.0.0.1", Port: port},
			Routes:     server.RoutesFromStr(strings.Join(routes, ",")),
		})
		if err != nil {
			t.Fatal(err)
		}
		go s.Start()
		t.Cleanup(s.Shutdown)
		nodes = append(nodes, s)
	}
	for _, s := range nodes {
		if !s.ReadyForConnections(20 * time.Second) {
			t.Fatal("nats-server didn't start")
		}
	}

	return nodes
}

// clusterDriver returns a driver with three replicas on a new cluster,
// once the cluster can create its stream.
func clusterDriver(t *testing.T, lease time.Duration, nodes []*server.Server) (*Driver, *nats.Conn) {
	t.Helper()
	var urls []string
	for _, s := range nodes {
		urls = append(urls, s.ClientURL())
	}
	nc, err := nats.Connect(strings.Join(urls, ","), nats.ReconnectWait(100*time.Millisecond), nats.MaxReconnects(-1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	d := New(nc, QueueOptions{
		ConfigureStream: func(cfg *jetstream.StreamConfig) { cfg.Replicas = 3 },
		ConfigureLeases: func(cfg *jetstream.KeyValueConfig) { cfg.Replicas = 3 },
	})
	d.lease = lease
	d.leases.TTL = 5 * lease
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(250 * time.Millisecond) {
		_, err := d.ready(t.Context())
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the cluster didn't create the stream: %v", err)
		}
	}

	return d, nc
}

func TestTheDriverKeepsTheContractOnAReplicatedCluster(t *testing.T) {
	d, _ := clusterDriver(t, queue.Lease, runCluster(t))
	queuetest.TestDriver(t, d)
}

func TestAReservedJobSurvivesLosingTheConnectedNode(t *testing.T) {
	nodes := runCluster(t)
	d, nc := clusterDriver(t, 10*time.Second, nodes)
	push(t, d, "q", "first", 0)
	push(t, d, "q", "second", 0)
	job := reserve(t, d, "q")

	connected := nc.ConnectedServerName()
	for _, s := range nodes {
		if s.Name() == connected {
			s.Shutdown()
		}
	}

	retry := func(what string, try func() error) {
		t.Helper()
		var err error
		for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
			if err = try(); err == nil {
				return
			}
		}
		t.Fatalf("%s failed after losing %s: %v", what, connected, err)
	}
	retry("Delete", func() error {
		ok, err := job.Delete(t.Context())
		if err == nil && !ok {
			t.Fatal("Delete reported the job lost, want it still held")
		}
		return err
	})
	if nc.ConnectedServerName() == connected {
		t.Fatalf("the client is still on %s", connected)
	}

	var next queue.Reserved
	retry("Reserve", func() error {
		var err error
		next, err = d.Reserve(t.Context(), []string{"q"})
		if err == nil && next == nil {
			return fmt.Errorf("no job")
		}
		return err
	})
	if string(next.Payload()) != "second" || next.Attempts() != 1 {
		t.Errorf("Reserve returned %q on attempt %d, want the second job on attempt 1", next.Payload(), next.Attempts())
	}
	retry("Push", func() error { return d.Push(t.Context(), "q", []byte("third"), 0) })
}

// A start without replicas keeps those the stream and the bucket have, and
// a start with replicas applies them, also to lower them.
func TestOnlyAnExplicitReplicaCountChangesTheReplicas(t *testing.T) {
	_, nc := clusterDriver(t, queue.Lease, runCluster(t))
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	leases := func(replicas int) func(*jetstream.KeyValueConfig) {
		return func(cfg *jetstream.KeyValueConfig) { cfg.Replicas = replicas }
	}
	for _, c := range []struct {
		name           string
		replicas       int
		options        QueueOptions
		stream, leases int
	}{
		{"no replicas", 0, QueueOptions{}, 3, 3},
		{"1 replica, and 3 for the leases", 1, QueueOptions{ConfigureLeases: leases(3)}, 1, 3},
		{"1 replica for the leases", 0, QueueOptions{ConfigureLeases: leases(1)}, 1, 1},
	} {
		d := newDriver(&conn{connect: func() (*nats.Conn, error) { return nc, nil }}, c.options, c.replicas)
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(250 * time.Millisecond) {
			_, err := d.ready(t.Context())
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("a start with %s returned %v", c.name, err)
			}
		}
		for name, want := range map[string]int{"LARAVEL_QUEUES": c.stream, "KV_LARAVEL_LEASES": c.leases} {
			s, err := js.Stream(t.Context(), name)
			if err != nil {
				t.Fatal(err)
			}
			if r := s.CachedInfo().Config.Replicas; r != want {
				t.Errorf("%s has %d replicas after a start with %s, want %d", name, r, c.name, want)
			}
		}
	}

	c := &conn{connect: func() (*nats.Conn, error) { return nc, nil }}
	for _, replicas := range []struct{ start, want int }{{3, 3}, {0, 3}, {1, 1}} {
		events := jetstream.StreamConfig{Name: "LARAVEL_EVENTS", Subjects: []string{"events.>"}, Replicas: replicas.start}
		started := &conn{connect: c.connect, events: events}
		if err := started.eventStream(t.Context(), nc); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"LARAVEL_CACHE", "LARAVEL_SESSIONS", "LARAVEL_FEATURES"} {
			if _, _, err := newBucket(c, "cache", name, storeStream(name, replicas.start)).ready(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		for _, name := range []string{"LARAVEL_EVENTS", "KV_LARAVEL_CACHE", "KV_LARAVEL_SESSIONS", "KV_LARAVEL_FEATURES"} {
			s, err := js.Stream(t.Context(), name)
			if err != nil {
				t.Fatal(err)
			}
			if r := s.CachedInfo().Config.Replicas; r != replicas.want {
				t.Errorf("%s has %d replicas after a start with %d, want %d", name, r, replicas.start, replicas.want)
			}
		}
	}
}
