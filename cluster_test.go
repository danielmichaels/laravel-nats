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
	d := New(nc, Options{Replicas: 3})
	d.lease = lease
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

func TestStartingWithFewerReplicasKeepsTheStreamsReplicas(t *testing.T) {
	_, nc := clusterDriver(t, queue.Lease, runCluster(t))
	if _, err := New(nc, Options{}).ready(t.Context()); err != nil {
		t.Fatal(err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"LARAVEL_QUEUES", "KV_LARAVEL_QUEUES_LEASES"} {
		s, err := js.Stream(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		if r := s.CachedInfo().Config.Replicas; r != 3 {
			t.Errorf("%s has %d replicas after a driver with 1 started, want 3", name, r)
		}
	}
}
