package laravelnats

import (
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"
	"go.laravel.com/queue"
)

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	return l.Addr().(*net.TCPAddr).Port
}

// laravel dev runs the web server and the worker as separate processes, so
// a job dispatched by one must reach the other through one server.
func TestTheWebServerAndWorkerShareOneEmbeddedServer(t *testing.T) {
	env := map[string]string{"NATS_EMBEDDED_DIR": t.TempDir(), "NATS_EMBEDDED_PORT": strconv.Itoa(freePort(t))}
	web, worker := newApp(t, env), newApp(t, env)

	assertWorkerRunsFrom(t, web, worker)
}

func TestAppCloseReleasesTheEmbeddedServerWithoutTheNATSQueue(t *testing.T) {
	for name, connections := range map[string]map[string]queue.Connection{
		"sync is the default":          nil,
		"the app replaces nats itself": {"nats": {Driver: queue.SyncDriver}},
	} {
		t.Run(name, func(t *testing.T) {
			dir, port := t.TempDir(), strconv.Itoa(freePort(t))
			cfg := laraveltest.Config()
			cfg.Queue.Default = "sync"
			app, err := laravel.New(laravel.Options{
				Config:           cfg,
				Env:              config.NewEnv(map[string]string{"NATS_EMBEDDED_DIR": dir, "NATS_EMBEDDED_PORT": port}),
				Packages:         []laravel.Package{Install()},
				QueueConnections: connections,
			})
			if err != nil {
				t.Fatal(err)
			}
			nc, err := Connection(app.Context(t.Context()))
			if err != nil {
				_ = app.Close()
				t.Fatal(err)
			}
			if err := app.Close(); err != nil {
				t.Fatal(err)
			}
			if !nc.IsClosed() {
				t.Error("the NATS connection is still open after App.Close")
			}
			listener, err := net.Listen("tcp", "127.0.0.1:"+port)
			if err != nil {
				t.Fatalf("the embedded server didn't release its port: %v", err)
			}
			defer listener.Close()
			lock, err := lockFile(filepath.Join(dir, "lock"))
			if err != nil {
				t.Fatalf("the embedded server didn't release its storage lock: %v", err)
			}
			_ = lock.Close()
		})
	}
}

// When the process that runs the server stops, as laravel dev's restarts
// do, another process takes the server over with the jobs it kept.
func TestAnotherProcessTakesTheEmbeddedServerOver(t *testing.T) {
	dir, port := t.TempDir(), freePort(t)
	owner := &embedded{dir: dir, port: port}
	if _, err := owner.Dial("", ""); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { owner.server.Shutdown() })

	d := newDriver(dial(owner.url(), nats.SetCustomDialer(&embedded{dir: dir, port: port}), nats.ReconnectWait(100*time.Millisecond)), QueueOptions{}, 0)
	push(t, d, "q", "kept", 0)
	owner.server.Shutdown()
	owner.server.WaitForShutdown()
	_ = owner.lock.Close()

	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		job, err := d.Reserve(t.Context(), []string{"q"})
		if job != nil {
			if string(job.Payload()) != "kept" {
				t.Errorf("Reserve returned %q, want the job pushed before the takeover", job.Payload())
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no process took the server over: %v", err)
		}
	}
}

// Two applications on one machine use the same port by default, and each
// one's workers would take the other's jobs from a shared server.
func TestAnApplicationRefusesAnotherApplicationsEmbeddedServer(t *testing.T) {
	port := strconv.Itoa(freePort(t))
	env := func() map[string]string {
		return map[string]string{"NATS_EMBEDDED_DIR": t.TempDir(), "NATS_EMBEDDED_PORT": port}
	}
	first, second := newApp(t, env()), newApp(t, env())
	if _, err := Connection(first.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := Connection(second.Context()); err == nil || !strings.Contains(err.Error(), "NATS_EMBEDDED_PORT") {
		t.Errorf("the second application connected with error %v, want an error that names NATS_EMBEDDED_PORT", err)
	}
}

func TestTheEmbeddedServerStartsInProductionButRefusesCredentials(t *testing.T) {
	start := func(env map[string]string) error {
		cfg := laraveltest.Config()
		cfg.App.Env = config.Production
		_, err := laravel.New(laravel.Options{Config: cfg, Env: config.NewEnv(env), Packages: []laravel.Package{Install()}})
		return err
	}
	if err := start(map[string]string{}); err != nil {
		t.Errorf("laravel.New without NATS_URL in production returned %v, want it to start", err)
	}
	if err := start(map[string]string{"NATS_TOKEN": "t"}); err == nil || !strings.Contains(err.Error(), "takes no credentials") {
		t.Errorf("laravel.New with NATS_TOKEN and no NATS_URL returned %v, want an error about credentials", err)
	}
}

func TestPublishInTestsNeedsANamedServer(t *testing.T) {
	start := func(environment config.Environment, env map[string]string, configure ...func(*Config)) error {
		cfg := laraveltest.Config()
		cfg.App.Env = environment
		packages := []laravel.Package{Install(append(configure, publishInTests)...)}
		_, err := laravel.New(laravel.Options{Config: cfg, Env: config.NewEnv(env), Packages: packages})
		return err
	}
	for _, url := range []string{"", ",", " , , ", " ", "nats://", ":4222", "nats://user:secret@:4222", "nats://127.0.0.1:1, nats://"} {
		for name, err := range map[string]error{
			"NATS_URL": start(config.Testing, map[string]string{"NATS_URL": url}),
			"cfg.URL":  start(config.Testing, nil, func(cfg *Config) { cfg.URL = url }),
		} {
			if err == nil || !strings.Contains(err.Error(), "natstest") {
				t.Errorf("PublishInTests with %s %q returned %v, want an error that suggests natstest", name, url, err)
			}
		}
	}
	for name, err := range map[string]error{
		"NATS_URL":               start(config.Testing, map[string]string{"NATS_URL": "nats://127.0.0.1:1"}),
		"cfg.URL":                start(config.Testing, nil, func(cfg *Config) { cfg.URL = "nats://127.0.0.1:1" }),
		"no scheme":              start(config.Testing, map[string]string{"NATS_URL": "localhost:1"}),
		"a blank and an address": start(config.Testing, map[string]string{"NATS_URL": ",nats://127.0.0.1:1"}),
		"cfg.Embedded":           start(config.Testing, nil, func(cfg *Config) { cfg.Embedded = runServer(t) }),
		"production":             start(config.Production, nil),
	} {
		if err != nil {
			t.Errorf("PublishInTests with %s returned %v, want it to start", name, err)
		}
	}
}

// nats-server doesn't lock its store, so processes that start at once must
// not both run a server on it.
func TestProcessesStartingAtOnceRunOneEmbeddedServer(t *testing.T) {
	dir, port := t.TempDir(), freePort(t)
	processes := make([]*embedded, 4)
	var dialing sync.WaitGroup
	for i := range processes {
		processes[i] = &embedded{dir: dir, port: port}
		dialing.Go(func() {
			conn, err := processes[i].Dial("", "")
			if err != nil {
				t.Error(err)
				return
			}
			_ = conn.Close()
		})
	}
	dialing.Wait()

	running := 0
	for _, p := range processes {
		if p.server != nil {
			running++
			t.Cleanup(p.server.Shutdown)
		}
	}
	if running != 1 {
		t.Errorf("%d processes run a server on the store, want 1", running)
	}
}
