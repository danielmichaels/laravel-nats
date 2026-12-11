package laravelnats

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

// errLocked reports that another process holds the store's lock.
var errLocked = errors.New("another process holds the lock")

// embedded is a NATS server that an application's processes share, such as
// the web server and queue worker that laravel dev starts. It is a
// nats.CustomDialer: each connection, and each reconnection after the
// process that ran the server stops, dials the server and starts it in
// this process when nothing listens on the port.
type embedded struct {
	dir  string
	port int

	mu     sync.Mutex
	lock   *os.File
	server *server.Server
}

// startWait is how long a process waits for a server that another process
// is starting.
const startWait = 10 * time.Second

func (e *embedded) address() string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(e.port))
}

func (e *embedded) url() string {
	return "nats://" + e.address()
}

// Dial connects to the shared server, starting it first when no process
// runs it.
func (e *embedded) Dial(string, string) (net.Conn, error) {
	for deadline := time.Now().Add(startWait); ; time.Sleep(100 * time.Millisecond) {
		conn, err := net.DialTimeout("tcp", e.address(), time.Second)
		if err == nil {
			return conn, nil
		}
		err = e.start()
		switch {
		case err == nil:
			return net.DialTimeout("tcp", e.address(), time.Second)
		case !errors.Is(err, errLocked):
			return nil, err
		case time.Now().After(deadline):
			return nil, fmt.Errorf("laravelnats: wait for the embedded NATS server that another process runs on %s: %w", e.address(), err)
		}
	}
}

// stop shuts down the server if this process runs it, and releases the
// store's lock so another process can take the server over.
func (e *embedded) stop() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.server != nil {
		e.server.Shutdown()
		e.server.WaitForShutdown()
		e.server = nil
	}
	if e.lock != nil {
		_ = e.lock.Close()
		e.lock = nil
	}
}

// start runs the server in this process. The lock on its store keeps two
// processes from writing to the store at once, since nats-server doesn't
// lock it.
func (e *embedded) start() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.server != nil && e.server.Running() {
		return nil
	}
	if e.lock == nil {
		if err := os.MkdirAll(e.dir, 0o700); err != nil {
			return fmt.Errorf("laravelnats: create the embedded NATS server's store: %w", err)
		}
		lock, err := lockFile(filepath.Join(e.dir, "lock"))
		if err != nil {
			return err
		}
		e.lock = lock
	}
	s, err := server.NewServer(&server.Options{
		ServerName: "laravel-embedded",
		Host:       "127.0.0.1",
		Port:       e.port,
		JetStream:  true,
		StoreDir:   e.dir,
		NoLog:      true,
		NoSigs:     true,
	})
	if err != nil {
		return fmt.Errorf("laravelnats: start the embedded NATS server: %w", err)
	}
	go s.Start()
	if !s.ReadyForConnections(startWait) {
		s.Shutdown()
		return fmt.Errorf("laravelnats: the embedded NATS server didn't start listening on %s: is another program using the port? Set NATS_EMBEDDED_PORT to another port", e.address())
	}
	e.server = s

	return nil
}
