package laravelnats

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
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

// errForeign reports that the server on the port isn't this application's.
var errForeign = errors.New("another application or program is listening")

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
// runs it. It refuses a server that keeps its jobs in another directory,
// because that server belongs to another application, whose workers would
// take this application's jobs.
func (e *embedded) Dial(string, string) (net.Conn, error) {
	name, err := e.name()
	if err != nil {
		return nil, err
	}
	for deadline := time.Now().Add(startWait); ; time.Sleep(100 * time.Millisecond) {
		conn, err := e.connect(name)
		if err == nil || errors.Is(err, errForeign) {
			return conn, err
		}
		err = e.start(name)
		switch {
		case err == nil:
			return e.connect(name)
		case !errors.Is(err, errLocked):
			return nil, err
		case time.Now().After(deadline):
			return nil, fmt.Errorf("laravelnats: wait for the embedded NATS server that another process runs on %s: %w", e.address(), err)
		}
	}
}

// name returns the server's name, which tells the application's processes
// that the server is theirs. It creates the directory, because the name
// comes from its real path.
func (e *embedded) name() (string, error) {
	if err := os.MkdirAll(e.dir, 0o700); err != nil {
		return "", fmt.Errorf("laravelnats: create the embedded NATS server's store: %w", err)
	}
	dir, err := filepath.EvalSymlinks(e.dir)
	if err == nil {
		dir, err = filepath.Abs(dir)
	}
	if err != nil {
		return "", fmt.Errorf("laravelnats: find the embedded NATS server's store: %w", err)
	}

	sum := sha256.Sum256([]byte(dir))

	return fmt.Sprintf("laravel-embedded-%x", sum[:8]), nil
}

// connect dials the server and reads the INFO line that a NATS server sends
// first. It returns the connection with that line still to read, or
// errForeign when the server doesn't have the name.
func (e *embedded) connect(name string) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", e.address(), time.Second)
	if err != nil {
		return nil, err
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	r := bufio.NewReader(conn)
	line, err := r.ReadBytes('\n')
	_ = conn.SetReadDeadline(time.Time{})
	if err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
		// The server is stopping.
		_ = conn.Close()
		return nil, err
	}
	var info struct {
		Name string `json:"server_name"`
	}
	if body, ok := bytes.CutPrefix(line, []byte("INFO ")); ok {
		_ = json.Unmarshal(body, &info)
	}
	if info.Name != name {
		_ = conn.Close()
		return nil, fmt.Errorf("laravelnats: %w on %s: set NATS_EMBEDDED_PORT to a free port, or set NATS_URL=%s if that is the NATS server to use", errForeign, e.address(), e.url())
	}

	return &greeted{Conn: conn, r: io.MultiReader(bytes.NewReader(line), r)}, nil
}

// greeted is a connection whose first bytes were already read.
type greeted struct {
	net.Conn
	r io.Reader
}

func (g *greeted) Read(p []byte) (int, error) { return g.r.Read(p) }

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
func (e *embedded) start(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.server != nil && e.server.Running() {
		return nil
	}
	if e.lock == nil {
		lock, err := lockFile(filepath.Join(e.dir, "lock"))
		if err != nil {
			return err
		}
		e.lock = lock
	}
	s, err := server.NewServer(&server.Options{
		ServerName: name,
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
