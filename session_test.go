package laravelnats

import (
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"go.laravel.com/session"
)

func sessionStoreOn(t *testing.T, url string, lifetime time.Duration) *sessionStore {
	t.Helper()
	nc := mustConnect(t, url)

	return newSessionStore(&conn{connect: func() (*nats.Conn, error) { return nc, nil }}, "TEST_SESSIONS", storeStream("TEST_SESSIONS", 1), lifetime)
}

func readSession(t *testing.T, s *sessionStore, id string) string {
	t.Helper()
	payload, err := s.Read(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}

	return string(payload)
}

// A request that overlaps a logout must not bring the session back.
func TestADestroyedSessionStaysDestroyed(t *testing.T) {
	srv := runServer(t)
	web, logout := sessionStoreOn(t, srv.ClientURL(), time.Hour), sessionStoreOn(t, srv.ClientURL(), time.Hour)
	ctx := t.Context()
	id := strings.Repeat("a", 40)
	if err := web.Write(ctx, id, []byte("1"), session.Write{}); err != nil {
		t.Fatal(err)
	}
	if err := web.Write(ctx, id, []byte("2"), session.Write{Existing: true}); err != nil {
		t.Fatal(err)
	}
	if got := readSession(t, logout, id); got != "2" {
		t.Fatalf("another process read %q, want the session's 2", got)
	}
	cfg := logout.stream.CachedInfo().Config
	cfg.MaxMsgsPerSubject = 2
	cfg.MaxMsgs = 2
	if _, err := logout.js.UpdateStream(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	if err := web.Write(ctx, "other", []byte("keep"), session.Write{}); err != nil {
		t.Fatal(err)
	}
	if err := logout.Destroy(ctx, id); err != nil {
		t.Fatal(err)
	}
	if got := readSession(t, web, "other"); got != "keep" {
		t.Fatalf("logout changed another session to %q", got)
	}
	if got := readSession(t, web, id); got != "" {
		t.Fatalf("the destroyed session returned %q", got)
	}
	if err := web.Write(ctx, id, []byte("3"), session.Write{Existing: true}); err != nil {
		t.Fatal(err)
	}
	if got := readSession(t, web, id); got != "" {
		t.Fatalf("a write to the destroyed session brought it back with %q", got)
	}
}

// The server counts TTLs in whole seconds, and session lifetimes don't.
func TestSessionsExpireAfterTheLifetime(t *testing.T) {
	s := sessionStoreOn(t, runServer(t).ClientURL(), 300*time.Millisecond)
	id := strings.Repeat("b", 40)
	if err := s.Write(t.Context(), id, []byte("1"), session.Write{}); err != nil {
		t.Fatal(err)
	}
	if got := readSession(t, s, id); got != "1" {
		t.Fatalf("Read right after Write returned %q, want 1", got)
	}
	time.Sleep(400 * time.Millisecond)
	if err := s.Write(t.Context(), id, []byte("2"), session.Write{Existing: true}); err != nil {
		t.Fatal(err)
	}
	if got := readSession(t, s, id); got != "" {
		t.Errorf("Read after the lifetime returned %q, want nothing", got)
	}
}

// A request reads its session, a logout destroys it, then the request
// saves the session it read. The session must stay destroyed.
func TestALogoutDuringARequestKeepsTheSessionDestroyed(t *testing.T) {
	srv := runServer(t)
	web, logout := sessionStoreOn(t, srv.ClientURL(), time.Hour), sessionStoreOn(t, srv.ClientURL(), time.Hour)
	ctx := t.Context()
	id := strings.Repeat("c", 40)
	if err := web.Write(ctx, id, []byte("1"), session.Write{}); err != nil {
		t.Fatal(err)
	}
	if got := readSession(t, web, id); got != "1" {
		t.Fatalf("Read returned %q, want 1", got)
	}
	if err := logout.Destroy(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := web.Write(ctx, id, []byte("2"), session.Write{Existing: true}); err != nil {
		t.Fatal(err)
	}
	if got := readSession(t, logout, id); got != "" {
		t.Fatalf("the request brought the destroyed session back with %q", got)
	}
}

// Saving the session that a request read costs one write, not another read.
func TestSavingTheSessionThatARequestReadDoesNotReadItAgain(t *testing.T) {
	srv := runServer(t)
	s := sessionStoreOn(t, srv.ClientURL(), time.Hour)
	ctx := t.Context()
	id := strings.Repeat("d", 40)
	if err := s.Write(ctx, id, []byte("1"), session.Write{}); err != nil {
		t.Fatal(err)
	}
	counter := mustConnect(t, srv.ClientURL())
	reads, err := counter.SubscribeSync("$JS.API.STREAM.MSG.GET.>")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		readSession(t, s, id)
		if err := s.Write(ctx, id, []byte{'2' + byte(i)}, session.Write{Existing: true}); err != nil {
			t.Fatal(err)
		}
	}
	if got := readSession(t, s, id); got != "4" {
		t.Fatalf("the session is %q, want 4", got)
	}
	if err := counter.Flush(); err != nil {
		t.Fatal(err)
	}
	if n, _, _ := reads.Pending(); n != 4 {
		t.Fatalf("%d reads for 4 Reads and 3 Writes, want 4", n)
	}
}
