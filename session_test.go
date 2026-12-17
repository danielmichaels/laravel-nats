package laravelnats

import (
	"context"
	"errors"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"
	"go.laravel.com/routing"
	"go.laravel.com/session"
	"go.laravel.com/web"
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

func sessionRequest(t *testing.T, s *sessionStore) context.Context {
	t.Helper()
	r := web.NewRequest(httptest.NewRequestWithContext(t.Context(), "GET", "/", nil))
	s.trackRevision(r, func(req *web.Request) *web.Response {
		r = req
		return web.Text("")
	})
	return r.Context()
}

// The server counts TTLs in whole seconds, and session lifetimes don't.
func TestSessionsExpireAfterTheLifetime(t *testing.T) {
	s := sessionStoreOn(t, runServer(t).ClientURL(), 300*time.Millisecond)
	ctx := sessionRequest(t, s)
	id := strings.Repeat("b", 40)
	if err := s.Write(t.Context(), id, []byte("1"), session.Write{}); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Read(ctx, id); err != nil || string(got) != "1" {
		t.Fatalf("Read right after Write returned %q, %v, want 1", got, err)
	}
	time.Sleep(400 * time.Millisecond)
	if err := s.Write(ctx, id, []byte("2"), session.Write{Existing: true}); err != nil {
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
	web.cfg.MaxMsgSize = 1024
	logout.cfg.MaxMsgSize = web.cfg.MaxMsgSize
	id := strings.Repeat("c", 40)
	for _, tc := range []struct {
		payload []byte
		liveErr error
	}{
		{[]byte("2"), nil},
		{make([]byte, web.cfg.MaxMsgSize+1), jetstream.ErrStreamMessageExceedsMaximum},
		{make([]byte, server.MAX_PAYLOAD_SIZE+1), nats.ErrMaxPayload},
	} {
		ctx := sessionRequest(t, web)
		if err := web.Write(ctx, id, []byte("1"), session.Write{}); err != nil {
			t.Fatal(err)
		}
		if tc.liveErr != nil {
			live := sessionRequest(t, web)
			if _, err := web.Read(live, id); err != nil {
				t.Fatal(err)
			}
			if err := web.Write(live, id, tc.payload, session.Write{Existing: true}); !errors.Is(err, tc.liveErr) {
				t.Fatalf("saving %d bytes before logout: %v, want %v", len(tc.payload), err, tc.liveErr)
			}
		}
		if got, err := web.Read(ctx, id); err != nil || string(got) != "1" {
			t.Fatalf("Read returned %q, %v, want 1", got, err)
		}
		if err := logout.Destroy(t.Context(), id); err != nil {
			t.Fatal(err)
		}
		if err := web.Write(ctx, id, tc.payload, session.Write{Existing: true}); err != nil {
			t.Fatalf("saving %d bytes after logout: %v", len(tc.payload), err)
		}
		if got := readSession(t, logout, id); got != "" {
			t.Fatalf("the request brought the destroyed session back with %q", got)
		}
	}
}

func countSessionReads(t *testing.T, url string) func() int {
	t.Helper()
	counter := mustConnect(t, url)
	reads, err := counter.SubscribeSync("$JS.API.STREAM.MSG.GET.>")
	if err != nil {
		t.Fatal(err)
	}
	if err := counter.Flush(); err != nil {
		t.Fatal(err)
	}
	return func() int {
		t.Helper()
		if err := counter.Flush(); err != nil {
			t.Fatal(err)
		}
		n, _, err := reads.Pending()
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
}

func TestSavingTheSessionThatARequestReadDoesNotReadItAgain(t *testing.T) {
	url := runServer(t).ClientURL()
	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install()},
		Routes: laravel.Routes{Web: func(route *routing.Router, _ *config.Config) {
			route.Get("/visits", func(r *web.Request) *web.Response {
				visits, _ := r.Session().Value[int]("visits")
				r.Session().Put("visits", visits+1)
				return web.Text(strconv.Itoa(visits + 1))
			})
		}},
	}, laraveltest.Env(map[string]string{"NATS_URL": url, "SESSION_DRIVER": "nats", "SESSION_ENCRYPT": "true"}))
	reads := countSessionReads(t, url)
	for want := 1; want <= 4; want++ {
		if res := client.Get("/visits"); res.Status != 200 || res.Body != strconv.Itoa(want) {
			t.Fatalf("visit %d returned %d %q: %v", want, res.Status, res.Body, res.Cause)
		}
	}
	if n := reads(); n != 3 {
		t.Fatalf("%d reads for one new session and three updates, want 3", n)
	}
}

func TestOverlappingRequestsKeepTheirOwnSessionRevisions(t *testing.T) {
	srv := runServer(t)
	s := sessionStoreOn(t, srv.ClientURL(), time.Hour)
	id := strings.Repeat("d", 40)
	first, second := sessionRequest(t, s), sessionRequest(t, s)
	reads := countSessionReads(t, srv.ClientURL())
	for i, ctx := range []context.Context{first, second} {
		value := strconv.Itoa(i + 1)
		if err := s.Write(t.Context(), id, []byte(value), session.Write{}); err != nil {
			t.Fatal(err)
		}
		if got, err := s.Read(ctx, id); err != nil || string(got) != value {
			t.Fatalf("Read returned %q, %v, want %s", got, err, value)
		}
	}
	if err := s.Write(first, id, []byte("3"), session.Write{Existing: true}); err != nil {
		t.Fatal(err)
	}
	if n := reads(); n != 3 {
		t.Fatalf("%d reads, want two requests and one retry for the stale first revision", n)
	}
	if got := readSession(t, s, id); got != "3" {
		t.Fatalf("session after retry is %q, want 3", got)
	}
}
