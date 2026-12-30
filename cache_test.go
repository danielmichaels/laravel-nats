package laravelnats

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/laraveltest"
)

// cacheStores returns n stores on one new server, each with a connection
// of its own, as n processes would have.
func cacheStores(t *testing.T, n int) []*cacheStore {
	t.Helper()
	s := runServer(t)
	stores := make([]*cacheStore, n)
	for i := range stores {
		stores[i] = cacheStoreOn(t, s.ClientURL(), 1)
	}

	return stores
}

// cacheStoreOn returns a store with a new connection to url.
func cacheStoreOn(t *testing.T, url string, replicas int) *cacheStore {
	t.Helper()

	return cacheStoreWith(t, url, testStore("TEST_CACHE", replicas), testStore("LOCKS_TEST_CACHE", replicas))
}

func cacheStoreWith(t *testing.T, url string, cfg, locks jetstream.StreamConfig) *cacheStore {
	t.Helper()
	nc := connect(t, url)

	return newCacheStore(&conn{connect: func() (*nats.Conn, error) { return nc, nil }}, "", cfg, locks)
}

func get(t *testing.T, s *cacheStore, key string) string {
	t.Helper()
	value, err := s.Get(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}

	return string(value)
}

// The server counts TTLs in whole seconds, and Laravel's lifetimes don't.
func TestCachedValuesExpireToTheMillisecond(t *testing.T) {
	s := cacheStores(t, 1)[0]
	if err := s.Put(t.Context(), "k", []byte(`"v"`), 300*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if got := get(t, s, "k"); got != `"v"` {
		t.Fatalf("Get right after Put returned %q, want \"v\"", got)
	}
	time.Sleep(400 * time.Millisecond)
	if got := get(t, s, "k"); got != "" {
		t.Errorf("Get after the value's 300ms returned %q, want nothing", got)
	}
	if ok, err := s.CompareAndSwap(t.Context(), "k", nil, []byte("1"), time.Minute); err != nil || !ok {
		t.Errorf("Add on an expired key returned %v, %v, want true", ok, err)
	}
}

// The server removes an expired value itself, rounded up to whole
// seconds, so expired keys don't pile up and none vanish early.
func TestTheServerRemovesExpiredValues(t *testing.T) {
	s := cacheStores(t, 1)[0]
	if err := s.Put(t.Context(), "k", []byte("1"), 1500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1250 * time.Millisecond)
	if got := get(t, s, "k"); got != "1" {
		t.Fatalf("Get 1.25s into a 1.5s lifetime returned %q, want 1: the server removed the value early", got)
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		_, err := s.values.stream.GetLastMsgForSubject(t.Context(), s.value("k"))
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the server still keeps the value 6s after it expired: %v", err)
		}
	}
}

func TestIncrementKeepsTheExpiry(t *testing.T) {
	s := cacheStores(t, 1)[0]
	ctx := t.Context()
	if err := s.Put(ctx, "n", []byte("5"), 700*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if n, ok, err := s.Increment(ctx, "n", -2); n != 3 || !ok || err != nil {
		t.Fatalf("Increment(-2) of 5 returned %d, %v, %v, want 3, true", n, ok, err)
	}
	time.Sleep(500 * time.Millisecond)
	if got := get(t, s, "n"); got != "" {
		t.Errorf("Get after the first Put's lifetime returned %q, want nothing: Increment extended the expiry", got)
	}

	if n, ok, err := s.Increment(ctx, "missing", 1); n != 0 || ok || err != nil {
		t.Errorf("Increment of a missing key returned %d, %v, %v, want 0, false, nil", n, ok, err)
	}
	if err := s.Put(ctx, "word", []byte(`"five"`), time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Increment(ctx, "word", 1); !errors.Is(err, cache.ErrNotInteger) {
		t.Errorf("Increment of a string returned %v, want cache.ErrNotInteger", err)
	}
}

// Processes that increment one counter at once must not lose an increment.
func TestIncrementsFromManyProcessesAddUp(t *testing.T) {
	stores := cacheStores(t, 4)
	if err := stores[0].Put(t.Context(), "hits", []byte("0"), time.Minute); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			for range 10 {
				if _, _, err := stores[i%len(stores)].Increment(t.Context(), "hits", 1); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if got := get(t, stores[0], "hits"); got != "200" {
		t.Errorf("200 increments from 4 processes left %s", got)
	}
}

func TestOnlyOneAddWinsARace(t *testing.T) {
	stores := cacheStores(t, 4)
	var won atomic.Int32
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			ok, err := stores[i%len(stores)].CompareAndSwap(t.Context(), "first", nil, []byte(strconv.Itoa(i)), time.Minute)
			if err != nil {
				t.Error(err)
			}
			if ok {
				won.Add(1)
			}
		})
	}
	wg.Wait()
	if won.Load() != 1 {
		t.Errorf("%d of 20 Adds succeeded, want 1", won.Load())
	}
}

func TestCompareAndSwap(t *testing.T) {
	s := cacheStores(t, 1)[0]
	ctx := t.Context()
	swap := func(key, old, value string) bool {
		t.Helper()
		var o []byte
		if old != "" {
			o = []byte(old)
		}
		ok, err := s.CompareAndSwap(ctx, key, o, []byte(value), time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if swap("k", "a", "b") {
		t.Error("CompareAndSwap from a value on a missing key succeeded")
	}
	if !swap("k", "", "a") {
		t.Error("Add on a missing key failed")
	}
	if swap("k", "", "b") {
		t.Error("Add on an existing key succeeded")
	}
	if swap("k", "x", "b") {
		t.Error("CompareAndSwap from the wrong value succeeded")
	}
	if !swap("k", "a", "b") || get(t, s, "k") != "b" {
		t.Error("CompareAndSwap from the current value didn't store the new one")
	}
	if err := s.Forget(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if get(t, s, "k") != "" || !swap("k", "", "c") {
		t.Error("a forgotten key still has a value")
	}
}

func TestLocksBelongToTheirOwner(t *testing.T) {
	s := cacheStores(t, 1)[0]
	ctx := t.Context()
	acquire := func(owner string, ttl time.Duration) bool {
		t.Helper()
		ok, err := s.AcquireLock(ctx, "report", owner, ttl)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	release := func(owner string) bool {
		t.Helper()
		ok, err := s.ReleaseLock(ctx, "report", owner)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	owner := func() string {
		t.Helper()
		o, err := s.LockOwner(ctx, "report")
		if err != nil {
			t.Fatal(err)
		}
		return o
	}

	if !acquire("a", 300*time.Millisecond) || acquire("b", time.Minute) {
		t.Fatal("a and b both hold the lock, or a doesn't")
	}
	if release("b") || owner() != "a" {
		t.Fatal("b released a's lock")
	}
	if !acquire("a", 600*time.Millisecond) {
		t.Fatal("a couldn't extend its own lock")
	}
	time.Sleep(400 * time.Millisecond)
	if owner() != "a" || acquire("b", time.Minute) {
		t.Fatal("a's lock expired by its first lifetime, not the extended one")
	}
	time.Sleep(300 * time.Millisecond)
	if owner() != "" || !acquire("b", time.Minute) {
		t.Fatal("b couldn't take the lock once a's expired")
	}
	if release("a") {
		t.Error("a released the lock b took after a's expired")
	}
	if !release("b") || owner() != "" {
		t.Error("b couldn't release its lock")
	}
	if !acquire("c", time.Minute) || !release("") || owner() != "" {
		t.Error("an empty owner didn't release c's lock")
	}
	if release("") {
		t.Error("releasing a free lock reported that it released one")
	}
}

func TestOnlyOneProcessTakesALock(t *testing.T) {
	stores := cacheStores(t, 4)
	var won atomic.Int32
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			ok, err := stores[i%len(stores)].AcquireLock(t.Context(), "elect", fmt.Sprint("owner", i), time.Minute)
			if err != nil {
				t.Error(err)
			}
			if ok {
				won.Add(1)
			}
		})
	}
	wg.Wait()
	if won.Load() != 1 {
		t.Errorf("%d of 20 owners took the lock, want 1", won.Load())
	}
}

// loseMessage returns the URL of a proxy to the server at target. After arm,
// the proxy loses the next client message that contains match, or lets it
// through and loses the replies of the next 200 milliseconds.
func loseMessage(t *testing.T, target string) (url string, arm func(match string, reply bool) <-chan struct{}) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	type loss struct {
		match   []byte
		reply   bool
		matched chan struct{}
	}
	var next atomic.Pointer[loss]
	var deafUntil atomic.Int64
	go func() {
		client, err := l.Accept()
		if err != nil {
			return
		}
		defer client.Close()
		server, err := net.Dial("tcp", target)
		if err != nil {
			return
		}
		go func() {
			defer server.Close()
			_, _ = io.Copy(writerFunc(func(p []byte) (int, error) {
				if lose := next.Load(); lose != nil && bytes.Contains(p, lose.match) {
					next.Store(nil)
					close(lose.matched)
					if !lose.reply {
						return len(p), nil
					}
					deafUntil.Store(time.Now().Add(200 * time.Millisecond).UnixNano())
				}
				return server.Write(p)
			}), client)
		}()
		_, _ = io.Copy(writerFunc(func(p []byte) (int, error) {
			if time.Now().UnixNano() < deafUntil.Load() {
				return len(p), nil
			}
			return client.Write(p)
		}), server)
	}()

	return "nats://" + l.Addr().String(), func(match string, reply bool) <-chan struct{} {
		matched := make(chan struct{})
		next.Store(&loss{[]byte(match), reply, matched})
		return matched
	}
}

func TestForceReleaseKeepsTheNextOwnersLockAfterALostRead(t *testing.T) {
	t.Parallel()
	server := runServer(t)
	url, arm := loseMessage(t, server.Addr().String())
	s := cacheStoreOn(t, url, 1)
	other := cacheStoreOn(t, server.ClientURL(), 1)
	ctx := t.Context()
	if ok, err := s.AcquireLock(ctx, "report", "a", time.Hour); !ok || err != nil {
		t.Fatalf("first acquisition: %v, %v", ok, err)
	}
	lost := arm("STREAM.MSG.GET.KV_LOCKS_TEST_CACHE", false)
	done := make(chan error, 1)
	go func() {
		_, err := s.ReleaseLock(ctx, "report", "")
		done <- err
	}()
	select {
	case <-lost:
	case err := <-done:
		t.Fatalf("force release finished before the proxy dropped the read: %v", err)
	}
	if ok, err := other.ReleaseLock(ctx, "report", "a"); !ok || err != nil {
		t.Fatalf("first release: %v, %v", ok, err)
	}
	if ok, err := other.AcquireLock(ctx, "report", "b", time.Hour); !ok || err != nil {
		t.Fatalf("second acquisition: %v, %v", ok, err)
	}
	if err := <-done; err == nil {
		t.Error("force release did not report the lost read")
	}
	if owner, err := other.LockOwner(ctx, "report"); owner != "b" || err != nil {
		t.Errorf("after force release the lock belongs to %q, %v, want b", owner, err)
	}
}

func TestALostMessageLeavesNoLockBehind(t *testing.T) {
	const write, purge = "HPUB $KV.LOCKS_TEST_CACHE.", "STREAM.PURGE.KV_LOCKS_TEST_CACHE"
	for name, test := range map[string]struct {
		match    string
		reply    bool
		acquired bool
	}{
		"the write of a lock":       {write, false, false},
		"the reply to that write":   {write, true, false},
		"the request to release":    {purge, false, true},
		"the reply to that request": {purge, true, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url, arm := loseMessage(t, runServer(t).Addr().String())
			s := cacheStoreOn(t, url, 1)
			ctx := t.Context()
			if _, err := s.LockOwner(ctx, "report"); err != nil {
				t.Fatal(err)
			}

			arm(test.match, test.reply)
			ok, err := s.AcquireLock(ctx, "report", "a", time.Hour)
			if ok != test.acquired || ok != (err == nil) {
				t.Fatalf("AcquireLock returned %v, %v, want %v", ok, err, test.acquired)
			}
			if ok {
				if released, err := s.ReleaseLock(ctx, "report", "a"); !released || err != nil {
					t.Errorf("ReleaseLock returned %v, %v, want true", released, err)
				}
			}
			if ok, err := s.AcquireLock(ctx, "report", "b", time.Hour); !ok || err != nil {
				t.Errorf("the next owner got %v, %v, want the lock", ok, err)
			}
		})
	}
}

func TestAFailedRenewalKeepsTheLock(t *testing.T) {
	t.Parallel()
	url, arm := loseMessage(t, runServer(t).Addr().String())
	s := cacheStoreOn(t, url, 1)
	if ok, err := s.AcquireLock(t.Context(), "report", "a", time.Hour); !ok || err != nil {
		t.Fatalf("AcquireLock returned %v, %v", ok, err)
	}
	arm("HPUB $KV.LOCKS_TEST_CACHE.", false)
	if _, err := s.AcquireLock(t.Context(), "report", "a", time.Hour); err == nil {
		t.Fatal("the renewal didn't fail")
	}
	if owner, err := s.LockOwner(t.Context(), "report"); owner != "a" || err != nil {
		t.Errorf("after a failed renewal the lock belongs to %q, %v, want a", owner, err)
	}
}

// cache:clear must not release the scheduler's locks.
func TestFlushKeepsLocks(t *testing.T) {
	cfg := testStore("TEST_CACHE", 1)
	cfg.Discard, cfg.MaxMsgs = jetstream.DiscardOld, 1
	s := cacheStoreWith(t, runServer(t).ClientURL(), cfg, testStore("LOCKS_TEST_CACHE", 1))
	ctx := t.Context()
	if err := s.Put(ctx, "k", []byte("1"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquireLock(ctx, "k", "a", time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, "next", []byte("2"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if get(t, s, "k") != "" || get(t, s, "next") != "2" {
		t.Fatal("the cache did not evict only its oldest value")
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got := get(t, s, "next"); got != "" {
		t.Errorf("Get after Flush returned %q, want nothing", got)
	}
	if owner, err := s.LockOwner(ctx, "k"); owner != "a" || err != nil {
		t.Errorf("LockOwner after Flush returned %q, %v, want a", owner, err)
	}
}

// Keys hold any bytes and any length, and NATS subjects don't.
func TestKeysThatEscapeAlikeStayApart(t *testing.T) {
	s := cacheStores(t, 1)[0]
	long := strings.Repeat(":", 2000)
	keys := []string{"", ".", "a.b", ".a.b", "a.b.", "a..b", "a.*.b", "a.>", strings.Repeat("a.", 250) + "a", "a=2Eb", "a_2Eb", "a:b", "a b", "a>*", "naïve", "laravel_cache_framework/schedule-ab:123", long, long + "x"}
	for i, key := range keys {
		if err := s.Put(t.Context(), key, []byte(strconv.Itoa(i)), time.Minute); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
	}
	for i, key := range keys {
		if got := get(t, s, key); got != strconv.Itoa(i) {
			t.Errorf("Get(%q) returned %q, want %d", key, got, i)
		}
	}
}

func TestFrameworkKeysStayApartFromApplicationKeys(t *testing.T) {
	s := runServer(t)
	env := map[string]string{"NATS_URL": s.ClientURL(), "CACHE_STORE": "nats", "CACHE_PREFIX": "pizza."}
	ctx := laraveltest.New(t, laravel.Options{Packages: []laravel.Package{Install()}}, laraveltest.Env(env)).Context()
	keys := map[string]string{
		"framework/schedule-abc:overlap":   "=schedule.abc.overlap",
		"framework/schedule-abc:123":       "=schedule.abc.123",
		"framework/command:11:finish:test": "=command.11.finish.test",
		"laravel:flexible:lock:orders.1":   "=laravel.flexible.lock.orders.1",
		"laravel:flexible:lock:orders:1":   "=laravel.flexible.lock.orders=3A1",
		"=schedule.abc.overlap":            "=3Dschedule.abc.overlap",
		"laravel:unique:4:Cook:42":         "=laravel.unique.4.Cook.42",
		"laravel.unique.4.Cook.42":         "laravel.unique.4.Cook.42",
		"=laravel.unique.4.Cook.42":        "=3Dlaravel.unique.4.Cook.42",
		"laravel:unique:4:Cook:":           "=laravel.unique.4.Cook.=",
		"laravel:debounce:a.b:*":           "=laravel.debounce.a=2Eb.=2A",
		"laravel:debounce:a:b:*":           "=laravel.debounce.a.b.=2A",
	}
	for name := range keys {
		if ok, err := cache.Lock(name, time.Minute).Acquire(ctx); !ok || err != nil {
			t.Fatalf("Lock(%q).Acquire returned %v, %v", name, ok, err)
		}
	}
	js := openJetStream(t, connect(t, s.ClientURL()))
	locks, err := js.KeyValue(ctx, "LARAVEL_LOCKS")
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range keys {
		if _, err := locks.Get(ctx, "pizza."+want); err != nil {
			t.Errorf("lock %q missing at pizza.%s: %v", name, want, err)
		}
	}
}

func TestAWildcardFindsTheLocksOfOneOrder(t *testing.T) {
	s := cacheStores(t, 1)[0]
	c := cache.New(s, "pizza.")
	for _, name := range []string{"claim.orders.1.kitchen", "claim.orders.1.driver", "claim.orders.2.kitchen"} {
		if ok, err := c.Lock(name, time.Minute).Acquire(t.Context()); !ok || err != nil {
			t.Fatalf("Lock(%q).Acquire returned %v, %v", name, ok, err)
		}
	}
	info, err := s.locks.stream.Info(t.Context(), jetstream.WithSubjectFilter(s.locks.key("pizza.claim.orders.1.*")))
	if err != nil {
		t.Fatal(err)
	}
	if found := info.State.Subjects; len(found) != 2 {
		t.Errorf("found %v, want the two locks of order 1", found)
	}
}

// A replicated bucket reports a conflicting write with another error code.
func TestTheCacheWorksAcrossAClusterWithReplicas(t *testing.T) {
	nodes := runCluster(t)
	stores := make([]*cacheStore, len(nodes))
	for i, node := range nodes {
		stores[i] = cacheStoreOn(t, node.ClientURL(), 3)
	}
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(250 * time.Millisecond) {
		_, _, err := stores[0].values.ready(t.Context())
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
	if replicas := stores[0].values.stream.CachedInfo().Config.Replicas; replicas != 3 {
		t.Fatalf("the bucket has %d replicas, want 3", replicas)
	}

	if err := stores[0].Put(t.Context(), "hits", []byte("0"), time.Minute); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			for range 10 {
				if _, _, err := stores[i%len(stores)].Increment(t.Context(), "hits", 1); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if got := get(t, stores[1], "hits"); got != "120" {
		t.Errorf("120 increments through 3 servers left %s", got)
	}

	for i := range 50 {
		owner := fmt.Sprint("owner", i)
		if ok, err := stores[i%3].AcquireLock(t.Context(), "elect", owner, time.Minute); err != nil || !ok {
			t.Fatalf("AcquireLock returned %v, %v", ok, err)
		}
		if got, err := stores[(i+1)%3].LockOwner(t.Context(), "elect"); got != owner || err != nil {
			t.Fatalf("LockOwner through another server returned %q, %v right after %s took the lock", got, err, owner)
		}
		if ok, err := stores[(i+2)%3].ReleaseLock(t.Context(), "elect", owner); err != nil || !ok {
			t.Fatalf("ReleaseLock through a third server returned %v, %v", ok, err)
		}
	}
}

// Two processes of an app whose queue isn't NATS share values and locks.
func TestTheCacheStoreWorksWithoutTheNATSQueue(t *testing.T) {
	s := runServer(t)
	env := map[string]string{"NATS_URL": s.ClientURL(), "CACHE_STORE": "nats"}
	web := laraveltest.New(t, laravel.Options{Packages: []laravel.Package{Install()}}, laraveltest.Env(env)).Context()
	worker := laraveltest.New(t, laravel.Options{Packages: []laravel.Package{Install()}}, laraveltest.Env(env)).Context()

	if err := cache.Put(web, "user:42:name", "Taylor", time.Minute); err != nil {
		t.Fatal(err)
	}
	if name, ok, err := cache.Get[string](worker, "user:42:name"); name != "Taylor" || !ok || err != nil {
		t.Errorf("the worker read %q, %v, %v, want the web server's Taylor", name, ok, err)
	}
	for _, ctx := range []context.Context{web, worker} {
		if _, err := cache.IncrementOrAdd(ctx, "hits", 1, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	if hits, _, err := cache.Get[int](web, "hits"); hits != 2 || err != nil {
		t.Errorf("two processes counted %d hits, %v, want 2", hits, err)
	}

	lock := cache.Lock("reports", time.Minute)
	if ok, err := lock.Acquire(web); !ok || err != nil {
		t.Fatalf("the web server couldn't take the lock: %v", err)
	}
	if ok, err := cache.Lock("reports", time.Minute).Acquire(worker); ok || err != nil {
		t.Errorf("the worker took the lock the web server holds (%v)", err)
	}
	if ok, err := cache.RestoreLock("reports", lock.Owner()).Release(worker); !ok || err != nil {
		t.Errorf("the worker couldn't release the lock with its owner's token: %v", err)
	}
	if ok, err := cache.Lock("reports", time.Minute).Acquire(worker); !ok || err != nil {
		t.Errorf("the worker couldn't take the released lock: %v", err)
	}

	js := openJetStream(t, connect(t, s.ClientURL()))
	if _, err := js.Stream(t.Context(), "LARAVEL_QUEUES"); !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Errorf("the cache created the queue's stream: %v", err)
	}
}

// cachePermissions are the permissions that docs/production.md lists for the cache.
var cachePermissions = []string{
	"$KV.LARAVEL_CACHE.>", "$JS.API.STREAM.*.KV_LARAVEL_CACHE", "$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE",
	"$KV.LARAVEL_LOCKS.>", "$JS.API.STREAM.*.KV_LARAVEL_LOCKS", "$JS.API.STREAM.MSG.GET.KV_LARAVEL_LOCKS",
}

func TestTheCacheNeedsOnlyTheDocumentedPermissions(t *testing.T) {
	run := func(publish []string) error {
		s := runServer(t, func(o *server.Options) {
			o.Users = []*server.User{{Username: "laravel", Password: "secret", Permissions: &server.Permissions{
				Publish:   &server.SubjectPermission{Allow: publish},
				Subscribe: &server.SubjectPermission{Allow: []string{"_INBOX.>"}},
			}}}
		})
		ctx := laraveltest.New(t, laravel.Options{Packages: []laravel.Package{Install()}}, laraveltest.Env(map[string]string{
			"NATS_URL": s.ClientURL(), "NATS_USER": "laravel", "NATS_PASSWORD": "secret", "CACHE_STORE": "nats",
		})).Context()
		if err := cache.Put(ctx, "k", 1, time.Minute); err != nil {
			return err
		}
		if _, _, err := cache.Get[int](ctx, "k"); err != nil {
			return err
		}
		if _, err := cache.IncrementOrAdd(ctx, "k", 1, time.Minute); err != nil {
			return err
		}
		if _, err := cache.Lock("l", time.Minute).Run(ctx, func(context.Context) error { return nil }); err != nil {
			return err
		}
		if err := cache.Forget(ctx, "k"); err != nil {
			return err
		}

		return cache.Flush(ctx)
	}
	if err := run(cachePermissions); err != nil {
		t.Errorf("the cache failed with the documented permissions: %v", err)
	}
	if err := run(cachePermissions[:2]); err == nil {
		t.Error("the cache read values without $JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE, so the test doesn't check permissions")
	}
}

// Each start applies the store's configuration, so removing a limit from
// it removes the limit from the bucket.
func TestTheStoreAppliesItsConfigurationToAnExistingBucket(t *testing.T) {
	srv := runServer(t)
	js := openJetStream(t, connect(t, srv.ClientURL()))
	if _, err := js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{
		Bucket: "TEST_CACHE", History: 5, MaxBytes: 1 << 30, MaxValueSize: 4096,
	}); err != nil {
		t.Fatal(err)
	}
	limited := testStore("TEST_CACHE", 0)
	limited.MaxBytes = 1 << 20
	for _, want := range []jetstream.StreamConfig{limited, testStore("TEST_CACHE", 0)} {
		wantBytes := want.MaxBytes
		if wantBytes == 0 {
			wantBytes = -1
		}
		s := cacheStoreWith(t, srv.ClientURL(), want, testStore("LOCKS_TEST_CACHE", 0))
		if err := s.Put(t.Context(), "k", []byte("1"), time.Minute); err != nil {
			t.Fatal(err)
		}
		if got := get(t, s, "k"); got != "1" {
			t.Errorf("Get on the existing bucket returned %q, want 1", got)
		}
		cfg := s.values.stream.CachedInfo().Config
		if cfg.MaxBytes != wantBytes || cfg.MaxMsgSize != -1 || cfg.MaxMsgsPerSubject != 1 ||
			cfg.Discard != jetstream.DiscardNew || !cfg.AllowMsgTTL || cfg.AllowDirect {
			t.Errorf("the bucket has max bytes %d, max value %d, history %d, discard %v, AllowMsgTTL %v, and AllowDirect %v, want max bytes %d with the store's defaults",
				cfg.MaxBytes, cfg.MaxMsgSize, cfg.MaxMsgsPerSubject, cfg.Discard, cfg.AllowMsgTTL, cfg.AllowDirect, wantBytes)
		}
	}
}

func TestFullBucketsKeepLocksAndAllowRelease(t *testing.T) {
	for name, url := range map[string]func() string{
		"one server":     func() string { return runServer(t).ClientURL() },
		"three replicas": func() string { return runCluster(t)[0].ClientURL() },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testStore("TEST_CACHE", 0)
			cfg.MaxBytes = 4096
			cfg.AllowRollup = false
			if name == "three replicas" {
				cfg.Replicas = 3
			}
			locks := testStore("LOCKS_TEST_CACHE", cfg.Replicas)
			locks.MaxMsgs = 1
			s := cacheStoreWith(t, url(), cfg, locks)
			ctx := t.Context()
			var err error
			for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
				if _, _, err = s.values.ready(ctx); err == nil {
					break
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			var full error
			for i := 0; i < 1000 && full == nil; i++ {
				full = s.Put(ctx, fmt.Sprint("k", i), []byte("0123456789"), time.Minute)
			}
			if apiErr, ok := errors.AsType[*jetstream.APIError](full); !ok || apiErr.ErrorCode != jetstream.ErrorCode(server.JSStreamStoreFailedF) ||
				!strings.Contains(apiErr.Description, "maximum bytes exceeded") {
				t.Fatalf("filling a 4 KB bucket returned %v, want the server's maximum bytes error", full)
			}
			if ok, err := s.AcquireLock(ctx, "lock", "a", time.Minute); !ok || err != nil {
				t.Fatalf("AcquireLock with a full cache returned %v, %v", ok, err)
			}
			if history := s.locks.stream.CachedInfo().Config.MaxMsgsPerSubject; history != 1 {
				t.Errorf("the lock bucket keeps %d revisions per key, want 1", history)
			}
			if ok, err := s.AcquireLock(ctx, "another", "b", time.Minute); ok || err == nil {
				t.Fatalf("the full lock bucket accepted another lock: %v, %v", ok, err)
			}
			if owner, err := s.LockOwner(ctx, "lock"); owner != "a" || err != nil {
				t.Errorf("the full bucket's lock is held by %q, %v, want a", owner, err)
			}
			if ok, err := s.AcquireLock(ctx, "lock", "b", time.Minute); ok {
				t.Errorf("a second owner took the lock of a full bucket: %v", err)
			}
			if name == "one server" {
				if err := s.Put(ctx, "k0", []byte("9876543210"), time.Minute); err != nil {
					t.Errorf("replacing a key with a value of the same size in a full bucket returned %v", err)
				}
				if got := get(t, s, "k0"); got != "9876543210" {
					t.Errorf("Get returned %q after the replacement", got)
				}
			}
			if err := s.Forget(ctx, "k0"); err != nil {
				t.Fatal(err)
			}
			if get(t, s, "k0") != "" || get(t, s, "k1") != "0123456789" {
				t.Error("Forget did not remove just k0 from the full bucket")
			}
			if err := s.Put(ctx, "k0", []byte("0123456789"), time.Minute); err != nil {
				t.Fatal(err)
			}
			var released atomic.Int32
			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() {
					ok, err := s.ReleaseLock(ctx, "lock", "a")
					if err != nil {
						t.Error(err)
					}
					if ok {
						released.Add(1)
					}
				})
			}
			wg.Wait()
			if released.Load() != 1 {
				t.Errorf("%d calls released the same lock, want 1", released.Load())
			}
		})
	}
}

// On a bucket that kept history, an older revision could reappear after expiry.
func TestRemovedKeysStayGoneOnABucketWithHistory(t *testing.T) {
	srv := runServer(t)
	js := openJetStream(t, connect(t, srv.ClientURL()))
	if _, err := js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{Bucket: "TEST_CACHE", History: 5}); err != nil {
		t.Fatal(err)
	}
	s := cacheStoreOn(t, srv.ClientURL(), 1)
	ctx := t.Context()
	for _, key := range []string{"forgotten", "replaced"} {
		if err := s.Put(ctx, key, []byte("old"), time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Forget(ctx, "forgotten"); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, "replaced", []byte("new"), time.Second); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.AcquireLock(ctx, "lock", "a", time.Hour); !ok || err != nil {
		t.Fatalf("AcquireLock returned %v, %v", ok, err)
	}
	if ok, err := s.ReleaseLock(ctx, "lock", "a"); !ok || err != nil {
		t.Fatalf("ReleaseLock returned %v, %v", ok, err)
	}

	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		for _, key := range []string{"forgotten", "replaced"} {
			if got := get(t, s, key); got == "old" {
				t.Fatalf("the old value of %s came back", key)
			}
		}
		if owner, err := s.LockOwner(ctx, "lock"); owner != "" || err != nil {
			t.Fatalf("the released lock is held by %q again (%v)", owner, err)
		}
	}
	if ok, err := s.AcquireLock(ctx, "lock", "b", time.Minute); !ok || err != nil {
		t.Errorf("a new owner couldn't take the released lock: %v, %v", ok, err)
	}
}

func TestTheStoreSetsUpADeletedBucketAgain(t *testing.T) {
	s := cacheStores(t, 1)[0]
	ctx := t.Context()
	if err := s.Put(ctx, "k", []byte("1"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := s.values.js.DeleteStream(ctx, "KV_TEST_CACHE"); err != nil {
		t.Fatal(err)
	}
	// The first call after the delete fails, and finds the bucket gone.
	_, _ = s.Get(ctx, "k")
	if err := s.Put(ctx, "k", []byte("2"), time.Minute); err != nil {
		t.Fatalf("Put after the bucket was deleted returned %v, want the store to set it up again", err)
	}
	if got := get(t, s, "k"); got != "2" {
		t.Errorf("Get returned %q, want 2", got)
	}
}

func TestExpiredKeysStayGoneWhenTheServerLeavesMarkers(t *testing.T) {
	url := runServer(t).ClientURL()
	values, locks := testStore("TEST_CACHE", 1), testStore("LOCKS_TEST_CACHE", 1)
	values.SubjectDeleteMarkerTTL, locks.SubjectDeleteMarkerTTL = time.Minute, time.Minute
	s := cacheStoreWith(t, url, values, locks)
	ctx := t.Context()
	if err := s.Put(ctx, "k", []byte("1"), time.Second); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.AcquireLock(ctx, "report", "first", time.Second); !ok || err != nil {
		t.Fatalf("AcquireLock returned %v, %v", ok, err)
	}
	for _, key := range []struct {
		bucket  *bucket
		subject string
	}{{s.values, s.value("k")}, {s.locks, s.lock("report")}} {
		waitFor(t, func() bool {
			msg, err := key.bucket.stream.GetLastMsgForSubject(ctx, key.subject)
			return err == nil && msg.Header.Get(jetstream.MarkerReasonHeader) != ""
		})
	}

	if value, err := s.Get(ctx, "k"); value != nil || err != nil {
		t.Errorf("Get returned %q, %v for an expired key, want nil", value, err)
	}
	if ok, err := s.CompareAndSwap(ctx, "k", nil, []byte("2"), time.Minute); !ok || err != nil {
		t.Errorf("adding an expired key returned %v, %v, want true", ok, err)
	}
	if ok, err := s.AcquireLock(ctx, "report", "second", time.Minute); !ok || err != nil {
		t.Errorf("AcquireLock on an expired lock returned %v, %v, want true", ok, err)
	}
}
