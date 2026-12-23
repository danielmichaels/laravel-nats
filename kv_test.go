package laravelnats

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/feature"
	"go.laravel.com/laraveltest"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

// sessionAndFeaturePermissions are the permissions that docs/production.md lists
// for the session and feature stores.
var sessionAndFeaturePermissions = []string{
	"$KV.LARAVEL_SESSIONS.>", "$JS.API.STREAM.INFO.KV_LARAVEL_SESSIONS", "$JS.API.STREAM.CREATE.KV_LARAVEL_SESSIONS",
	"$JS.API.STREAM.UPDATE.KV_LARAVEL_SESSIONS", "$JS.API.STREAM.MSG.GET.KV_LARAVEL_SESSIONS",
	"$JS.API.STREAM.PURGE.KV_LARAVEL_SESSIONS",
	"$KV.LARAVEL_FEATURES.>", "$JS.API.STREAM.INFO.KV_LARAVEL_FEATURES", "$JS.API.STREAM.CREATE.KV_LARAVEL_FEATURES",
	"$JS.API.STREAM.UPDATE.KV_LARAVEL_FEATURES", "$JS.API.STREAM.MSG.GET.KV_LARAVEL_FEATURES", "$JS.API.STREAM.PURGE.KV_LARAVEL_FEATURES",
}

var newCheckout = feature.Define("new_checkout", func(context.Context, feature.Global) (bool, error) {
	return true, nil
})

func TestSessionsAndFeaturesNeedOnlyTheDocumentedPermissions(t *testing.T) {
	run := func(publish []string) error {
		s := runServer(t, func(o *server.Options) {
			o.Users = []*server.User{{Username: "laravel", Password: "secret", Permissions: &server.Permissions{
				Publish:   &server.SubjectPermission{Allow: publish},
				Subscribe: &server.SubjectPermission{Allow: []string{"_INBOX.>"}},
			}}}
		})
		client := laraveltest.New(t, laravel.Options{
			Packages: []laravel.Package{Install()},
			Features: []feature.Definition{newCheckout},
			Routes: laravel.Routes{Web: func(route *routing.Router, _ *config.Config) {
				route.Get("/visits", func(r *web.Request) *web.Response {
					visits, _ := r.Session().Value[int]("visits")
					if visits == 1 {
						r.Session().Invalidate()
					}
					r.Session().Put("visits", visits+1)
					return web.Text(strconv.Itoa(visits + 1))
				})
			}},
		}, laraveltest.Env(map[string]string{
			"NATS_URL": s.ClientURL(), "NATS_USER": "laravel", "NATS_PASSWORD": "secret",
			"SESSION_DRIVER": "nats", "FEATURE_STORE": "nats",
		}))
		for want := 1; want <= 2; want++ {
			if res := client.Get("/visits"); res.Status != 200 || res.Body != strconv.Itoa(want) {
				return fmt.Errorf("visit %d returned %d %q: %v", want, res.Status, res.Body, res.Cause)
			}
		}
		ctx := client.Context()
		if active, err := feature.Active(ctx, newCheckout); !active || err != nil {
			return fmt.Errorf("the feature is active %v: %v", active, err)
		}
		if err := feature.ForEveryone().Deactivate(ctx, newCheckout); err != nil {
			return err
		}
		if res := client.Command("feature:purge"); res.Err != nil {
			return res.Err
		}

		return nil
	}
	if err := run(sessionAndFeaturePermissions); err != nil {
		t.Errorf("the stores failed with the documented permissions: %v", err)
	}
	for _, bucket := range []string{"LARAVEL_SESSIONS", "LARAVEL_FEATURES"} {
		missing := "$JS.API.STREAM.MSG.GET.KV_" + bucket
		publish := slices.DeleteFunc(slices.Clone(sessionAndFeaturePermissions), func(p string) bool { return p == missing })
		if err := run(publish); err == nil {
			t.Errorf("the stores worked without %s, so the test doesn't check permissions", missing)
		}
	}
}

func TestBucketRejectsStreamsThatDropOrRedirectKeys(t *testing.T) {
	ctx := t.Context()
	url := runServer(t).ClientURL()
	js, err := jetstream.New(mustConnect(t, url))
	if err != nil {
		t.Fatal(err)
	}
	for _, cfg := range []jetstream.StreamConfig{
		{Retention: jetstream.InterestPolicy},
		{SubjectTransform: &jetstream.SubjectTransformConfig{Source: "$KV.TEST_CACHE.>", Destination: "other.>"}},
	} {
		cfg.Name = "KV_TEST_CACHE"
		cfg.Subjects = []string{"$KV.TEST_CACHE.>"}
		if _, err := js.CreateStream(ctx, cfg); err != nil {
			t.Fatal(err)
		}
		if err := cacheStoreOn(t, url, 1).Put(ctx, "k", []byte("v"), 0); err == nil {
			t.Errorf("accepted retention %v and transform %v", cfg.Retention, cfg.SubjectTransform)
		}
		if err := js.DeleteStream(ctx, cfg.Name); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBucketRefusesWritesToAReplacementStream(t *testing.T) {
	ctx := t.Context()
	s := featureStores(t, 1)[0]
	js, _, err := s.ready(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := js.DeleteStream(ctx, "KV_"+s.name); err != nil {
		t.Fatal(err)
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "OTHER", Subjects: []string{s.key(">")}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "beta", "user", []byte("true")); err == nil {
		t.Fatal("write to replacement stream succeeded")
	}
	info, err := stream.Info(ctx)
	if err != nil || info.State.Msgs != 0 {
		t.Fatalf("expected an empty replacement stream, got %v, %v", info, err)
	}
	if err := js.DeleteStream(ctx, "OTHER"); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "beta", "user", []byte("true")); err != nil {
		t.Fatalf("write after removing replacement stream: %v", err)
	}
}

func TestBucketSetupLeavesUnrelatedStreamsAlone(t *testing.T) {
	ctx := t.Context()
	url := runServer(t).ClientURL()
	js, err := jetstream.New(mustConnect(t, url))
	if err != nil {
		t.Fatal(err)
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "KV_TEST_CACHE", Subjects: []string{"events.>"}})
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := js.Publish(ctx, "events.order", []byte("paid")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := cacheStoreOn(t, url, 1).Get(ctx, "k"); err == nil {
		t.Error("the store accepted an unrelated stream")
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != 3 || !slices.Equal(info.Config.Subjects, []string{"events.>"}) {
		t.Errorf("bucket setup left %d messages on %v, want 3 on events.>", info.State.Msgs, info.Config.Subjects)
	}
}

// feature:purge with no names would read the keys of a shared bucket as
// features, and purge cached values and locks.
func TestStoresRefuseToShareABucket(t *testing.T) {
	start := func(env map[string]string, configure ...func(*Config)) error {
		_, err := laravel.New(laravel.Options{Config: laraveltest.Config(), Env: config.NewEnv(env), Packages: []laravel.Package{Install(configure...)}})
		return err
	}
	if err := start(map[string]string{}); err != nil {
		t.Fatalf("laravel.New with the default buckets returned %v", err)
	}
	for _, env := range []map[string]string{
		{"NATS_FEATURE_BUCKET": "LARAVEL_CACHE"},
		{"NATS_CACHE_BUCKET": "CUSTOM", "NATS_SESSION_BUCKET": "LOCKS_CUSTOM"},
		{"NATS_SESSION_BUCKET": "SHARED", "NATS_CACHE_BUCKET": "SHARED"},
		{"NATS_CACHE_BUCKET": "LARAVEL_LEASES"},
	} {
		if err := start(env); err == nil || !strings.Contains(err.Error(), "give each its own") {
			t.Errorf("laravel.New with %v returned %v, want an error about a shared bucket", env, err)
		}
	}
	for name, configure := range map[string]func(*Config){
		"cache and sessions":  func(cfg *Config) { cfg.CacheStream.Name = "KV_LARAVEL_SESSIONS" },
		"queue and sessions":  func(cfg *Config) { cfg.QueueStream.Name = "KV_LARAVEL_SESSIONS" },
		"queue and events":    func(cfg *Config) { cfg.QueueStream.Name = "LARAVEL_EVENTS" },
		"events and features": func(cfg *Config) { cfg.EventsStream.Name = "KV_LARAVEL_FEATURES" },
		"events and locks":    func(cfg *Config) { cfg.EventsStream.Name = "KV_LARAVEL_LOCKS" },
		"events and leases":   func(cfg *Config) { cfg.EventsStream.Name = "KV_LARAVEL_LEASES" },
	} {
		if err := start(nil, configure); err == nil || !strings.Contains(err.Error(), "give each its own") {
			t.Errorf("%s returned %v, want an error about a shared bucket", name, err)
		}
	}
}

// The package can't lose a lock or a job because of a setting that it would
// have to ignore, so the application doesn't start.
func TestIncompatibleStreamSettingsStopTheApp(t *testing.T) {
	for want, configure := range map[string]func(*Config){
		"LARAVEL_QUEUES needs Retention":           func(cfg *Config) { cfg.QueueStream.Retention = jetstream.InterestPolicy },
		"LARAVEL_QUEUES needs AllowMsgSchedules":   func(cfg *Config) { cfg.QueueStream.AllowMsgSchedules = false },
		"KV_LARAVEL_LEASES needs MaxAge":           func(cfg *Config) { cfg.QueueLeases.MaxAge = time.Minute },
		"KV_SHARED needs Name":                     func(cfg *Config) { cfg.QueueLeases.Name = "KV_SHARED" },
		"LARAVEL_EVENTS needs NoAck":               func(cfg *Config) { cfg.EventsStream.NoAck = true },
		"KV_LARAVEL_LOCKS needs Discard":           func(cfg *Config) { cfg.LocksStream.Discard = jetstream.DiscardOld },
		"KV_LARAVEL_LOCKS needs Retention":         func(cfg *Config) { cfg.LocksStream.Retention = jetstream.InterestPolicy },
		"KV_LARAVEL_CACHE needs MaxMsgsPerSubject": func(cfg *Config) { cfg.CacheStream.MaxMsgsPerSubject = 5 },
		"KV_LARAVEL_CACHE needs SubjectTransform": func(cfg *Config) {
			cfg.CacheStream.SubjectTransform = &jetstream.SubjectTransformConfig{Source: "$KV.LARAVEL_CACHE.>", Destination: "other.>"}
		},
		"KV_LARAVEL_SESSIONS needs AllowMsgTTL": func(cfg *Config) { cfg.SessionsStream.AllowMsgTTL = false },
		"KV_LARAVEL_FEATURES: leave Subjects":   func(cfg *Config) { cfg.FeaturesStream.Subjects = []string{"features.>"} },
		`"FEATURES" can't be the stream`:        func(cfg *Config) { cfg.FeaturesStream.Name = "FEATURES" },
	} {
		_, err := laravel.New(laravel.Options{Config: laraveltest.Config(), Env: config.NewEnv(nil), Packages: []laravel.Package{Install(configure)}})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("laravel.New returned %v, want an error with %q", err, want)
		}
	}
}

func TestReplicasReachesEveryStreamAndBucket(t *testing.T) {
	cfg := testConfig(t, func(cfg *Config) { cfg.Replicas = 3 })
	got := map[string]int{cfg.QueueLeases.Name: cfg.QueueLeases.Replicas}
	for _, s := range []jetstream.StreamConfig{cfg.QueueStream, cfg.EventsStream, cfg.CacheStream, cfg.LocksStream, cfg.SessionsStream, cfg.FeaturesStream} {
		got[s.Name] = s.Replicas
	}
	want := map[string]int{
		"LARAVEL_QUEUES": 3, "KV_LARAVEL_LEASES": 3, "LARAVEL_EVENTS": 3, "KV_LARAVEL_CACHE": 3,
		"KV_LARAVEL_LOCKS": 3, "KV_LARAVEL_SESSIONS": 3, "KV_LARAVEL_FEATURES": 3,
	}
	if !maps.Equal(got, want) {
		t.Errorf("got replicas %v, want %v", got, want)
	}
}

// racingJetStream creates a stream of its own named KV_TEST_CACHE right
// after it reports that the stream doesn't exist, as another application
// sharing the account could.
type racingJetStream struct {
	jetstream.JetStream
	raced bool
}

func (js *racingJetStream) Stream(ctx context.Context, name string) (jetstream.Stream, error) {
	if js.raced {
		return js.JetStream.Stream(ctx, name)
	}
	js.raced = true
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{"other.>"}}); err != nil {
		return nil, err
	}
	for range 2 {
		if _, err := js.Publish(ctx, "other.key", []byte("kept")); err != nil {
			return nil, err
		}
	}

	return nil, jetstream.ErrStreamNotFound
}

// A stream that another application creates between the check and the
// create is checked again, and left as it was.
func TestSetupLeavesAStreamCreatedDuringTheCheckAlone(t *testing.T) {
	ctx := t.Context()
	js, err := jetstream.New(mustConnect(t, runServer(t).ClientURL()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provision(ctx, &racingJetStream{JetStream: js}, newBucket(nil, "cache", testStore("TEST_CACHE", 0)).cfg, true); err == nil {
		t.Error("setup took over the stream that another application created")
	}
	stream, err := js.Stream(ctx, "KV_TEST_CACHE")
	if err != nil {
		t.Fatal(err)
	}
	info := stream.CachedInfo()
	if info.State.Msgs != 2 || !slices.Equal(info.Config.Subjects, []string{"other.>"}) {
		t.Errorf("the other stream has %d messages on %q, want 2 on other.>", info.State.Msgs, info.Config.Subjects)
	}
}
