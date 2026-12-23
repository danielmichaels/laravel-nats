package laravelnats

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"

	laravel "go.laravel.com"
	"go.laravel.com/queue"
)

// The application connects to a leaf node with its own JetStream, so a
// request that ignores the domain reaches the leaf's server instead.
func TestEveryFeatureUsesTheJetStreamDomain(t *testing.T) {
	var hubOptions *server.Options
	hub := runServer(t, func(o *server.Options) {
		hubOptions = o
		o.ServerName, o.JetStreamDomain = "hub", "hub"
		o.LeafNode.Host, o.LeafNode.Port = "127.0.0.1", -1
	})
	leaf := runServer(t, func(o *server.Options) {
		o.ServerName, o.JetStreamDomain = "leaf", "leaf"
		o.LeafNode.ReconnectInterval = 50 * time.Millisecond
		o.LeafNode.Remotes = []*server.RemoteLeafOpts{{URLs: []*url.URL{{Scheme: "nats-leaf", Host: fmt.Sprintf("127.0.0.1:%d", hubOptions.LeafNode.Port)}}}}
	})
	waitFor(t, func() bool { return leaf.NumLeafNodes() == 1 && hub.NumLeafNodes() == 1 })

	for name, env := range map[string]map[string]string{
		"domain": {"NATS_JETSTREAM_DOMAIN": "hub"},
		"prefix": {"NATS_JETSTREAM_API_PREFIX": "$JS.hub.API."},
	} {
		t.Run(name, func(t *testing.T) {
			env["NATS_URL"] = leaf.ClientURL()
			client := newApp(t, env, publishInTests, eventSubjects("payments.>"))
			ctx := client.Context()
			check := func(what string, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("%s: %v", what, err)
				}
			}

			assertWorkerRuns(t, client)
			_, err := queue.Dispatch(ctx, recordJob{Key: name})
			check("dispatch", err)
			if n, err := queue.From(ctx).Clear(ctx, "nats", ""); n != 1 || err != nil {
				t.Errorf("cleared %d jobs, %v, want 1", n, err)
			}

			var got atomic.Int64
			stop := listen(t, leaf, client, Subscribe("payments.received", func(_ context.Context, o order) error { got.Add(int64(o.N)); return nil }).Durable(name))
			before := got.Load()
			check("publish", PublishDurable(ctx, "payments.received", order{N: 1}))
			waitFor(t, func() bool { return got.Load() > before })
			check("listen", stop())
			if seq, err := LastSequence(ctx, "payments.received"); seq == 0 || err != nil {
				t.Errorf("the last sequence is %d, %v", seq, err)
			}

			js, err := JetStream(ctx)
			check("jetstream", err)
			_, err = js.Stream(ctx, "LARAVEL_EVENTS")
			check("read the events stream", err)

			c := laravel.ServicesOf[*conn](ctx)
			store := newCacheStore(c, "LARAVEL_CACHE", "LARAVEL_LOCKS", "", storeStream("LARAVEL_CACHE", 0), storeStream("LARAVEL_LOCKS", 0))
			check("cache put", store.Put(ctx, name, []byte("1"), time.Minute))
			if v, err := store.Get(ctx, name); string(v) != "1" || err != nil {
				t.Errorf("the cache returned %q, %v", v, err)
			}
			if ok, err := store.AcquireLock(ctx, name, "me", time.Minute); !ok || err != nil {
				t.Errorf("acquired the lock: %v, %v", ok, err)
			}
			if ok, err := store.ReleaseLock(ctx, name, "me"); !ok || err != nil {
				t.Errorf("released the lock: %v, %v", ok, err)
			}
			check("cache flush", store.Flush(ctx))
			features := newFeatureStore(c, "LARAVEL_FEATURES", storeStream("LARAVEL_FEATURES", 0))
			check("feature", features.Set(ctx, name, "user", []byte("true")))
			if names, err := features.Names(ctx); !slices.Contains(names, name) || err != nil {
				t.Errorf("the features are %q, %v", names, err)
			}
		})
	}

	for s, want := range map[*server.Server]int{hub: 6, leaf: 0} {
		js, err := jetstream.New(connect(t, s))
		if err != nil {
			t.Fatal(err)
		}
		info, err := js.AccountInfo(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if info.Streams != want {
			t.Errorf("%s has %d streams, want %d", s.Name(), info.Streams, want)
		}
	}
}

func TestTheJetStreamDomainAndPrefixAreChecked(t *testing.T) {
	if prefix, err := (Config{JetStreamAPIPrefix: "$JS.API."}).apiPrefix(); prefix != "" || err != nil {
		t.Errorf("the default prefix became %q, %v, want none", prefix, err)
	}
	for _, cfg := range []Config{
		{JetStreamDomain: "hub", JetStreamAPIPrefix: "$JS.hub.API"},
		{JetStreamDomain: "a.b"},
		{JetStreamAPIPrefix: "js.*"},
	} {
		if _, err := cfg.apiPrefix(); err == nil {
			t.Errorf("domain %q with prefix %q is allowed, want an error", cfg.JetStreamDomain, cfg.JetStreamAPIPrefix)
		}
	}
}
