package laravelnats

import (
	"slices"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
)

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
