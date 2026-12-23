package laravelnats

import (
	"bytes"
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go.laravel.com/feature"
)

// featureStores returns n stores on one new server, each with a connection
// of its own, as n processes would have.
func featureStores(t *testing.T, n int) []*featureStore {
	t.Helper()
	srv := runServer(t)
	stores := make([]*featureStore, n)
	for i := range stores {
		nc := mustConnect(t, srv.ClientURL())
		stores[i] = newFeatureStore(&conn{connect: func() (*nats.Conn, error) { return nc, nil }}, testStore("TEST_FEATURES", 1))
	}

	return stores
}

func TestFeatureNamesAfterDeletionBetweenPages(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	s := featureStores(t, 1)[0]
	js, stream, err := s.ready(ctx)
	if err != nil {
		t.Fatal(err)
	}
	nc := js.Conn()
	for i := range server.JSMaxSubjectDetails {
		if err := nc.Publish(s.key("first", strconv.Itoa(i)), []byte("true")); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Set(ctx, "last", "user", []byte("true")); err != nil {
		t.Fatal(err)
	}
	removed := false
	traced, err := jetstream.New(nc, jetstream.WithClientTrace(&jetstream.ClientTrace{
		RequestSent: func(_ string, data []byte) {
			if !removed && bytes.Contains(data, []byte(`"offset":`+strconv.Itoa(server.JSMaxSubjectDetails))) {
				removed = true
				if err := stream.Purge(ctx, jetstream.WithPurgeSubject(s.key("first", "0"))); err != nil {
					t.Fatal(err)
				}
			}
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	s.stream, err = traced.Stream(ctx, "KV_"+s.name)
	if err != nil {
		t.Fatal(err)
	}
	names, err := s.Names(ctx)
	if err != nil || !removed || !slices.Contains(names, "last") {
		t.Fatalf("Names returned %v, %v (deleted between pages: %t)", names, err, removed)
	}
}

func TestFeatureNamesMustFitAfterEscaping(t *testing.T) {
	s := featureStores(t, 1)[0]
	ctx := t.Context()
	name := strings.Repeat(":", 170) + "ab"
	scope := strings.Repeat("x", 600)
	if err := s.Set(ctx, name, scope, []byte("true")); err != nil {
		t.Fatal(err)
	}
	tooLong := name + "c"
	if _, err := s.Add(ctx, tooLong, scope, []byte("true")); err == nil {
		t.Error("Add accepted a 513-byte escaped name")
	}
	if err := s.Set(ctx, tooLong, scope, []byte("false")); err == nil {
		t.Error("Set accepted a 513-byte escaped name")
	}
	if err := s.Purge(ctx, name, tooLong); err == nil {
		t.Error("Purge accepted a 513-byte escaped name")
	}
	if names, err := s.Names(ctx); err != nil || !slices.Equal(names, []string{name}) {
		t.Errorf("Names returned %q, %v, want only the 512-byte name", names, err)
	}
}

// Concurrent first checks race to store a value, and all of them must get
// the value that won.
func TestOnlyOneFeatureAddWins(t *testing.T) {
	stores := featureStores(t, 4)
	results := make([][]byte, 32)
	var wg sync.WaitGroup
	for i := range results {
		wg.Go(func() {
			earlier, err := stores[i%len(stores)].Add(t.Context(), "new_api", "User|1", []byte(strconv.Itoa(i)))
			if err != nil {
				t.Error(err)
			}
			results[i] = earlier
		})
	}
	wg.Wait()

	stored, err := stores[0].Get(t.Context(), []string{"new_api"}, []string{"User|1"})
	if err != nil {
		t.Fatal(err)
	}
	winner := string(stored[feature.Pair{Feature: "new_api", Scope: "User|1"}])
	won := 0
	for i, earlier := range results {
		switch {
		case earlier == nil:
			won++
			if winner != strconv.Itoa(i) {
				t.Errorf("Add %d stored its value, but the store holds %q", i, winner)
			}
		case string(earlier) != winner:
			t.Errorf("Add %d returned %q, want the stored %q", i, earlier, winner)
		}
	}
	if won != 1 {
		t.Errorf("%d Adds stored their value, want 1", won)
	}
}

// UpdateAll, Purge, and Names scan keys, and must reach only the stored
// values of the features they name.
func TestFeatureScansReachOnlyStoredValues(t *testing.T) {
	s := featureStores(t, 1)[0]
	ctx := t.Context()
	values := []struct{ feature, scope, value string }{
		{"new.api", "User|1", "true"},
		{"new.api", "User|2", "true"},
		{"new.api", "User.2", "true"},
		{"new", "User|1", `"blue"`},
		{"banner", "__laravel_global", "true"},
	}
	for _, v := range values {
		if err := s.Set(ctx, v.feature, v.scope, []byte(v.value)); err != nil {
			t.Fatal(err)
		}
	}
	if subjects, err := s.subjects(ctx, s.key("*", "User", "1")); err != nil || len(subjects) != 2 {
		t.Fatalf("expected two features for User 1, got %v, %v", subjects, err)
	}
	if err := s.Forget(ctx, "new.api", "User|2"); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateAll(ctx, "new.api", []byte("false")); err != nil {
		t.Fatal(err)
	}
	stored, err := s.Get(ctx, []string{"new.api", "new"}, []string{"User|1", "User|2", "User.2"})
	if err != nil {
		t.Fatal(err)
	}
	want := map[feature.Pair]string{
		{Feature: "new.api", Scope: "User|1"}: "false",
		{Feature: "new.api", Scope: "User.2"}: "false",
		{Feature: "new", Scope: "User|1"}:     `"blue"`,
	}
	if len(stored) != len(want) {
		t.Errorf("after Forget and UpdateAll, Get returned %d values, want %d: %q", len(stored), len(want), stored)
	}
	for pair, value := range want {
		if string(stored[pair]) != value {
			t.Errorf("%v is %q, want %s", pair, stored[pair], value)
		}
	}

	names, err := s.Names(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Sort(names); !slices.Equal(names, []string{"banner", "new", "new.api"}) {
		t.Errorf("Names returned %q, want banner, new, and new.api", names)
	}
	if err := s.Purge(ctx, "new.api"); err != nil {
		t.Fatal(err)
	}
	names, err = s.Names(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Sort(names); !slices.Equal(names, []string{"banner", "new"}) {
		t.Errorf("after Purge, Names returned %q, want banner and new", names)
	}
}
