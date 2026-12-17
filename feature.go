package laravelnats

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go.laravel.com/feature"
)

// featureStore is a [feature.Store] that keeps each stored feature value in
// a JetStream key-value bucket, under the key <feature>.<scope>. Values
// never expire.
type featureStore struct {
	*bucket
}

var _ feature.Store = (*featureStore)(nil)

func newFeatureStore(c *conn, name string, cfg jetstream.StreamConfig) *featureStore {
	return &featureStore{newBucket(c, "feature", name, cfg)}
}

func featureToken(name string) (string, error) {
	token := escapeBytes(name, "/")
	if len(token) > longKey {
		return "", fmt.Errorf("laravelnats: feature name %q exceeds %d bytes after escaping", name, longKey)
	}

	return token, nil
}

func featureScope(scope string) string {
	kind, id, ok := strings.Cut(scope, "|")
	if !ok {
		return escape(scope)
	}
	return hashLong(scope, escapeBytes(kind, "/")+"."+escapeBytes(id, "/"), longKey)
}

// Get returns the stored values of every pair of features and scopes.
func (s *featureStore) Get(ctx context.Context, features, scopes []string) (map[feature.Pair][]byte, error) {
	found := map[feature.Pair][]byte{}
	tokens := make([]string, len(features))
	for i, name := range features {
		token, err := featureToken(name)
		if err != nil {
			return nil, err
		}
		tokens[i] = token
	}
	pairs := len(features) * len(scopes)
	if pairs == 0 {
		return found, nil
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	workers := min(16, pairs)
	var mu sync.Mutex
	read := func(start int) {
		for p := start; p < pairs && ctx.Err() == nil; p += workers {
			i, scope := p/len(scopes), scopes[p%len(scopes)]
			e, err := s.read(ctx, s.key(tokens[i], featureScope(scope)))
			if err != nil {
				cancel(err)
				return
			}
			if e.live {
				mu.Lock()
				found[feature.Pair{Feature: features[i], Scope: scope}] = e.value
				mu.Unlock()
			}
		}
	}
	var wg sync.WaitGroup
	for i := 1; i < workers; i++ {
		wg.Go(func() { read(i) })
	}
	read(0)
	wg.Wait()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}

	return found, nil
}

// Add stores value if the pair has no value, and returns nil, or else
// returns the value stored first.
func (s *featureStore) Add(ctx context.Context, name, scope string, value []byte) ([]byte, error) {
	token, err := featureToken(name)
	if err != nil {
		return nil, err
	}
	subject := s.key(token, featureScope(scope))
	var earlier []byte
	_, err = s.swap(ctx, subject, func(current entry) (*nats.Msg, error) {
		if current.live {
			earlier = current.value
			return nil, nil
		}
		earlier = nil

		return message(subject, value, time.Time{}), nil
	})

	return earlier, err
}

// Set stores value for the pair.
func (s *featureStore) Set(ctx context.Context, name, scope string, value []byte) error {
	token, err := featureToken(name)
	if err != nil {
		return err
	}

	return s.publish(ctx, message(s.key(token, featureScope(scope)), value, time.Time{}), nil)
}

// UpdateAll stores value for each scope that has a value of the feature.
func (s *featureStore) UpdateAll(ctx context.Context, name string, value []byte) error {
	token, err := featureToken(name)
	if err != nil {
		return err
	}
	subjects, err := s.subjects(ctx, s.key(token, ">"))
	if err != nil {
		return err
	}
	for _, subject := range subjects {
		_, err := s.swap(ctx, subject, func(current entry) (*nats.Msg, error) {
			if !current.live {
				return nil, nil
			}

			return message(subject, value, time.Time{}), nil
		})
		if err != nil {
			return err
		}
	}

	return nil
}

// Forget removes the value of the pair.
func (s *featureStore) Forget(ctx context.Context, name, scope string) error {
	token, err := featureToken(name)
	if err != nil {
		return err
	}

	return s.purge(ctx, s.key(token, featureScope(scope)))
}

// Purge removes every value of the features.
func (s *featureStore) Purge(ctx context.Context, features ...string) error {
	tokens := make([]string, 0, len(features))
	for _, name := range features {
		token, err := featureToken(name)
		if err != nil {
			return err
		}
		tokens = append(tokens, token)
	}
	for _, token := range tokens {
		if err := s.purge(ctx, s.key(token, ">")); err != nil {
			return err
		}
	}

	return nil
}

func (s *featureStore) Names(ctx context.Context) ([]string, error) {
	subjects, err := s.subjects(ctx, s.key("*", ">"))
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var names []string
	for _, subject := range subjects {
		token, _, _ := strings.Cut(strings.TrimPrefix(subject, s.key("")), ".")
		name, ok := unescape(token)
		if ok && !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}

	return names, nil
}

// subjects returns the keys that filter matches.
func (s *featureStore) subjects(ctx context.Context, filter string) ([]string, error) {
	_, stream, err := s.ready(ctx)
	if err != nil {
		return nil, err
	}
	before, err := stream.Info(ctx)
	if err != nil {
		return nil, s.gone(err)
	}
	for range 3 {
		info, err := stream.Info(ctx, jetstream.WithSubjectFilter(filter))
		if err != nil {
			return nil, s.gone(err)
		}
		// A deletion can shift a key behind the next page's offset.
		if len(info.State.Subjects) >= server.JSMaxSubjectDetails {
			after, err := stream.Info(ctx)
			if err != nil {
				return nil, s.gone(err)
			}
			if before.State.LastSeq != after.State.LastSeq || before.State.Msgs != after.State.Msgs {
				before = after
				continue
			}
		}
		subjects := make([]string, 0, len(info.State.Subjects))
		for subject := range info.State.Subjects {
			subjects = append(subjects, subject)
		}

		return subjects, nil
	}

	return nil, fmt.Errorf("laravelnats: feature bucket %s changed during three scans: retry the operation", s.name)
}

// unescape returns the key that escape turned into token, and false for a
// token that holds a hash.
func unescape(token string) (string, bool) {
	if token == "=" {
		return "", true
	}
	var b strings.Builder
	for i := 0; i < len(token); i++ {
		if token[i] != '=' {
			b.WriteByte(token[i])
			continue
		}
		c, err := hex.DecodeString(token[i+1 : min(i+3, len(token))])
		if err != nil || len(c) != 1 {
			return "", false
		}
		b.Write(c)
		i += 2
	}

	return b.String(), true
}
