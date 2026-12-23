package laravelnats

import (
	"context"
	"errors"
	"flag"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/db"

	"github.com/danielmichaels/laravel-nats/internal/testhook"
)

func init() {
	testhook.Connect = connectTest
	testhook.Listen = listenTest
	testhook.Relaying = func(ctx context.Context) bool {
		c := laravel.ServicesOf[*conn](ctx)
		c.outboxMu.Lock()
		defer c.outboxMu.Unlock()
		return c.relaying
	}
	testhook.Disconnect = func(ctx context.Context) {
		c := laravel.ServicesOf[*conn](ctx)
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.nc != nil {
			_ = c.nc.FlushTimeout(time.Second)
			c.nc.Close()
		}
	}
}

func connectTest(ctx context.Context, server nats.InProcessConnProvider, sent func(testhook.Message)) error {
	c := laravel.ServicesOf[*conn](ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nc != nil {
		return errors.New("the application already connected to NATS: call natstest.New before anything uses it")
	}
	c.connect = dial("", append(slices.Clone(c.options), toTestServer(server))...).connect
	c.apiPrefix = ""
	c.oneReplica = true
	c.muted = false
	c.sent = func(msg *nats.Msg) { sent(testhook.Message{Subject: msg.Subject, Data: msg.Data}) }

	return nil
}

// toTestServer clears the addresses, credentials and TLS of the application's
// real server, and keeps options that change what the application sees, such
// as NoEcho.
func toTestServer(server nats.InProcessConnProvider) nats.Option {
	return func(o *nats.Options) error {
		o.InProcessServer, o.Servers, o.CustomDialer, o.Dialer = server, nil, nil, nil
		o.User, o.Password, o.Token, o.Nkey = "", "", "", ""
		o.UserInfo, o.TokenHandler, o.UserJWT, o.SignatureCB = nil, nil, nil, nil
		o.Secure, o.TLSHandshakeFirst, o.TLSConfig = false, false, nil
		o.TLSCertCB, o.RootCAsCB = nil, nil
		return nil
	}
}

func listenTest(ctx context.Context, services []string, ready func(), handled func(subject string, err error)) error {
	l := *laravel.ServicesOf[*conn](ctx).listen
	flags := flag.NewFlagSet(l.Name(), flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	l.Flags(flags)
	for _, service := range services {
		if err := flags.Set("service", service); err != nil {
			return err
		}
	}
	observe := func(ctx context.Context, next func(context.Context) error) error {
		// In a RefreshDatabase test, handlers share the test's transaction.
		err := next(db.Concurrent(ctx))
		m, _ := MessageFrom(ctx)
		handled(m.Subject, err)
		return err
	}
	l.subscriptions = slices.Clone(l.subscriptions)
	for i, s := range l.subscriptions {
		l.subscriptions[i].middleware = append([]Middleware{observe}, s.middleware...)
	}
	// nats:listen writes its first line once it listens.
	out := &firstWrite{do: ready}

	return l.Run(ctx, console.New(nil, out, out))
}

type firstWrite struct {
	once sync.Once
	do   func()
}

func (w *firstWrite) Write(p []byte) (int, error) {
	w.once.Do(w.do)
	return len(p), nil
}

// oneReplica changes the replicas that an application asks of its cluster to
// the one that a single server can give.
type oneReplica struct{ jetstream.JetStream }

func (js oneReplica) CreateStream(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	cfg.Replicas = 1
	return js.JetStream.CreateStream(ctx, cfg)
}

func (js oneReplica) UpdateStream(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	cfg.Replicas = 1
	return js.JetStream.UpdateStream(ctx, cfg)
}

func (js oneReplica) CreateOrUpdateStream(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	cfg.Replicas = 1
	return js.JetStream.CreateOrUpdateStream(ctx, cfg)
}

func (js oneReplica) CreateKeyValue(ctx context.Context, cfg jetstream.KeyValueConfig) (jetstream.KeyValue, error) {
	cfg.Replicas = 1
	return js.JetStream.CreateKeyValue(ctx, cfg)
}

func (js oneReplica) UpdateKeyValue(ctx context.Context, cfg jetstream.KeyValueConfig) (jetstream.KeyValue, error) {
	cfg.Replicas = 1
	return js.JetStream.UpdateKeyValue(ctx, cfg)
}

func (js oneReplica) CreateOrUpdateKeyValue(ctx context.Context, cfg jetstream.KeyValueConfig) (jetstream.KeyValue, error) {
	cfg.Replicas = 1
	return js.JetStream.CreateOrUpdateKeyValue(ctx, cfg)
}

func (js oneReplica) CreateObjectStore(ctx context.Context, cfg jetstream.ObjectStoreConfig) (jetstream.ObjectStore, error) {
	cfg.Replicas = 1
	return js.JetStream.CreateObjectStore(ctx, cfg)
}

func (js oneReplica) UpdateObjectStore(ctx context.Context, cfg jetstream.ObjectStoreConfig) (jetstream.ObjectStore, error) {
	cfg.Replicas = 1
	return js.JetStream.UpdateObjectStore(ctx, cfg)
}

func (js oneReplica) CreateOrUpdateObjectStore(ctx context.Context, cfg jetstream.ObjectStoreConfig) (jetstream.ObjectStore, error) {
	cfg.Replicas = 1
	return js.JetStream.CreateOrUpdateObjectStore(ctx, cfg)
}

func (js oneReplica) CreateConsumer(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	cfg.Replicas = min(cfg.Replicas, 1)
	return js.JetStream.CreateConsumer(ctx, stream, cfg)
}

func (js oneReplica) UpdateConsumer(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	cfg.Replicas = min(cfg.Replicas, 1)
	return js.JetStream.UpdateConsumer(ctx, stream, cfg)
}

func (js oneReplica) CreateOrUpdateConsumer(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	cfg.Replicas = min(cfg.Replicas, 1)
	return js.JetStream.CreateOrUpdateConsumer(ctx, stream, cfg)
}
