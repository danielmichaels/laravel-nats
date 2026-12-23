package laravelnats

import (
	"context"
	"errors"
	"flag"
	"io"
	"slices"
	"sync"

	"github.com/nats-io/nats.go"

	laravel "go.laravel.com"
	"go.laravel.com/console"

	"github.com/danielmichaels/laravel-nats/internal/testhook"
)

func init() {
	testhook.Connect = connectTest
	testhook.Listen = listenTest
}

func connectTest(ctx context.Context, server nats.InProcessConnProvider, sent func(testhook.Message)) error {
	c := laravel.ServicesOf[*conn](ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nc != nil {
		return errors.New("the application already connected to NATS: call natstest.New before anything uses it")
	}
	// The application's own credentials, domain and prefix belong to its
	// real server.
	c.connect = dial("", nats.InProcessServer(server), nats.ErrorHandler(warn)).connect
	c.apiPrefix = ""
	c.muted = false
	c.sent = func(msg *nats.Msg) { sent(testhook.Message{Subject: msg.Subject, Data: msg.Data}) }

	return nil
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
		err := next(ctx)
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
