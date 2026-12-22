package laravelnats

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

type actorID uint32
type creditFields struct {
	Actor   actorID `nats:"actor"`
	Account int64   `nats:"account"`
	Kind    string  `nats:"kind"`
}

const creditPattern = "billing.{account}.credit.{kind}.{actor}"
const creditFilter = "billing.*.credit.*.*"
const wire = "billing.7123.credit.user.5342"

var credit = MustSubject[creditFields](creditPattern)
var example = creditFields{Account: 7123, Kind: "user", Actor: 5342}

func TestSubjectContracts(t *testing.T) {
	for _, route := range routes {
		subject, e := route.build(example)
		if e != nil || subject != wire {
			t.Fatalf("%s: %q %v", route.name, subject, e)
		}
		s := subscriptionFor(route.pattern)
		if s.subject != creditFilter {
			t.Fatal(s.subject)
		}
		ctx := s.withMessage(t.Context(), Message{Subject: wire})
		if got, e := route.read(ctx); e != nil || got != example {
			t.Fatal(got, e)
		}
	}
	for _, bad := range []string{"7.8", "*", ">", "x*", "a b", "\x00", "{a}", ""} {
		if _, e := Subject("x.{a}", "a", bad); e == nil {
			t.Error(bad)
		}
		v := example
		v.Kind = bad
		if _, e := credit.Build(v); e == nil {
			t.Error(bad)
		}
	}
	for _, args := range [][]any{{}, {"a", true}, {"a", nil}, {"a"}, {"a", 1, "a", 2}, {Params{"a": 1, "b": 2}}, {Params{"b": 2}}} {
		if _, e := Subject("x.{a}", args...); e == nil {
			t.Error(args)
		}
	}
	for _, sub := range []string{"x.{a}.{a}", "x.{bad", "x.{1}", "x.{}", "x.{actor}", "x.{account}.{kind}.{unknown}"} {
		if _, e := NewSubject[creditFields](sub); e == nil {
			t.Error(sub)
		}
	}
	if _, e := NewSubject[struct {
		V float32 `nats:"n"`
	}]("n.{n}"); e == nil {
		t.Error("float")
	}
	for _, bad := range []string{"billing.1.credit.user.4294967296", "billing.1.credit.user.00", "billing.7.credit.user.-1", "billing.+7.credit.user.5", "billing.abc.credit.user.5"} {
		ctx := subscriptionFor(creditPattern).withMessage(t.Context(), Message{Subject: bad})
		if _, e := credit.Params(ctx); !errors.As(e, new(permanent)) {
			t.Error(bad)
		}
	}
	if _, e := credit.Params(subscriptionFor("billing.{actor}.credit.{kind}.{account}").withMessage(t.Context(), Message{Subject: wire})); e == nil || errors.As(e, new(permanent)) {
		t.Fatal("different binding accepted or rejected as a bad message", e)
	}
	if _, e := credit.Params(t.Context()); e == nil || Param(t.Context(), "actor") != "" {
		t.Fatal("outside listener")
	}
	f := func(context.Context, order) error { return nil }
	for _, subs := range [][]Subscription{{Subscribe("orders.{id}", f), Subscribe("orders.*", f)}, {Subscribe("orders.{bad", f)}, {Event[orderCreated]("orders.{id}")}} {
		if _, e := newListen(nil, "example", subs, nil); e == nil {
			t.Error("registration accepted")
		}
	}
}

func TestSubjectNative(t *testing.T) {
	s := runServer(t)
	app := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("seen.*"))
	got := make(chan string, 1)
	listenWith(t, app, nil, []Service{{Name: "billing", Subscriptions: []Subscription{
		Reply(credit.Pattern(), func(ctx context.Context, q order) (string, error) {
			p, e := credit.Params(ctx)
			if e != nil {
				return "", e
			}
			m, _ := MessageFrom(ctx)
			return fmt.Sprintf("%s:%d:%s:%d:%d", m.Subject, p.Actor, Param(ctx, "kind"), p.Account, q.N), nil
		}).Concurrency(4),
		Subscribe("seen.{id}", func(ctx context.Context, q order) error { got <- Param(ctx, "id"); return nil }).Durable("record"),
		ReplyMany("stream.{id}", func(ctx context.Context, q order) iter.Seq2[string, error] {
			return func(yield func(string, error) bool) { yield(Param(ctx, "id"), nil) }
		}),
	}}}, "--service=billing")
	nc, e := nats.Connect(s.ClientURL())
	if e != nil {
		t.Fatal(e)
	}
	defer nc.Close()
	m, e := nc.Request(wire, []byte(`{"n":42}`), 2*time.Second)
	if e != nil {
		t.Fatal(e)
	}
	if string(m.Data) != `"billing.7123.credit.user.5342:5342:user:7123:42"` {
		t.Fatal(string(m.Data))
	}
	m, e = nc.Request("billing.7123.credit.user.invalid", []byte(`{}`), time.Second)
	if e != nil || m.Header.Get("Nats-Service-Error-Code") != "400" {
		t.Fatal(m, e)
	}
	if e = nc.Publish("seen.37", []byte(`{}`)); e != nil {
		t.Fatal(e)
	}
	select {
	case v := <-got:
		if v != "37" {
			t.Fatal(v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("durable timeout")
	}
	stream, e := RequestMany[string](app.Context(), "stream.19", order{}, UntilEmpty())
	if e != nil {
		t.Fatal(e)
	}
	n := 0
	for r, e := range stream {
		if e != nil || r.Value != "19" {
			t.Fatal(e, r)
		}
		n++
	}
	if n != 1 {
		t.Fatal(n)
	}
}

func parseCredit(a, k, id string) (creditFields, error) {
	n, e := strconv.ParseInt(a, 10, 64)
	if e != nil || strconv.FormatInt(n, 10) != a {
		return creditFields{}, fmt.Errorf("account")
	}
	u, e := strconv.ParseUint(id, 10, 32)
	if e != nil || strconv.FormatUint(u, 10) != id || !validToken(k) {
		return creditFields{}, fmt.Errorf("actor")
	}
	return creditFields{actorID(u), n, k}, nil
}
func readDynamic(ctx context.Context) (creditFields, error) {
	return parseCredit(Param(ctx, "account"), Param(ctx, "kind"), Param(ctx, "actor"))
}
func readManual(ctx context.Context) (creditFields, error) {
	m, _ := MessageFrom(ctx)
	v := strings.Split(m.Subject, ".")
	return parseCredit(v[1], v[3], v[4])
}

var routes = []struct {
	name, pattern string
	build         func(creditFields) (string, error)
	read          func(context.Context) (creditFields, error)
}{
	{"Native", creditFilter, func(p creditFields) (string, error) {
		if !validToken(p.Kind) {
			return "", fmt.Errorf("kind")
		}
		return fmt.Sprintf("billing.%d.credit.%s.%d", p.Account, p.Kind, p.Actor), nil
	}, readManual},
	{"Map", creditPattern, func(p creditFields) (string, error) {
		return Subject(creditPattern, Params{"account": p.Account, "kind": p.Kind, "actor": p.Actor})
	}, readDynamic},
	{"Pairs", creditPattern, func(p creditFields) (string, error) {
		return Subject(creditPattern, "account", p.Account, "kind", p.Kind, "actor", p.Actor)
	}, readDynamic},
	{"Typed", credit.Pattern(), credit.Build, credit.Params},
}

func BenchmarkSubjects(b *testing.B) {
	for _, mode := range []string{"Build", "Read", "Core", "Request"} {
		for _, r := range routes {
			b.Run(mode+"/"+r.name, func(b *testing.B) {
				b.ReportAllocs()
				switch mode {
				case "Build":
					for b.Loop() {
						v, e := r.build(example)
						if e != nil || v != wire {
							b.Fatal(v, e)
						}
					}
					return
				case "Read":
					ctx := subscriptionFor(r.pattern).withMessage(b.Context(), Message{Subject: wire})
					for b.Loop() {
						v, e := r.read(ctx)
						if e != nil || v != example {
							b.Fatal(v, e)
						}
					}
					return
				}
				s := runServer(b)
				env := map[string]string{"NATS_URL": s.ClientURL()}
				handler := newApp(b, env, publishInTests)
				caller := newApp(b, env, publishInTests)
				ctx := caller.Context()
				run := func(c context.Context, q order) (int, error) {
					v, e := r.read(c)
					if e != nil || v != example {
						return 0, fmt.Errorf("wrong credit %v %v", v, e)
					}
					return q.N + int(v.Actor), nil
				}
				done := make(chan int, 1)
				sub := Reply(r.pattern, run)
				if mode == "Core" {
					sub = Subscribe(r.pattern, func(c context.Context, q order) error { v, e := run(c, q); done <- v; return e })
				}
				listenWith(b, handler, []Subscription{sub}, nil)
				if _, e := Connection(ctx); e != nil {
					b.Fatal(e)
				}
				one := func() {
					v, e := r.build(example)
					if e != nil {
						b.Fatal(e)
					}
					if mode == "Request" {
						out, e := Request[int](ctx, v, order{42})
						if e != nil || out.Value != 5384 {
							b.Fatal(e, out)
						}
						return
					}
					if e := Publish(ctx, v, order{42}); e != nil {
						b.Fatal(e)
					}
					if <-done != 5384 {
						b.Fatal("wrong answer")
					}
				}
				one()
				for b.Loop() {
					one()
				}
			})
		}
	}
}
