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

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"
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

var credit = MustPattern[creditFields](creditPattern)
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
		v := example
		v.Kind = bad
		if _, e := credit.Build(v); e == nil {
			t.Error(bad)
		}
	}
	for _, sub := range []string{"x.{a}.{a}", "x.{bad", "x.{1}", "x.{}", "x.{actor}", "x.{account}.{kind}.{unknown}"} {
		if _, e := NewPattern[creditFields](sub); e == nil {
			t.Error(sub)
		}
	}
	if _, e := NewPattern[struct {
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
	for _, subs := range [][]Subscription{{Subscribe("orders.{id}", f).Queue("orders"), Subscribe("orders.*", f).Queue("orders")}, {Subscribe("orders.{bad", f)}, {Event[orderCreated]("orders.{id}")}} {
		if _, e := newListen(nil, subs, nil); e == nil {
			t.Error("registration accepted")
		}
	}
}

type weighed struct {
	parcel
	Grams int `json:"grams"`
}

var weighedOn = MustPattern[weighed]("parcels.{id}.weighed")

func (weighed) PublishOn() string { return weighedOn.String() }

func TestAPatternTakesTheTaggedFieldsOfAMessage(t *testing.T) {
	event := weighed{parcel{ID: "7"}, 300}
	if subject, err := weighedOn.Build(event); err != nil || subject != "parcels.7.weighed" {
		t.Errorf("Build returned %q, %v, want parcels.7.weighed", subject, err)
	}
	if subject, err := expandSubject(event.PublishOn(), event); err != nil || subject != "parcels.7.weighed" {
		t.Errorf("the event publishes to %q, %v, want parcels.7.weighed", subject, err)
	}
	ctx := subscriptionFor(weighedOn.String()).withMessage(t.Context(), Message{Subject: "parcels.7.weighed"})
	if got, err := weighedOn.Params(ctx); err != nil || got != (weighed{parcel: parcel{ID: "7"}}) {
		t.Errorf("Params returned %+v, %v, want only the ID", got, err)
	}
	if _, err := NewPattern[parcelLost]("parcels.{id}.lost"); err == nil || !strings.Contains(err.Error(), "parcelLost") {
		t.Errorf("a message without the tag returned %v, want an error that names it", err)
	}
	if _, err := NewPattern[struct{ *parcel }]("parcels.{id}.lost"); err == nil {
		t.Error("a field behind an embedded pointer is allowed, want an error because Params can't fill it")
	}
}

func TestSubjectTagsAreIndependentOfGoFieldNames(t *testing.T) {
	type shipment struct {
		parcel
		ID string `json:"shipment"`
	}
	type duplicate struct {
		parcel
		ID string `json:"shipment" nats:"id"`
	}
	const pattern = "parcels.{id}"
	ctx := newApp(t, nil).Context()
	if _, err := NewPattern[duplicate](pattern); err == nil {
		t.Error("accepted duplicate id tags")
	}
	if err := Publish(ctx, pattern, duplicate{parcel{"7"}, "8"}); !errors.Is(err, nats.ErrBadSubject) {
		t.Errorf("duplicate id tags returned %v, want nats.ErrBadSubject", err)
	}
	p, err := NewPattern[shipment](pattern)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := p.Build(shipment{parcel{"7"}, "8"}); err != nil || got != "parcels.7" {
		t.Fatalf("Build returned %q, %v", got, err)
	}
	delivery := subscriptionFor(pattern).withMessage(ctx, Message{Subject: "parcels.7"})
	if got, err := p.Params(delivery); err != nil || got != (shipment{parcel{"7"}, ""}) {
		t.Fatalf("Params returned %+v, %v", got, err)
	}
}

func TestTheEventsStreamRefusesANamedToken(t *testing.T) {
	for _, configure := range []func(*Config){
		func(cfg *Config) { cfg.EventsSubjects = []string{"orders.{id}.paid"} },
		eventSubjects("orders.{id}.paid"),
	} {
		_, err := laravel.New(laravel.Options{Config: laraveltest.Config(), Env: config.NewEnv(nil), Packages: []laravel.Package{Install(configure)}})
		if err == nil || !strings.Contains(err.Error(), "orders.{id}.paid") {
			t.Errorf("laravel.New returned %v, want an error that names the subject", err)
		}
	}
}

func TestSubjectNative(t *testing.T) {
	s := runServer(t)
	app := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests, eventSubjects("seen.*"))
	got := make(chan string, 1)
	listenWith(t, app, nil, []Service{{Name: "billing", Subscriptions: []Subscription{
		Reply(credit.String(), func(ctx context.Context, q order) (string, error) {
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
	{"Named", creditPattern, credit.Build, readDynamic},
	{"Typed", credit.String(), credit.Build, credit.Params},
}
