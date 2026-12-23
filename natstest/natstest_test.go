package natstest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/event"
	"go.laravel.com/laraveltest"
	"go.laravel.com/routing"
	"go.laravel.com/schema"
	"go.laravel.com/web"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

type quote struct {
	Cents int `json:"cents"`
}

type orderPaid struct {
	OrderID int `json:"order_id"`
	Cents   int `json:"cents"`
}

func (orderPaid) PublishDurableOn() string { return "orders.paid" }

var errCarrier = errors.New("the carrier is closed")

func ship(ctx context.Context, o orderPaid) error {
	if m, _ := laravelnats.MessageFrom(ctx); o.OrderID == 13 && m.Metadata.NumDelivered == 1 {
		return errCarrier
	}
	if _, err := db.Table("shipments").InsertGetID(ctx, db.Values{"order_id": o.OrderID}); err != nil {
		return err
	}
	return laravelnats.Publish(ctx, "labels.print", laravelnats.Raw(fmt.Sprintf("LABEL %d\xff", o.OrderID)))
}

// The settings name a server that doesn't exist, with credentials, a domain
// and the outbox, as an application's .env could.
func shop(t *testing.T) *laraveltest.Client {
	return laraveltest.New(t, laravel.Options{
		Drivers: []db.Driver{sqlite.Driver},
		Migrations: []db.Migration{{Name: "2026_01_01_000000_create_shipments", Run: func(ctx context.Context) error {
			return schema.Create(ctx, "shipments", func(table *schema.Blueprint) {
				table.ID()
				table.Integer("order_id")
			})
		}}},
		Routes: laravel.Routes{Web: func(route *routing.Router, _ *config.Config) {
			route.Post("/orders/{order}/pay", func(r *web.Request) *web.Response {
				id, err := r.PathInt("order")
				if err != nil {
					return web.Abort(404)
				}
				q, err := laravelnats.Request[quote](r, "shipping.quote", map[string]int64{"order_id": id})
				if se, ok := errors.AsType[*laravelnats.ServiceError](err); ok && se.Code == "sold_out" {
					return web.Abort(409)
				}
				if errors.Is(err, nats.ErrNoResponders) {
					return web.Abort(503)
				}
				if err != nil {
					return web.Fail(err)
				}
				err = db.Transaction(r, func(ctx context.Context) error {
					return event.Dispatch(ctx, orderPaid{OrderID: int(id), Cents: q.Value.Cents})
				})
				if err != nil {
					return web.Fail(err)
				}
				return web.Text("paid")
			})
		}},
		Packages: []laravel.Package{laravelnats.Install(func(cfg *laravelnats.Config) {
			cfg.URL, cfg.Token, cfg.JetStreamDomain, cfg.Outbox = "nats://127.0.0.1:1", "secret", "hub", true
			cfg.EventsSubjects = []string{"orders.>"}
			cfg.Services = []laravelnats.Service{
				{Name: "shipping", Subscriptions: []laravelnats.Subscription{laravelnats.Subscribe("orders.paid", ship).Durable("shipping")}},
				{Name: "other", Subscriptions: []laravelnats.Subscription{laravelnats.Subscribe("other", func(context.Context, int) error { return nil })}},
			}
		})},
	}, laraveltest.Env(map[string]string{"DATABASE_URL": "sqlite::memory:"}), laraveltest.RefreshDatabase)
}

func quoted(cents int, err error) laravelnats.Subscription {
	return laravelnats.Reply("shipping.quote", func(context.Context, map[string]int) (quote, error) { return quote{cents}, err })
}

func TestAnOrderGoesThroughARealServer(t *testing.T) {
	client := shop(t)
	nats := New(t, client)
	nats.Serve(quoted(1250, nil))
	nats.Listen("shipping")

	client.Post("/orders/42/pay", nil).AssertOK()

	nats.AssertPublished("shipping.quote", func(req map[string]int) bool { return req["order_id"] == 42 })
	nats.AssertPublished("orders.paid", func(o orderPaid) bool { return o.OrderID == 42 && o.Cents == 1250 })
	nats.AssertHandled("orders.paid")
	client.AssertDatabaseHas("shipments", db.Values{"order_id": 42})
	nats.AssertPublished("labels.print", func(b laravelnats.Raw) bool { return string(b) == "LABEL 42\xff" })
	nats.AssertNotPublished("orders.refunded")
}

func TestAFailedHandlerIsRetriedByTheServer(t *testing.T) {
	client := shop(t)
	nats := New(t, client)
	nats.Serve(quoted(1, nil))
	nats.Listen()

	client.Post("/orders/13/pay", nil).AssertOK()

	nats.AssertFailed("orders.paid", errCarrier)
	nats.AssertHandledTimes("orders.paid", 1)
	client.AssertDatabaseCount("shipments", 1)
}

func TestTheApplicationSeesRealServiceFailures(t *testing.T) {
	client := shop(t)
	nats := New(t, client)
	client.Post("/orders/1/pay", nil).AssertStatus(503)

	nats.Serve(quoted(0, &laravelnats.ReplyError{Code: "sold_out", Description: "Sold out"}))
	client.Post("/orders/1/pay", nil).AssertStatus(409)
	nats.AssertNotPublished("orders.paid")

	if err := laravelnats.Publish(client.Context(), "orders.{id}", 1); err == nil {
		t.Error("published to an unexpanded subject")
	}
}

type recorder struct {
	testing.TB
	errors []string
}

func (r *recorder) Helper() {}
func (r *recorder) Errorf(format string, a ...any) {
	r.errors = append(r.errors, fmt.Sprintf(format, a...))
}

func TestAssertionsFailWithWhatHappened(t *testing.T) {
	client := shop(t)
	s := New(t, client)
	s.Listen()
	if err := laravelnats.PublishDurable(client.Context(), "orders.paid", orderPaid{OrderID: 13}); err != nil {
		t.Fatal(err)
	}
	s.AssertFailed("orders.paid", nil)

	r := &recorder{TB: t}
	s.t, s.wait = r, 20*time.Millisecond
	for want, assert := range map[string]func(){
		`"order_id":13`:             func() { s.AssertPublished("orders.paid", func(o orderPaid) bool { return o.OrderID == 7 }) },
		"published to: orders.paid": func() { s.AssertPublished[orderPaid]("orders.refunded") },
		"was published to":          func() { s.AssertNotPublished("orders.paid") },
		"failed: the carrier":       func() { s.AssertHandled("orders.paid") },
		"0 times, not 1":            func() { s.AssertHandledTimes("orders.paid", 1) },
		"with EOF-like":             func() { s.AssertFailed("orders.paid", errors.New("EOF-like")) },
	} {
		r.errors = nil
		assert()
		if len(r.errors) != 1 || !strings.Contains(r.errors[0], want) {
			t.Errorf("got the failures %q, want one with %q", r.errors, want)
		}
	}
	s.t = t
}
