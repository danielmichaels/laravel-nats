package natstest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/event"
	"go.laravel.com/laraveltest"
	"go.laravel.com/queue"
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
			cfg.URL, cfg.JetStreamDomain, cfg.Outbox = "nats://127.0.0.1:1", "hub", true
			cfg.EventsStream.Subjects = []string{"orders.>"}
			cfg.Services = []laravelnats.Service{
				{Name: "shipping", Subscriptions: []laravelnats.Subscription{laravelnats.Subscribe("orders.paid", ship).Durable("shipping")}},
				{Name: "other", Subscriptions: []laravelnats.Subscription{laravelnats.Subscribe("other", func(context.Context, int) error { return nil })}},
			}
		})},
	}, laraveltest.Env(map[string]string{"DATABASE_URL": "sqlite::memory:", "NATS_TOKEN": "secret"}), laraveltest.RefreshDatabase)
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
	nats.AssertNotPublished[any]("orders.refunded")
}

func TestServeIgnoresTheApplicationsEnvironment(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.WriteFile(".env", []byte("DATABASE_URL=sqlite::memory:\nCACHE_STORE=database\nNATS_TOKEN=secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	client := shop(t)
	nats := New(t, client)
	nats.Serve(quoted(1250, nil))

	client.Post("/orders/42/pay", nil).AssertOK()
}

func TestAFailedHandlerIsRetriedByTheServer(t *testing.T) {
	client := shop(t)
	nats := New(t, client)
	nats.Serve(quoted(1, nil))
	nats.Listen()

	client.Post("/orders/13/pay", nil).AssertOK()

	nats.AssertFailed("orders.paid", errCarrier)
	nats.AssertHandledAtLeast("orders.paid", 1)
	client.AssertDatabaseCount("shipments", 1)
}

func TestTheApplicationSeesRealServiceFailures(t *testing.T) {
	client := shop(t)
	nats := New(t, client)
	client.Post("/orders/1/pay", nil).AssertStatus(503)

	nats.Serve(quoted(0, &laravelnats.ReplyError{Code: "sold_out", Description: "Sold out"}))
	client.Post("/orders/1/pay", nil).AssertStatus(409)
	nats.AssertNotPublished[any]("orders.paid")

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

	s.wait = 20 * time.Millisecond
	for want, assert := range map[string]func(){
		`"order_id":13`:             func() { s.AssertPublished("orders.paid", func(o orderPaid) bool { return o.OrderID == 7 }) },
		"published to: orders.paid": func() { s.AssertPublished[orderPaid]("orders.refunded") },
		"was published to":          func() { s.AssertNotPublished[any]("orders.paid") },
		"failed: the carrier":       func() { s.AssertHandled("orders.paid") },
		"0 times, not at least 1":   func() { s.AssertHandledAtLeast("orders.paid", 1) },
		"with EOF-like":             func() { s.AssertFailed("orders.paid", errors.New("EOF-like")) },
	} {
		assertFails(t, s, want, assert)
	}
}

func assertFails(t *testing.T, s *Server, want string, assert func()) {
	t.Helper()
	r := &recorder{TB: t}
	s.t = r
	assert()
	s.t = t
	if len(r.errors) != 1 || !strings.Contains(r.errors[0], want) {
		t.Errorf("got the failures %q, want one with %q", r.errors, want)
	}
}

func outbox(t *testing.T, configure func(*laravelnats.Config)) *laraveltest.Client {
	return laraveltest.New(t, laravel.Options{
		Drivers: []db.Driver{sqlite.Driver},
		Packages: []laravel.Package{laravelnats.Install(func(cfg *laravelnats.Config) {
			cfg.Outbox = true
			configure(cfg)
		})},
	}, laraveltest.Env(map[string]string{"DATABASE_URL": "sqlite::memory:"}), laraveltest.RefreshDatabase)
}

// RefreshDatabase gives the whole test one transaction, which handlers share.
func TestHandlersCanUseTransactionsAtOnce(t *testing.T) {
	first, release := make(chan struct{}), make(chan struct{})
	client := outbox(t, func(cfg *laravelnats.Config) {
		cfg.Subscriptions = []laravelnats.Subscription{laravelnats.Subscribe("orders", func(ctx context.Context, id int) error {
			return db.Transaction(ctx, func(context.Context) error {
				if id == 1 {
					close(first)
					<-release
				}
				return nil
			})
		}).Concurrency(2)}
	})
	s := New(t, client)
	s.Listen()
	for id := 1; id <= 2; id++ {
		if err := laravelnats.Publish(client.Context(), "orders", id); err != nil {
			t.Fatal(err)
		}
		if id == 1 {
			<-first
		}
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	s.AssertHandledAtLeast("orders", 2)
}

func TestOnlySentRequestsAreRecorded(t *testing.T) {
	client := shop(t)
	s := New(t, client)
	ctx := client.Context()
	big := laravelnats.Raw(make([]byte, 1<<20+1))
	if _, err := laravelnats.Request[laravelnats.Raw](ctx, "one", big); !errors.Is(err, nats.ErrMaxPayload) {
		t.Fatal(err)
	}
	if _, err := laravelnats.RequestMany[laravelnats.Raw](ctx, "many", big); !errors.Is(err, nats.ErrMaxPayload) {
		t.Fatal(err)
	}
	s.AssertNotPublished[any]("one")
	s.AssertNotPublished[any]("many")

	if _, err := laravelnats.Request[int](ctx, "nobody", 1); !errors.Is(err, nats.ErrNoResponders) {
		t.Fatal(err)
	}
	s.AssertPublished[int]("nobody")
	s.Serve(laravelnats.Subscribe("silent", func(context.Context, int) error { return nil }))
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if _, err := laravelnats.Request[int](short, "silent", 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	s.AssertPublished[int]("silent")
}

func TestANegativeCheckWaitsForTheOutbox(t *testing.T) {
	client := outbox(t, func(*laravelnats.Config) {})
	s := New(t, client)
	if err := db.Transaction(client.Context(), func(ctx context.Context) error {
		for range 25 {
			if err := laravelnats.Publish(ctx, "first", 1); err != nil {
				return err
			}
		}
		return laravelnats.Publish(ctx, "last", 1)
	}); err != nil {
		t.Fatal(err)
	}
	assertFails(t, s, "was published to last", func() { s.AssertNotPublished[any]("last") })
}

func TestMatchersCanAssertAndChangeTheBody(t *testing.T) {
	client := shop(t)
	s := New(t, client)
	if err := laravelnats.Publish(client.Context(), "raw", laravelnats.Raw("abc")); err != nil {
		t.Fatal(err)
	}
	s.AssertPublished("raw", func(b laravelnats.Raw) bool {
		s.AssertNotPublished[any]("other")
		b[0] = 'x'
		return true
	})
	s.AssertPublished("raw", func(b laravelnats.Raw) bool { return string(b) == "abc" })
}

// Production settings ask for replicas that one server can't give, and their
// connection options still change what the application sees.
func TestProductionSettingsWorkOnOneServer(t *testing.T) {
	client := outbox(t, func(cfg *laravelnats.Config) {
		cfg.Replicas = 3
		cfg.NATSOptions = []nats.Option{nats.CustomInboxPrefix("_INBOX.shop"), nats.NoEcho(), nats.Secure(), nats.UserInfo("a", "b")}
		cfg.EventsStream.Subjects = []string{"orders.>"}
		cfg.Subscriptions = []laravelnats.Subscription{
			laravelnats.Subscribe("orders.paid", func(context.Context, int) error { return nil }).Durable("ledger").
				Configure(func(c *jetstream.ConsumerConfig) { c.Replicas = 3 }),
		}
	})
	s := New(t, client)
	s.Listen()
	ctx := client.Context()
	if err := laravelnats.PublishDurable(ctx, "orders.paid", 1); err != nil {
		t.Fatal(err)
	}
	s.AssertHandled("orders.paid")
	if err := cache.Use("nats").Put(ctx, "k", 1, time.Minute); err != nil {
		t.Errorf("cache: %v", err)
	}
	if _, err := queue.From(ctx).Clear(ctx, "nats", ""); err != nil {
		t.Errorf("queue: %v", err)
	}
	nc, err := laravelnats.Connection(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !nc.Opts.NoEcho || !strings.HasPrefix(nc.NewInbox(), "_INBOX.shop.") {
		t.Errorf("lost the connection options: NoEcho %v, inbox %s", nc.Opts.NoEcho, nc.NewInbox())
	}
}

func TestRecordedMessagesCanBeCountedAndFiltered(t *testing.T) {
	client := outbox(t, func(*laravelnats.Config) {})
	s := New(t, client)
	if err := db.Transaction(client.Context(), func(ctx context.Context) error {
		for id := 1; id <= 25; id++ {
			if err := laravelnats.Publish(ctx, "orders", orderPaid{OrderID: id}); err != nil {
				return err
			}
		}
		return laravelnats.Publish(ctx, "text", laravelnats.Raw("not json"))
	}); err != nil {
		t.Fatal(err)
	}
	is := func(id int) func(orderPaid) bool { return func(o orderPaid) bool { return o.OrderID == id } }

	assertFails(t, s, "25 messages were published to orders, not 1:", func() { s.AssertPublishedTimes("orders", 1) })
	s.AssertPublishedTimes("orders", 25)
	s.AssertPublishedTimes("nothing", 0)
	orders := s.Published[orderPaid]("orders")
	if len(orders) != 25 || orders[0].OrderID != 1 || orders[24].OrderID != 25 {
		t.Errorf("got the orders %v", orders)
	}
	s.AssertNotPublished("orders", is(26))
	assertFails(t, s, `"order_id":25`, func() { s.AssertNotPublished("orders", is(25)) })

	assertFails(t, s, "can't match", func() { s.AssertNotPublished("text", is(1)) })
	assertFails(t, s, "doesn't decode", func() { s.Published[orderPaid]("text") })
	s.wait = 20 * time.Millisecond
	assertFails(t, s, "not 26:", func() { s.AssertPublishedTimes("orders", 26) })
}

type cancelsWhenEncoded struct{ cancel func() }

func (c cancelsWhenEncoded) MarshalJSON() ([]byte, error) {
	c.cancel()
	return []byte("1"), nil
}

func TestARequestCancelledBeforeItIsSentIsNotRecorded(t *testing.T) {
	client := shop(t)
	s := New(t, client)
	ctx, cancel := context.WithCancel(client.Context())
	if _, err := laravelnats.Request[int](ctx, "cancelled", cancelsWhenEncoded{cancel}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	s.AssertNotPublished[any]("cancelled")
}

type abandoned struct {
	testing.TB
	cleanups []func()
}

func (a *abandoned) Fatalf(string, ...any) { runtime.Goexit() }
func (a *abandoned) Cleanup(f func())      { a.cleanups = append(a.cleanups, f) }

func TestARefusedNewLeavesTheConnectionOpen(t *testing.T) {
	client := shop(t)
	New(t, client)
	nc, err := laravelnats.Connection(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	refused := &abandoned{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		New(refused, client)
		t.Error("New accepted an application that was already connected")
	}()
	<-done
	for _, cleanup := range slices.Backward(refused.cleanups) {
		cleanup()
	}
	if nc.IsClosed() {
		t.Error("the refused New closed the application's connection")
	}
}

func TestARunningHandlerCanStillCallServeWhenTheTestEnds(t *testing.T) {
	result := make(chan error, 1)
	t.Run("test", func(t *testing.T) {
		started := make(chan struct{})
		client := outbox(t, func(cfg *laravelnats.Config) {
			cfg.Subscriptions = []laravelnats.Subscription{laravelnats.Subscribe("orders", func(ctx context.Context, _ int) error {
				close(started)
				time.Sleep(100 * time.Millisecond)
				_, err := laravelnats.Request[quote](ctx, "shipping.quote", map[string]int{})
				result <- err
				return err
			})}
		})
		s := New(t, client)
		s.Serve(quoted(1, nil))
		s.Listen()
		if err := laravelnats.Publish(client.Context(), "orders", 1); err != nil {
			t.Fatal(err)
		}
		<-started
	})
	if err := <-result; err != nil {
		t.Errorf("the handler got %v from the service", err)
	}
}
