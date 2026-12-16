// Command events shows each way laravelnats sends and receives NATS
// messages, with service.py as another service in Python. It uses an
// embedded NATS server, so it needs only Go and Python. From this
// directory, start the web server and change a price, so the web server
// runs the embedded server:
//
//	go run . serve
//	curl 'localhost:8000/price?sku=mug&cents=1200'
//
// Run the listener and the service in two more terminals:
//
//	go run . nats:listen
//	uv run service.py
//
// Then place an order, change the price again, and ask for a shipping
// quote:
//
//	curl 'localhost:8000/order?id=42'
//	curl 'localhost:8000/price?sku=mug&cents=1200'
//	curl 'localhost:8000/quote?items=3'
//
// Stop nats:listen and place another order. The app misses the service's
// core reply, but nats:listen handles the stored payment when it starts
// again.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/event"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

// OrderCreated publishes to orders.created when the app dispatches it.
// PublishOn makes it a core publish, so a service that isn't connected
// misses it. PublishID lets a stream that stores the subject drop copies.
type OrderCreated struct {
	OrderID int64 `json:"order_id"`
}

func (OrderCreated) PublishOn() string { return "orders.created" }

func (e OrderCreated) PublishID() string { return "order-created-" + strconv.FormatInt(e.OrderID, 10) }

// OrderProcessed comes from service.py on orders.processed, and the app
// dispatches it as a Laravel event.
type OrderProcessed struct {
	OrderID int64  `json:"order_id"`
	Status  string `json:"status"`
}

// PaymentReceived comes from service.py on payments.received, which the
// LARAVEL_EVENTS stream stores, so it waits while nats:listen is down.
type PaymentReceived struct {
	OrderID int64 `json:"order_id"`
	Cents   int64 `json:"cents"`
}

// PriceChanged publishes to prices.changed, and every nats:listen process
// forgets the price it kept.
type PriceChanged struct {
	SKU   string `json:"sku"`
	Cents int64  `json:"cents"`
}

func (PriceChanged) PublishOn() string { return "prices.changed" }

// ShippingQuote is service.py's answer on shipping.quote.
type ShippingQuote struct {
	Items int   `json:"items"`
	Cents int64 `json:"cents"`
}

// PriceRequest and PriceQuote are what service.py asks the app on
// pricing.quote, and what the app answers.
type PriceRequest struct {
	SKU string `json:"sku"`
}

type PriceQuote struct {
	SKU   string `json:"sku"`
	Cents int64  `json:"cents"`
}

// prices is the cache that each nats:listen process keeps.
var prices sync.Map

func main() {
	laravel.Run(laravel.Options{
		Packages: []laravel.Package{laravelnats.Install(func(cfg *laravelnats.Config) {
			if len(cfg.EventsSubjects) == 0 {
				cfg.EventsSubjects = []string{"payments.>"}
			}
			cfg.Subscriptions = []laravelnats.Subscription{
				laravelnats.Event[OrderProcessed]("orders.processed"),
				laravelnats.Event[PaymentReceived]("payments.received").Durable("payments"),
				laravelnats.Subscribe("prices.changed", forgetPrice).Fanout(),
				laravelnats.Reply("pricing.quote", quotePrice),
			}
		})},
		Configure: func(cfg *config.Config, env *config.Env) {
			cfg.App.Name = env.String("APP_NAME", "shop")
			cfg.App.Env = config.Environment(env.String("APP_ENV", string(config.Local)))
		},
		Listeners: []laravel.Listener{
			laravel.Listen(func(ctx context.Context, e OrderProcessed) error {
				slog.InfoContext(ctx, "order processed", "order_id", e.OrderID, "status", e.Status)
				return nil
			}),
			laravel.Listen(func(ctx context.Context, e PaymentReceived) error {
				slog.InfoContext(ctx, "payment received", "order_id", e.OrderID, "cents", e.Cents)
				return nil
			}),
		},
		Routes: laravel.Routes{
			Bare: func(route *routing.Router, cfg *config.Config) {
				route.Get("/order", placeOrder)
				route.Get("/price", changePrice)
				route.Get("/quote", shippingQuote)
			},
		},
	})
}

func placeOrder(r *web.Request) *web.Response {
	id, err := strconv.ParseInt(r.URL.Query().Get("id"), 10, 64)
	if err != nil {
		return web.Text("id must be a number\n").WithStatus(400)
	}
	if err := event.Dispatch(r, OrderCreated{OrderID: id}); err != nil {
		return web.Text(err.Error()).WithStatus(500)
	}

	return web.Text(fmt.Sprintf("published order %d to orders.created\n", id))
}

func changePrice(r *web.Request) *web.Response {
	cents, err := strconv.ParseInt(r.URL.Query().Get("cents"), 10, 64)
	if err != nil {
		return web.Text("cents must be a number\n").WithStatus(400)
	}
	e := PriceChanged{SKU: r.URL.Query().Get("sku"), Cents: cents}
	if err := event.Dispatch(r, e); err != nil {
		return web.Text(err.Error()).WithStatus(500)
	}

	return web.Text(fmt.Sprintf("published the price of %s to prices.changed\n", e.SKU))
}

func shippingQuote(r *web.Request) *web.Response {
	items, err := strconv.Atoi(r.URL.Query().Get("items"))
	if err != nil {
		return web.Text("items must be a number\n").WithStatus(400)
	}
	quote, err := laravelnats.Request[ShippingQuote](r, "shipping.quote", map[string]int{"items": items})
	if err != nil {
		return web.Text(err.Error() + "\n").WithStatus(502)
	}

	return web.Text(fmt.Sprintf("shipping %d items costs %d cents\n", quote.Items, quote.Cents))
}

func forgetPrice(ctx context.Context, e PriceChanged) error {
	prices.Delete(e.SKU)
	slog.InfoContext(ctx, "forgot the cached price", "sku", e.SKU)

	return nil
}

func quotePrice(ctx context.Context, req PriceRequest) (PriceQuote, error) {
	if req.SKU == "" {
		return PriceQuote{}, fmt.Errorf("the request has no sku")
	}
	cents := int64(1200)
	if cached, ok := prices.Load(req.SKU); ok {
		cents = cached.(int64)
	}
	prices.Store(req.SKU, cents)

	return PriceQuote{SKU: req.SKU, Cents: cents}, nil
}
