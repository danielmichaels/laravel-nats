// Command stream shows what the LARAVEL_EVENTS stream adds to a
// subscription: every nats:listen process gets every stored price change,
// a new process replays the recent ones, a new consumer replays them all,
// and EventsMaxAge sets how long the stream keeps them. A catalog
// snapshot that no stream stores shows what happens when a subscription
// falls behind. It uses an embedded NATS server, so it needs only Go. From
// this directory, start the web server and change a price:
//
//	go run . serve
//	curl 'localhost:8000/price?sku=mug&cents=1200'
//
// A minute later, change two more prices, and run nats:listen in two more
// terminals, one after the other:
//
//	curl 'localhost:8000/price?sku=mug&cents=1300'
//	curl 'localhost:8000/price?sku=pen&cents=250'
//	go run . nats:listen
//
// Then change a price, send catalog snapshots, and look at the stream:
//
//	curl 'localhost:8000/price?sku=mug&cents=1300'
//	curl 'localhost:8000/catalog?count=100'
//	curl 'localhost:8000/stream'
package main

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/event"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

// PriceChanged is a durable publish to prices.changed, so the dispatch
// waits until the LARAVEL_EVENTS stream stores it.
type PriceChanged struct {
	SKU   string `json:"sku"`
	Cents int64  `json:"cents"`
}

func (PriceChanged) PublishDurableOn() string { return "prices.changed" }

// CatalogSnapshot is the whole catalog, about 1 MB, which sendCatalog
// sends to catalog.snapshot with a core publish. No stream stores it.
type CatalogSnapshot struct {
	Products string `json:"products"`
}

func main() {
	started := time.Now()
	laravel.Run(laravel.Options{
		Packages: []laravel.Package{laravelnats.Install(func(cfg *laravelnats.Config) {
			cfg.EventsSubjects = []string{"prices.>"}
			cfg.EventsMaxAge = 7 * 24 * time.Hour
			cfg.Subscriptions = []laravelnats.Subscription{
				// Each process keeps its own cache, and warms it with the
				// prices of the minute before it started.
				laravelnats.Subscribe("prices.changed", cachePrice).Durable("prices").Fanout().
					Configure(func(c *jetstream.ConsumerConfig) {
						from := started.Add(-time.Minute)
						c.DeliverPolicy, c.OptStartTime = jetstream.DeliverByStartTimePolicy, &from
					}),
				// The history replays every stored price once, the first
				// time any process runs, and then goes on with new ones.
				laravelnats.Subscribe("prices.changed", recordPrice).Durable("price-history"),
				laravelnats.Subscribe("catalog.snapshot", loadCatalog),
			}
		})},
		Configure: func(cfg *config.Config, env *config.Env) {
			cfg.App.Name = env.String("APP_NAME", "shop")
			cfg.App.Env = config.Environment(env.String("APP_ENV", string(config.Local)))
		},
		Routes: laravel.Routes{
			Bare: func(route *routing.Router, cfg *config.Config) {
				route.Get("/price", changePrice)
				route.Get("/catalog", sendCatalog)
				route.Get("/stream", describeStream)
			},
		},
	})
}

func changePrice(r *web.Request) *web.Response {
	cents, err := strconv.ParseInt(r.URL.Query().Get("cents"), 10, 64)
	if err != nil {
		return web.Text("cents must be a number\n").WithStatus(400)
	}
	e := PriceChanged{SKU: r.URL.Query().Get("sku"), Cents: cents}
	if err := event.Dispatch(r, e); err != nil {
		return web.Text(err.Error() + "\n").WithStatus(500)
	}

	return web.Text(fmt.Sprintf("stored the price of %s in LARAVEL_EVENTS\n", e.SKU))
}

func sendCatalog(r *web.Request) *web.Response {
	count, err := strconv.Atoi(r.URL.Query().Get("count"))
	if err != nil {
		return web.Text("count must be a number\n").WithStatus(400)
	}
	snapshot := CatalogSnapshot{Products: strings.Repeat("x", 1_000_000)}
	for range count {
		if err := laravelnats.Publish(r, "catalog.snapshot", snapshot); err != nil {
			return web.Text(err.Error() + "\n").WithStatus(500)
		}
	}

	return web.Text(fmt.Sprintf("published %d catalog snapshots to catalog.snapshot\n", count))
}

func describeStream(r *web.Request) *web.Response {
	nc, err := laravelnats.Connection(r)
	if err != nil {
		return web.Text(err.Error() + "\n").WithStatus(500)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return web.Text(err.Error() + "\n").WithStatus(500)
	}
	stream, err := js.Stream(r, "LARAVEL_EVENTS")
	if err != nil {
		return web.Text(err.Error() + "\n").WithStatus(500)
	}
	info := stream.CachedInfo()

	return web.Text(fmt.Sprintf("LARAVEL_EVENTS keeps messages for %s, and has %d now\n", info.Config.MaxAge, info.State.Msgs))
}

func cachePrice(ctx context.Context, e PriceChanged) error {
	slog.InfoContext(ctx, "cached the price", "sku", e.SKU, "cents", e.Cents)

	return nil
}

func recordPrice(ctx context.Context, e PriceChanged) error {
	slog.InfoContext(ctx, "recorded the price in the history", "sku", e.SKU, "cents", e.Cents)

	return nil
}

// loadCatalog takes 100 ms for each snapshot, so a burst of them falls
// behind, and the client drops the ones past its limit of 64 MB.
func loadCatalog(ctx context.Context, _ CatalogSnapshot) error {
	time.Sleep(100 * time.Millisecond)

	return nil
}
