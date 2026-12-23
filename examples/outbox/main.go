// Command outbox places orders in a SQLite database and publishes each one
// to NATS through the transactional outbox, which .env turns on with
// NATS_OUTBOX=true. An order placed while NATS is down waits in the
// nats_outbox table, and the outbox relay publishes it when NATS is back.
// It uses a NATS server of its own, so that NATS can stop while the app
// runs. From this directory, run NATS, migrate, and run the web server and
// the listener, each in its own terminal:
//
//	go run github.com/nats-io/nats-server/v2 -a 127.0.0.1 -js -sd storage/nats
//	go run . migrate
//	go run . serve
//	go run . nats:listen
//
// Place an order. Then stop NATS, place another, look at the outbox, stop
// the web server, and start NATS again:
//
//	curl 'localhost:8000/order?ref=A1&sku=mug'
//	curl 'localhost:8000/order?ref=A2&sku=pen'
//	curl 'localhost:8000/outbox'
package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/event"
	"go.laravel.com/routing"
	"go.laravel.com/schema"
	"go.laravel.com/web"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

// OrderPlaced is a durable publish to orders.placed, so its outbox row is
// deleted only after the LARAVEL_EVENTS stream stores it. Its MessageID
// lets the stream drop a copy that the outbox sends again. It uses Ref
// because OrderID changes when a client places the order again.
type OrderPlaced struct {
	OrderID int64  `json:"order_id"`
	Ref     string `json:"ref"`
	SKU     string `json:"sku"`
}

func (OrderPlaced) PublishDurableOn() string { return "orders.placed" }

func (e OrderPlaced) MessageID() string { return "order-placed-" + e.Ref }

var createOrders = db.Migration{
	Name: "2026_12_15_000001_create_orders_table",
	Run: func(ctx context.Context) error {
		return schema.Create(ctx, "orders", func(table *schema.Blueprint) {
			table.ID()
			table.String("ref").Unique()
			table.String("sku")
		})
	},
}

func main() {
	laravel.Run(laravel.Options{
		Packages: []laravel.Package{laravelnats.Install(func(cfg *laravelnats.Config) {
			cfg.EventsStream.Subjects = []string{"orders.>"}
			cfg.Subscriptions = []laravelnats.Subscription{
				laravelnats.Subscribe("orders.placed", shipOrder).Durable("shipping"),
			}
		})},
		Drivers:    []db.Driver{sqlite.Driver},
		Migrations: []db.Migration{createOrders},
		Configure: func(cfg *config.Config, env *config.Env) {
			cfg.App.Name = env.String("APP_NAME", "shop")
			cfg.App.Env = config.Environment(env.String("APP_ENV", string(config.Local)))
		},
		Routes: laravel.Routes{
			Bare: func(route *routing.Router, cfg *config.Config) {
				route.Get("/order", placeOrder)
				route.Get("/outbox", showOutbox)
			},
		},
	})
}

// placeOrder writes the order and its OrderPlaced message in one
// transaction, so the message exists exactly when the order does. An error
// can hide a commit whose reply was lost, so a client tries again with the
// same ref and gets the order that the first attempt saved.
func placeOrder(r *web.Request) *web.Response {
	ref, sku := r.URL.Query().Get("ref"), r.URL.Query().Get("sku")
	if ref == "" || sku == "" {
		return web.Text("ref and sku are required, such as ?ref=A1&sku=mug\n").WithStatus(400)
	}
	id, err := db.TransactionValue(r, func(ctx context.Context) (int64, error) {
		id, err := db.Table("orders").InsertGetID(ctx, db.Values{"ref": ref, "sku": sku})
		if err != nil {
			return 0, err
		}
		return id, event.Dispatch(ctx, OrderPlaced{OrderID: id, Ref: ref, SKU: sku})
	})
	if db.IsUniqueViolation(err) {
		return existingOrder(r, ref, sku)
	}
	if err != nil {
		return web.Text(err.Error() + "\n").WithStatus(500)
	}

	return web.Text(fmt.Sprintf("placed order %d\n", id))
}

func existingOrder(r *web.Request, ref, sku string) *web.Response {
	type order struct {
		ID  int64  `db:"id"`
		SKU string `db:"sku"`
	}
	saved, err := db.Table("orders").Select("id", "sku").WhereEq("ref", ref).First[order](r)
	if err != nil {
		return web.Text(err.Error() + "\n").WithStatus(500)
	}
	if saved.SKU != sku {
		return web.Text(fmt.Sprintf("ref %s belongs to an order for another sku\n", ref)).WithStatus(409)
	}

	return web.Text(fmt.Sprintf("already placed order %d\n", saved.ID))
}

// outboxRow is a message that waits in the nats_outbox table.
type outboxRow struct {
	ID          int64     `db:"id"`
	Subject     string    `db:"subject"`
	Durable     bool      `db:"durable"`
	Attempts    int       `db:"attempts"`
	AvailableAt time.Time `db:"available_at"`
}

func showOutbox(r *web.Request) *web.Response {
	rows, err := db.Table("nats_outbox").Select("id", "subject", "durable", "attempts", "available_at").OrderBy("id").Get[outboxRow](r)
	if err != nil {
		return web.Text(err.Error() + "\n").WithStatus(500)
	}
	text := fmt.Sprintf("messages in the outbox: %d\n", len(rows))
	for _, row := range rows {
		publish := "core"
		if row.Durable {
			publish = "durable"
		}
		text += fmt.Sprintf("message %d to %s: %s publish, %d failed attempts, next try at %s UTC\n", row.ID, row.Subject, publish, row.Attempts, row.AvailableAt.UTC().Format(time.TimeOnly))
	}

	return web.Text(text)
}

func shipOrder(ctx context.Context, e OrderPlaced) error {
	slog.InfoContext(ctx, "shipping the order", "order_id", e.OrderID, "sku", e.SKU)

	return nil
}
