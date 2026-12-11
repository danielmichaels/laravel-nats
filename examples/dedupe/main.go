// Command dedupe ships an order once, however many times it is dispatched.
// Each dispatch gives the job a deduplication ID, and the NATS stream drops
// a job whose ID it stored in the last 5 minutes. It uses an embedded NATS
// server, so it needs nothing else installed. Run the web server and a
// worker in two terminals, from this directory:
//
//	go run . serve
//	go run . queue:work
//
// Then ship order 42 three times, and order 43 once:
//
//	curl 'localhost:8000/ship?order=42'
//	curl 'localhost:8000/ship?order=42'
//	curl 'localhost:8000/ship?order=42'
//	curl 'localhost:8000/ship?order=43'
//
// The worker logs "order shipped" once for each order.
package main

import (
	"context"
	"fmt"
	"log/slog"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/queue"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

// ShipOrder is a job that ships an order.
type ShipOrder struct {
	Order string `json:"order"`
}

func (j ShipOrder) Handle(ctx context.Context) error {
	slog.InfoContext(ctx, "order shipped", "order", j.Order)

	return nil
}

func main() {
	laravel.Run(laravel.Options{
		Packages: []laravel.Package{laravelnats.Install()},
		Configure: func(cfg *config.Config, env *config.Env) {
			cfg.App.Env = config.Environment(env.String("APP_ENV", string(config.Local)))
			cfg.Queue.Default = env.String("QUEUE_CONNECTION", "nats")
		},
		Jobs: []any{ShipOrder{}},
		Routes: laravel.Routes{
			Bare: func(route *routing.Router, cfg *config.Config) {
				route.Get("/ship", ship)
			},
		},
	})
}

func ship(r *web.Request) *web.Response {
	order := r.URL.Query().Get("order")
	if order == "" {
		return web.Text("order is required, such as ?order=42\n").WithStatus(400)
	}
	job := ShipOrder{Order: order}
	if _, err := queue.DeduplicationID("ship-order-"+order).Dispatch(r, job); err != nil {
		return web.Text(err.Error()).WithStatus(500)
	}

	return web.Text(fmt.Sprintf("dispatched order %s\n", order))
}
