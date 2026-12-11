// Command basic queues jobs on NATS JetStream with laravelnats. It uses an
// embedded NATS server, so it needs nothing else installed. Run the web
// server and a worker in two terminals, from this directory:
//
//	go run . serve
//	go run . queue:work
//
// Then queue a job now and a job in 5 seconds:
//
//	curl 'localhost:8000/dispatch?message=hello'
//	curl 'localhost:8000/dispatch?message=later&delay=5s'
package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/queue"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

// Greet is a job that logs its message.
type Greet struct {
	Message string `json:"message"`
}

func (j Greet) Handle(ctx context.Context) error {
	slog.InfoContext(ctx, "greet ran", "message", j.Message)

	return nil
}

func main() {
	laravel.Run(laravel.Options{
		Packages: []laravel.Package{laravelnats.Install()},
		Configure: func(cfg *config.Config, env *config.Env) {
			cfg.App.Env = config.Environment(env.String("APP_ENV", string(config.Local)))
			cfg.Queue.Default = env.String("QUEUE_CONNECTION", "nats")
		},
		Jobs: []any{Greet{}},
		Routes: laravel.Routes{
			Bare: func(route *routing.Router, cfg *config.Config) {
				route.Get("/dispatch", dispatch)
			},
		},
	})
}

func dispatch(r *web.Request) *web.Response {
	var delay time.Duration
	if d := r.URL.Query().Get("delay"); d != "" {
		var err error
		if delay, err = time.ParseDuration(d); err != nil {
			return web.Text("delay must be a duration, such as 5s\n").WithStatus(400)
		}
	}
	job := Greet{Message: r.URL.Query().Get("message")}
	if _, err := queue.Delay(delay).Dispatch(r, job); err != nil {
		return web.Text(err.Error()).WithStatus(500)
	}

	return web.Text(fmt.Sprintf("queued %q to run in %s\n", job.Message, delay))
}
