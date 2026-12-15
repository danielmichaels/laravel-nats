// Command cache keeps its cache, locks, and rate limits in NATS with
// laravelnats. It uses an embedded NATS server and no NATS queue, so it
// needs only Go. From this directory, run two web servers in two
// terminals, as two servers behind a load balancer would:
//
//	go run . serve
//	SERVER_PORT=8001 go run . serve
//
// The first request computes the stats slowly, and the other server reads
// them from the cache:
//
//	curl localhost:8000/stats
//	curl localhost:8001/stats
//
// One report runs at a time across both servers, and both count one rate
// limit:
//
//	curl localhost:8000/report & curl localhost:8001/report
//	for i in 1 2 3 4 5 6; do curl localhost:800$((i % 2))/ping; done
//
// Run the scheduler in two more terminals. Each minute, one of them sends
// the digest and the other skips it:
//
//	go run . schedule:work
//	go run . schedule:work
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/config"
	"go.laravel.com/rate"
	"go.laravel.com/routing"
	"go.laravel.com/schedule"
	"go.laravel.com/web"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

// Stats is what /stats caches.
type Stats struct {
	Orders     int    `json:"orders"`
	ComputedBy int    `json:"computed_by"`
	ComputedAt string `json:"computed_at"`
}

func main() {
	laravel.Run(laravel.Options{
		Packages: []laravel.Package{laravelnats.Install()},
		Configure: func(cfg *config.Config, env *config.Env) {
			cfg.App.Env = config.Environment(env.String("APP_ENV", string(config.Local)))
			cfg.Cache.Store = env.String("CACHE_STORE", "nats")
		},
		Routes: laravel.Routes{
			Bare: func(route *routing.Router, cfg *config.Config) {
				route.Get("/stats", stats)
				route.Get("/report", report)
				route.Get("/ping", ping)
			},
		},
		Listeners: []laravel.Listener{laravel.Listen(digestSkipped)},
		Schedule: func(ctx context.Context, s *schedule.Schedule) {
			s.Call("digest", func(ctx context.Context) error {
				slog.InfoContext(ctx, "digest sent", "pid", os.Getpid())
				return nil
			}).EveryMinute().OnOneRunner().WithoutOverlapping()
		},
	})
}

// digestSkipped logs the scheduler that another scheduler beat to the
// digest.
func digestSkipped(ctx context.Context, e schedule.TaskSkipped) error {
	if e.Task.Name == "digest" {
		slog.InfoContext(ctx, "digest skipped", "pid", os.Getpid())
	}

	return nil
}

// stats takes 2 seconds to compute, and then comes from the cache for 30
// seconds, on every server.
func stats(r *web.Request) *web.Response {
	start := time.Now()
	s, err := cache.Remember(r, "stats", 30*time.Second, func(ctx context.Context) (Stats, error) {
		time.Sleep(2 * time.Second)
		return Stats{Orders: 42, ComputedBy: os.Getpid(), ComputedAt: time.Now().Format(time.TimeOnly)}, nil
	})
	if err != nil {
		return web.Fail(err)
	}

	return web.Text(fmt.Sprintf("%d orders, computed by process %d at %s, served by process %d in %s\n",
		s.Orders, s.ComputedBy, s.ComputedAt, os.Getpid(), time.Since(start).Round(time.Millisecond)))
}

// report takes 5 seconds, and a request on any server that arrives while
// it runs gets a message instead.
func report(r *web.Request) *web.Response {
	ran, err := cache.Lock("report", time.Minute).Run(r, func(ctx context.Context) error {
		time.Sleep(5 * time.Second)
		return nil
	})
	if err != nil {
		return web.Fail(err)
	}
	if !ran {
		return web.Text(fmt.Sprintf("process %d: another server is generating the report\n", os.Getpid()))
	}

	return web.Text(fmt.Sprintf("process %d: report generated\n", os.Getpid()))
}

// ping allows 5 requests a minute from each address, across all servers.
func ping(r *web.Request) *web.Response {
	quota, err := rate.Attempt(r, "ping:"+r.IP(), rate.PerMinute(5))
	if limited, ok := errors.AsType[*rate.TooManyAttemptsError](err); ok {
		return web.Text(fmt.Sprintf("process %d: too many pings, try again in %s\n", os.Getpid(), limited.RetryAfter.Round(time.Second))).
			WithStatus(http.StatusTooManyRequests)
	}
	if err != nil {
		return web.Fail(err)
	}

	return web.Text(fmt.Sprintf("process %d: pong, %d left this minute\n", os.Getpid(), quota.Remaining))
}
