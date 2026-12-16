# laravel-nats

Queues, caching, sessions, feature flags and messaging for [Laravel for Go](https://go.laravel.com) using NATS and JetStream.

Run your first job with just Go. The app starts an embedded NATS server and shares it with your local workers. Set `NATS_URL` to connect to your own servers.

[![A worker processes one job immediately and another after five seconds](examples/basic/demo/demo.gif)](examples/basic)

[Run the demo](examples/basic) or pick the features you need. Each works independently.

- [Queues](docs/queues.md) support delayed jobs, deduplication and redelivery.
- [Cache and locks](docs/cache.md) let servers share cached values, rate limits and scheduler locks.
- [Sessions](docs/sessions.md) let any server handle a user's next request, without sticky sessions.
- [Feature flags](docs/feature-flags.md) keep each user's stored value the same on every server.
- [Messaging](docs/messaging.md) connects Laravel events and handlers to any NATS client using JSON. Subscribe to live updates, replay stored messages or request a reply.
- [Transactional outbox](docs/outbox.md) saves outgoing messages in the same transaction as your database changes.

## Installation

For Laravel for Go v0.3.0, choose the version that includes the features you need.

```sh
# Released queue driver
go get github.com/danielmichaels/laravel-nats@v0.2.0

# Or use main for the queue driver plus unreleased cache, session, feature flag, messaging and outbox support
go get github.com/danielmichaels/laravel-nats@main
```

Import `laravelnats "github.com/danielmichaels/laravel-nats"` in `bootstrap/app.go` and register the package in `laravel.Options`.

```go
Packages: []laravel.Package{laravelnats.Install()},
```

If you supply your own server, use **nats-server 2.14 or later**.

## Queues

Set `QUEUE_CONNECTION=nats` in `.env` and start a worker with `go run . queue:work`. Dispatch a registered job as usual.

```go
_, err := queue.Delay(5*time.Second).Dispatch(ctx, Greet{Message: "hello"})
```

The [basic example](examples/basic/main.go) shows how to define and register `Greet`. Jobs can run again if a worker stops before acknowledging them, so make them safe to retry.

## Cache and locks

Set `CACHE_STORE=nats` to [share values and locks across servers](examples/cache). You can keep using your existing queue driver.

```go
stats, err := cache.Remember(ctx, "stats", 30*time.Second, computeStats)
```

Use a lock to keep two servers from generating the same report at once. Set the lock lifetime longer than the expected run time. If another process holds the lock, `ran` is false.

```go
ran, err := cache.Lock("report", time.Minute).Run(ctx, generateReport)
```

## Sessions and feature flags

Set `SESSION_DRIVER=nats` and `FEATURE_STORE=nats` to [share sessions and feature flags across servers](examples/sessions). Either works without the other. In production, set `SESSION_ENCRYPT=true` so that NATS stores encrypted session data.

## Events and messaging

Add `PublishOn` to a Laravel event to send its JSON to other services.

```go
type OrderCreated struct {
	OrderID int64 `json:"order_id"`
}

func (OrderCreated) PublishOn() string { return "orders.created" }

err := event.Dispatch(ctx, OrderCreated{OrderID: 42})
```

A NATS client listening on `orders.created` can read `{"order_id":42}`. To handle that message in another Laravel app, register a handler in its `Install` call.

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	cfg.Subscriptions = []laravelnats.Subscription{
		laravelnats.Subscribe("orders.created", UpdateDashboard),
	}
})
```

Run `go run . nats:listen` in a separate terminal. Give each app a distinct `APP_NAME` and point both apps at the same NATS server. `laravel dev` doesn't start the listener.

Live subscribers miss messages while offline. For work that needs to survive downtime, use [durable publishing and subscriptions](docs/messaging.md#durable-subscriptions). Durable handlers can receive a message more than once. Try the [stream example](examples/stream) to replay stored price changes.

To ask another service for an answer, use `Request`. The [events example](examples/events) gets a shipping quote from Python.

```go
quote, err := laravelnats.Request[ShippingQuote](ctx, "shipping.quote", map[string]int{"items": 3})
```

## Examples

Each example has a recording and commands to run it. All need Go. The Python service also needs [uv](https://docs.astral.sh/uv/).

| Example | What you'll see | Version |
| --- | --- | --- |
| [Basic](examples/basic) | Run a job now and another in five seconds | v0.2.0 |
| [Deduplication](examples/dedupe) | Dispatch three times and run once | v0.2.0 |
| [Workflow](examples/workflow) | Wait for a decision, sleep and run a scheduled job | v0.2.0 |
| [Cache](examples/cache) | Share locks, rate limits and scheduled tasks across two servers | Local checkout |
| [Sessions](examples/sessions) | Share a session and a feature flag across two servers | Local checkout |
| [Events](examples/events) | Exchange events and requests with Python | Local checkout |
| [Stream](examples/stream) | Replay stored messages and handle slow consumers | Local checkout |
| [Outbox](examples/outbox) | Commit an order while NATS is offline | Local checkout |

Run one example at a time. They all use port 8000. To reset an example's NATS data, stop it and remove its `storage/nats` directory.

## Production

The embedded server is local to one host. For multiple hosts, connect every process to the same cluster. We recommend three replicas in production.

```dotenv
NATS_URL=nats://nats-1:4222,nats://nats-2:4222,nats://nats-3:4222
NATS_QUEUE_REPLICAS=3
```

Review [permissions](docs/production.md#permissions) before granting access. Anyone who can publish to the queue subjects can submit jobs for your workers to run.

## Documentation

- [Configuration](docs/configuration.md) — environment variables, embedded server and direct NATS access
- [Queues](docs/queues.md) — durability, scheduling, leases and queue sizes
- [Cache and locks](docs/cache.md) — key storage, expiry and lock behaviour
- [Sessions](docs/sessions.md) — encryption, expiry, logout and limits
- [Feature flags](docs/feature-flags.md) — stored values, bulk changes and limits
- [Messaging](docs/messaging.md) — choosing a pattern, subscriptions, replay and request/reply
- [Transactional outbox](docs/outbox.md) — retries, delivery and database requirements
- [Production](docs/production.md) — clusters, authentication, permissions and listener deployment
