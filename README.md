# laravel-nats

Queues, caching, sessions, feature flags and messaging for [Laravel for Go](https://go.laravel.com) using NATS and JetStream.

Run your first job with just Go. The app starts an embedded NATS server and shares it with your local workers. Set `NATS_URL` to connect to your own servers.

[![A worker processes one job immediately and another after five seconds](examples/basic/demo/demo.gif)](examples/basic)

[Run the demo](examples/basic) or pick the features you need. Each works independently.

- [Queues](docs/queues.md) support delayed jobs, deduplication and redelivery.
- [Cache and locks](docs/cache.md) let servers share cached values, rate limits and scheduler locks.
- [Sessions](docs/sessions.md) let any server handle a user's next request, without sticky sessions.
- [Feature flags](docs/feature-flags.md) keep each user's stored value the same on every server.
- [Messaging](docs/messaging.md) connects Laravel events and handlers to any NATS client using JSON or raw bytes. Subscribe to live updates, replay stored messages or request a reply.
- [Transactional outbox](docs/outbox.md) saves outgoing messages in the same transaction as your database changes.

## Installation

laravel-nats v0.9.0 works with Laravel for Go v0.5.0 and includes every feature above.

```sh
go get github.com/danielmichaels/laravel-nats@v0.9.0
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

To expose one operation to another process, see [Call the same operation from HTTP and NATS](docs/application.md). The invoice example starts with a local Laravel call and moves the lookup behind a named service without changing the HTTP route. It then protects a credit write from a local route, a native client and a thin ingress, with idempotency keys, the outbox and durable consumers.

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

Point both apps at the same NATS server and run `go run . nats:listen` in a separate terminal. `laravel dev` doesn't start the listener. Every live subscriber receives each order. Add `.Queue("dashboard")` to share orders across dashboard replicas.

To scale a group of subscriptions on its own, [put it in a service](docs/messaging.md#run-services-separately) and run `nats:listen --service=billing`. Give the service a `Version` to see each instance in `nats micro ls` and `nats micro stats`.

Live subscribers miss messages while offline. For work that needs to survive downtime, use [durable publishing and subscriptions](docs/messaging.md#durable-subscriptions). Durable handlers can receive a message more than once. Try the [stream example](examples/stream) to replay stored price changes.

**Upgrading to v0.9.0?** `APP_NAME` no longer controls delivery. Live `Subscribe` and `Event` fan out, replies join `q`, and JetStream uses the durable name you give it. [Check your groups and consumer names before upgrading](docs/messaging.md#upgrade-from-v080) to avoid duplicate work or losing your place in a stream.

To ask another service for an answer, use `Request`. The [events example](examples/events) gets a shipping quote from Python.

```go
reply, err := laravelnats.Request[ShippingQuote](ctx, "shipping.quote", map[string]int{"items": 3})
if err != nil {
	return err
}
fmt.Println(reply.Value, reply.Header.Get("X-Carrier"))
```

Use `RequestMany` to collect quotes from up to three carriers, each in a different queue group:

```go
replies, err := laravelnats.RequestMany[ShippingQuote](ctx, "shipping.quote", map[string]int{"items": 3},
	laravelnats.MaxReplies(3), laravelnats.Stall(250*time.Millisecond))
if err != nil {
	return err
}
for r, err := range replies {
	if err != nil {
		return err
	}
	fmt.Println(r.Value, r.Header.Get("X-Carrier"))
}
```

## Examples

Each example has a recording and commands to run it. All need Go. The Python service also needs [uv](https://docs.astral.sh/uv/).

| Example | What you'll see |
| --- | --- |
| [Basic](examples/basic) | Run a job now and another in five seconds |
| [Deduplication](examples/dedupe) | Dispatch three times and run once |
| [Workflow](examples/workflow) | Wait for a decision, sleep, queue email and run a scheduled job |
| [Cache](examples/cache) | Share locks, rate limits and scheduled tasks across two servers |
| [Sessions](examples/sessions) | Share a session and a feature flag across two servers |
| [Events](examples/events) | Exchange events and requests with Python |
| [Stream](examples/stream) | Replay stored messages and handle slow consumers |
| [Outbox](examples/outbox) | Commit an order while NATS is offline |

Run one example at a time. They all use port 8000. To reset an example's NATS data, stop it and remove its `storage/nats` directory.

## Production

The embedded server is local to one host. For multiple hosts, connect every process to the same cluster. We recommend setting `cfg.Driver.Replicas = 3` in `Install` for production.

```dotenv
NATS_URL=nats://nats-1:4222,nats://nats-2:4222,nats://nats-3:4222
```

To set storage limits or replicas for each stream and bucket, such as on a hosted account that requires `max_bytes`, use the [configuration callbacks](docs/configuration.md#configure-the-streams).

Review [permissions](docs/production.md#permissions) before granting access. Anyone who can publish to the queue subjects can submit jobs for your workers to run.

## Documentation

- [Configuration](docs/configuration.md) — environment variables, embedded server and direct NATS access
- [Queues](docs/queues.md) — durability, scheduling, leases and queue sizes
- [Cache and locks](docs/cache.md) — key storage, expiry and lock behaviour
- [Sessions](docs/sessions.md) — encryption, expiry, logout and limits
- [Feature flags](docs/feature-flags.md) — stored values, bulk changes and limits
- [Messaging](docs/messaging.md) — choosing a pattern, subscriptions, replay and request/reply
- [Transactional outbox](docs/outbox.md) — retries, delivery and database requirements
- [Testing](docs/testing.md) — a real NATS server inside your tests
- [Production](docs/production.md) — clusters, authentication, permissions and listener deployment

## License

laravel-nats is open source under the [MIT license](LICENSE).
