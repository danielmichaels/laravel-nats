# laravel-nats

[![Go Reference](https://pkg.go.dev/badge/github.com/danielmichaels/laravel-nats.svg)](https://pkg.go.dev/github.com/danielmichaels/laravel-nats) [![CI](https://github.com/danielmichaels/laravel-nats/actions/workflows/ci.yml/badge.svg)](https://github.com/danielmichaels/laravel-nats/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

_Native Laravel drivers powered by NATS, with first-class NATS messaging for [Laravel for Go](https://go.laravel.com) applications._

**[Queues](docs/queues.md) · [Cache](docs/cache.md) · [Sessions](docs/sessions.md) · [Messaging](docs/messaging.md) · [Events](docs/events.md) · [Production](docs/production.md) · [Troubleshooting](docs/troubleshooting.md)**

[![A worker processes one job immediately and another after five seconds](examples/basic/demo/demo.gif)](examples/basic)

## Why

- Laravel developers keep the usual queue, cache, lock, session and feature flag APIs. Change one line in `.env` and NATS stores the data. You don't choose subjects or run a listener.
- NATS users publish, subscribe and request replies with typed Go handlers, and talk to services in any language. You don't need to move your queue or cache to NATS.
- Use either part on its own, or both on one connection. In development, an embedded NATS server starts with your app.

## Installation

laravel-nats v0.11.2 works with Laravel for Go v0.7.0 and includes both drivers and messaging. Use Go 1.27.5 or later.

```sh
go get github.com/danielmichaels/laravel-nats@v0.11.2
```

Register the package once in `bootstrap/app.go`. Add subscriptions and settings to that call.

```go
import laravelnats "github.com/danielmichaels/laravel-nats"

Packages: []laravel.Package{laravelnats.Install()},
```

Then set `QUEUE_CONNECTION=nats` in `.env` and run `go run . queue:work`. Your jobs now run on NATS.

| Where you run the app | What to set |
| --- | --- |
| One app and its local workers | Nothing. They share an [embedded server](docs/configuration.md#embedded-server). |
| Two apps exchanging messages | Start one server, such as `nats-server -js -a 127.0.0.1`, and set `NATS_URL=nats://127.0.0.1:4222` in both apps. |
| Unrelated apps on one machine | A distinct `NATS_EMBEDDED_PORT` for each app. |
| Multiple hosts | The [same cluster](docs/production.md#clusters) for every process. |

An external server must be **nats-server 2.14 or later**, with JetStream for the drivers and durable messaging.

**Upgrading?** Read the [upgrade notes](docs/upgrading.md). From releases before v0.9.0, also read the [v0.9.0 notes](https://github.com/danielmichaels/laravel-nats/blob/v0.9.0/docs/messaging.md#upgrade-from-v080).

## Laravel drivers

Select each driver on its own in `.env`. Laravel decides when to run a job or expire a session. NATS stores the work and data.

| Driver | `.env` | Guide |
| --- | --- | --- |
| Queues, workflows, queued listeners | `QUEUE_CONNECTION=nats` | [Queues](docs/queues.md) |
| Cache and locks | `CACHE_STORE=nats` | [Cache](docs/cache.md) |
| Sessions | `SESSION_DRIVER=nats` | [Sessions](docs/sessions.md) |
| Feature flags | `FEATURE_STORE=nats` | [Feature flags](docs/feature-flags.md) |

```go
_, err := queue.Delay(5*time.Second).Dispatch(ctx, Greet{Message: "hello"})
ran, err := cache.Lock("report", time.Minute).Run(ctx, generateReport)
```

A job can run again if a worker stops before it acknowledges the job, so make jobs safe to retry. In production, set `SESSION_ENCRYPT=true`.

## NATS messaging

Publish an order. Any NATS client that listens on `orders.created` reads `{"order_id":42}`.

```go
type OrderCreated struct {
	OrderID int64 `json:"order_id"`
}

err := laravelnats.Publish(ctx, "orders.created", OrderCreated{OrderID: 42})
```

Receive it in another app. Start `go run . nats:listen` **before** you publish. `laravel dev` doesn't start the listener.

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	cfg.Subscriptions = []laravelnats.Subscription{
		laravelnats.Subscribe("orders.created", UpdateDashboard),
	}
})
```

Ask another service for an answer:

```go
reply, err := laravelnats.Request[ShippingQuote](ctx, "shipping.quote", map[string]int{"items": 3})
```

Live subscribers miss messages while offline. Use [durable subscriptions](docs/messaging.md#durable-subscriptions) for work that must survive downtime. To send existing Laravel events to NATS, use the [event bridge](docs/events.md). To save a message with the database change that caused it, use the [outbox](docs/outbox.md).

## Examples

Each example has a recording and the commands to run it. Clone the repository and run one example at a time. They all use port 8000.

```sh
git clone --depth 1 https://github.com/danielmichaels/laravel-nats.git
```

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

## Agent skill

The [using-laravel-nats skill](.agents/skills/using-laravel-nats/SKILL.md) teaches your coding agent this package. `go get` doesn't install it. Copy it from the app root, then list `using-laravel-nats` under Skills in `AGENTS.md`:

```sh
module=$(go list -m -f '{{.Dir}}' github.com/danielmichaels/laravel-nats)
skill=.agents/skills/using-laravel-nats
mkdir -p "$skill" && install -m 644 "$module/$skill/SKILL.md" "$module/$skill/"*.go "$skill/"
```

Copy it again after each upgrade and review the diff. If you copied the v0.11.2 skill, change `OrderCreated` in `patterns.go` to `OrderID int64` with the JSON name `order_id`.

## Documentation

| Start here | Guides |
| --- | --- |
| Laravel drivers | [Queues and workflows](docs/queues.md), [cache and locks](docs/cache.md), [sessions](docs/sessions.md), [feature flags](docs/feature-flags.md) |
| NATS messaging | [Choose a pattern](docs/messaging.md), [durable subscriptions](docs/messaging.md#durable-subscriptions), [request and reply](docs/messaging.md#request-and-reply), [native NATS and JetStream clients](docs/configuration.md#access-the-connection) |
| Connect the two | [Laravel events](docs/events.md), [transactional outbox](docs/outbox.md), [testing](docs/testing.md) |
| Advanced HTTP and NATS architecture | [Look up an invoice](docs/application.md), [issue a credit safely](docs/application-writes.md) |
| Run in production | [Configuration](docs/configuration.md), [clusters](docs/production.md#clusters), [permissions](docs/production.md#permissions), [deploy the listener](docs/production.md#deploy-the-listener) |
| Get help | [Troubleshooting](docs/troubleshooting.md), [upgrading](docs/upgrading.md) |

## License

laravel-nats is open source under the [MIT license](LICENSE).
