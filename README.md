# laravel-nats

Native Laravel drivers powered by NATS, with first-class NATS messaging for Laravel applications.

Use either part on its own or both on the same connection in [Laravel for Go](https://go.laravel.com):

- [Laravel drivers](#laravel-drivers) let you queue a job, take a lock or share a session using Laravel's usual APIs. You don't need to choose a NATS subject or run a message listener.
- [NATS messaging](#nats-messaging) lets you publish, subscribe and request replies from services in any language. You don't need to switch your Laravel queue or cache to NATS.

Already have Laravel listeners? The optional [event bridge](#events-and-messaging) connects them to NATS. [Try the examples](#five-minute-quick-start) or [install the package](#installation) in your app.

## Five-minute quick start

With Go 1.27.5 or later, clone the repository and choose one example. Both start NATS automatically. Leave ports 8000 and 4222 free.

```sh
git clone --depth 1 https://github.com/danielmichaels/laravel-nats.git
cd laravel-nats
```

Open three terminals in `laravel-nats`. Run one line per terminal. Wait for `Server running` before running `curl`. Stop both processes with Ctrl+C before switching examples.

### Run a Laravel job

The [basic app](examples/basic/main.go) selects the `nats` queue and registers `Greet` in `laravel.Options.Jobs`. Start the web server and worker, then dispatch a job:

```sh
go -C examples/basic run . serve
go -C examples/basic run . queue:work
curl 'localhost:8000/dispatch?message=hello'
```

The worker logs `greet ran` with `message=hello`. You don't need `nats:listen` for a Laravel job.

### Exchange a live message

The [events app](examples/events/main.go) registers `Subscribe("prices.changed", forgetPrice)`. Start the listener and web server. Wait for the listener to print `Listening to 4 NATS subscriptions` before changing the price:

```sh
go -C examples/events run . nats:listen
go -C examples/events run . serve
curl 'localhost:8000/price?sku=mug&cents=1200'
```

The listener logs `forgot the cached price` with `sku=mug`. This part of the demo needs neither Python nor a queue worker. [Troubleshoot missing jobs or messages](docs/troubleshooting.md).

## Installation

laravel-nats v0.11.2 works with Laravel for Go v0.7.0 and includes both drivers and messaging. Use Go 1.27.5 or later.

```sh
go get github.com/danielmichaels/laravel-nats@v0.11.2
```

Import `laravelnats "github.com/danielmichaels/laravel-nats"` in `bootstrap/app.go` and register the package in `laravel.Options`.

```go
Packages: []laravel.Package{laravelnats.Install()},
```

Register `Install()` once. Add subscriptions and settings to that call. For an external server, use **nats-server 2.14 or later**. Enable JetStream for Laravel drivers and durable messaging. Live messaging alone works without it.

| Where you run the app | What to set |
| --- | --- |
| One app and its local workers | Leave `NATS_URL` unset. They share an [embedded server](docs/configuration.md#embedded-server). |
| Two apps exchanging messages | Start one shared server, for example `nats-server -js -a 127.0.0.1` locally. Set `NATS_URL=nats://127.0.0.1:4222` in both local apps. |
| Unrelated apps on one machine | Give each embedded server a distinct `NATS_EMBEDDED_PORT`. Different ports keep the apps separate. |
| Multiple hosts | Point every process at the [same cluster](#production). |

**Upgrading?** From [v0.10.0](docs/upgrading.md#upgrade-from-v0100), check `QueueLeases`. From [v0.9.0](docs/upgrading.md#upgrade-from-v090), migrate the outbox and stop old processes before starting new ones. From earlier releases, also read the [v0.9.0 upgrade notes](https://github.com/danielmichaels/laravel-nats/blob/v0.9.0/docs/messaging.md#upgrade-from-v080).

### Optional agent skill

`go get` doesn't install [the skill](.agents/skills/using-laravel-nats/SKILL.md) in your app. From the app root, copy it from the installed module. Releases through v0.11.0 don't include it.

```sh
module=$(go list -m -f '{{.Dir}}' github.com/danielmichaels/laravel-nats)
skill=.agents/skills/using-laravel-nats
mkdir -p "$skill" && install -m 644 "$module/$skill/SKILL.md" "$module/$skill/"*.go "$skill/"
```

List `using-laravel-nats` under Skills in `AGENTS.md` for NATS drivers and messaging. Commit the copied files with your app. Repeat the copy after upgrading laravel-nats and review the diff. Keep app-specific instructions in `AGENTS.md` so the copy won't overwrite them.

If you copied the v0.11.2 skill, change `OrderCreated` in `patterns.go` to use `OrderID int64` with the JSON name `order_id` before pairing it with the [publisher below](#publish-and-subscribe). The old `id` field silently receives zero.

## Laravel drivers

Select each driver independently in `.env`. Laravel decides when to run a job or expire a session. The drivers use JetStream to store the work and data.

### Queues

Set `QUEUE_CONNECTION=nats` in `.env` and start a worker with `go run . queue:work`. Dispatch a registered job as usual.

```go
_, err := queue.Delay(5*time.Second).Dispatch(ctx, Greet{Message: "hello"})
```

[Run the demo](examples/basic) to see how to define and register `Greet`. Jobs can run again if a worker stops before acknowledging them, so make them safe to retry.

[![A worker processes one job immediately and another after five seconds](examples/basic/demo/demo.gif)](examples/basic)

### Workflows, queued listeners and scheduled jobs

The same [queue driver](docs/queues.md#what-runs-on-the-queue) carries workflow steps, delayed jobs and work from queued listeners. Laravel still manages the workflow. The [workflow example](examples/workflow) keeps its progress in SQLite and sends jobs to workers through NATS.

### Cache and locks

Set `CACHE_STORE=nats` to [share values and locks across servers](examples/cache). You can keep using your existing queue driver.

```go
stats, err := cache.Remember(ctx, "stats", 30*time.Second, computeStats)
```

Use a lock to keep two servers from generating the same report at once. Set the lock lifetime longer than the expected run time. If another process holds the lock, `ran` is false.

```go
ran, err := cache.Lock("report", time.Minute).Run(ctx, generateReport)
```

### Sessions and feature flags

Set `SESSION_DRIVER=nats` and `FEATURE_STORE=nats` to [share sessions and feature flags across servers](examples/sessions). Either works without the other. In production, set `SESSION_ENCRYPT=true` so that NATS stores encrypted session data.

## NATS messaging

### Publish and subscribe

To tell a dashboard about a new order, choose a subject and publish the order. Any NATS client listening on `orders.created` can read `{"order_id":42}`.

```go
type OrderCreated struct {
	OrderID int64 `json:"order_id"`
}

err := laravelnats.Publish(ctx, "orders.created", OrderCreated{OrderID: 42})
```

In the dashboard app, register `UpdateDashboard` in its `Install` call. The handler receives a context and the decoded `OrderCreated` value.

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	cfg.Subscriptions = []laravelnats.Subscription{
		laravelnats.Subscribe("orders.created", UpdateDashboard),
	}
})
```

Set the [same `NATS_URL`](#installation) in both apps. Start `go run . nats:listen` in the dashboard app **before** publishing. `laravel dev` doesn't start the listener. Every live subscriber receives each order. Add `.Queue("dashboard")` to share orders across replicas. This is a NATS subscription group, separate from Laravel's job queue.

To scale a group of subscriptions on its own, [put it in a service](docs/messaging.md#run-services-separately) and run `nats:listen --service=billing`. Give the service a `Version` to see each instance in `nats micro ls` and `nats micro stats`.

Live subscribers miss messages while offline. For work that needs to survive downtime, use [durable publishing and subscriptions](docs/messaging.md#durable-subscriptions). Durable handlers can receive a message more than once. Try the [stream example](examples/stream) to replay stored price changes.

### Request and reply

To ask another service for an answer, use `Request`. The [events example](examples/events) gets a shipping quote from Python.

```go
reply, err := laravelnats.Request[ShippingQuote](ctx, "shipping.quote", map[string]int{"items": 3})
if err != nil {
	return err
}
fmt.Println(reply.Value, reply.Header.Get("X-Carrier"))
```

Use [`RequestMany`](docs/messaging.md#collect-several-replies) to collect quotes from several carriers. To answer requests in Laravel, register a [`Reply` handler](docs/messaging.md#request-and-reply).

## Events and messaging

A Laravel event normally stays in your application. Even a queued listener uses NATS only to carry a Laravel job when you select the NATS queue. Use the [event bridge](docs/events.md) when you want other applications to receive the event itself.

For example, if your shop already dispatches `OrderCreated`, add a publishing method to the event **instead of** calling `Publish` separately:

```go
func (OrderCreated) PublishOn() string { return "orders.created" }

err := event.Dispatch(ctx, OrderCreated{OrderID: 42})
```

The dashboard can keep its `Subscribe` handler. If it already has Laravel listeners for `OrderCreated`, register `laravelnats.Event[OrderCreated]("orders.created")` instead. The listener process dispatches the message locally without sending it back to NATS.

Use the [transactional outbox](docs/outbox.md) to save a message with the database change that caused it. It works with both explicit publishes and publishing events. [Test the exchange](docs/testing.md) against a real server inside your test.

## Examples

Each example has a recording and commands to run it. All need Go. The Python service also needs [uv](https://docs.astral.sh/uv/). Go excludes these separate modules from the installed package. For matching examples, run `go list -m github.com/danielmichaels/laravel-nats` in your app and select that tag in the [repository](https://github.com/danielmichaels/laravel-nats).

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

The embedded server is local to one host. For multiple hosts, connect every process to the same cluster. We recommend setting `cfg.Replicas = 3` in `Install` for production.

```dotenv
NATS_URL=nats://nats-1:4222,nats://nats-2:4222,nats://nats-3:4222
```

To set storage limits or replicas for each stream and bucket, such as on a hosted account that requires `max_bytes`, set its [native configuration](docs/configuration.md#configure-the-streams).

Review [permissions](docs/production.md#permissions) before granting access. Anyone who can publish to the queue subjects can submit jobs for your workers to run.

## Documentation

| Start here | Guides |
| --- | --- |
| Laravel drivers | [Queues and workflows](docs/queues.md), [cache and locks](docs/cache.md), [sessions](docs/sessions.md), [feature flags](docs/feature-flags.md) |
| NATS messaging | [Choose a pattern](docs/messaging.md), [durable subscriptions](docs/messaging.md#durable-subscriptions), [request and reply](docs/messaging.md#request-and-reply), [native NATS and JetStream clients](docs/configuration.md#access-the-connection) |
| Connect the two | [Laravel events](docs/events.md), [transactional outbox](docs/outbox.md), [testing](docs/testing.md) |
| Advanced HTTP and NATS architecture | [Look up an invoice](docs/application.md), [issue a credit safely](docs/application-writes.md) |
| Get help | [Troubleshooting](docs/troubleshooting.md), [upgrading](docs/upgrading.md) |
| Operations | [Configuration](docs/configuration.md), [clusters and credentials](docs/production.md#clusters), [permissions](docs/production.md#permissions), [tracing](docs/production.md#trace-listener-work), [deploy the listener](docs/production.md#deploy-the-listener) |

## License

laravel-nats is open source under the [MIT license](LICENSE).
