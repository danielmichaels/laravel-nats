# laravel-nats

A NATS JetStream queue driver and cache store for [Laravel for Go](https://go.laravel.com) v0.3.0. It needs **nats-server 2.14 or later**. Older servers aren't supported: the package doesn't check the server's version, so on an older server features fail or misbehave, such as a cache bucket that never removes expired keys.

```go
// bootstrap/app.go
Packages: []laravel.Package{laravelnats.Install()},
```

```shell
QUEUE_CONNECTION=nats
CACHE_STORE=nats
```

Each works without the other, so you can keep the queue on `database` and the cache on NATS, or the reverse. See [Cache and locks](#cache-and-locks).

Without `NATS_URL`, the application runs an embedded NATS server, so development needs nothing else installed. Set `NATS_URL` to use your own servers. We recommend a cluster with `NATS_QUEUE_REPLICAS=3` as a minimum in production. When each process connects, it logs whether the server is embedded or which server it reached, and how many replicas the stream has:

```text
INFO the nats queue connection is ready server=nats://nats-1:4222 stream=LARAVEL_QUEUES replicas=3
```

| Variable | Sets | Default |
| --- | --- | --- |
| `NATS_URL` | The servers, separated by commas | None, so an embedded server runs |
| `NATS_EMBEDDED_PORT` | The embedded server's loopback port | `4222` |
| `NATS_EMBEDDED_DIR` | Where the embedded server keeps jobs | `storage/nats` |
| `NATS_QUEUE` | The connection's default queue | `default` |
| `NATS_QUEUE_STREAM` | The stream. The lease bucket is `<stream>_LEASES` | `LARAVEL_QUEUES` |
| `NATS_QUEUE_SUBJECT` | The subject prefix | `laravel.queues` |
| `NATS_QUEUE_REPLICAS` | Replicas of the queue's stream and bucket, and of the cache bucket | `1` |
| `NATS_QUEUE_BLOCK_FOR` | Seconds an idle `Reserve` waits for a push | `0` |
| `NATS_CACHE_BUCKET` | The cache's key-value bucket | `LARAVEL_CACHE` |

You can also build a driver yourself with `laravelnats.New(nc, laravelnats.Options{...})` and add it to `laravel.Options.QueueConnections`.

To use NATS directly, call `laravelnats.Connection(ctx)`. It returns the connection that the queue and the cache use, and connects first if needed, so it works with the embedded server and the settings above. The application closes it when it stops.

## Try it

Each example is a small app in its own module. Run its commands from its directory.

| Example | Shows | Needs |
| --- | --- | --- |
| [basic](#queue-jobs) | A job queued now, and one queued for later | Go |
| [dedupe](#deduplicate-jobs) | A job dispatched three times that runs once | Go |
| [events](#send-and-receive-messages) | Core publishes, `Event[T]`, a durable subscription, fanout, `Request`, and `Reply`, with a Python service | Go, [uv](https://docs.astral.sh/uv/) |
| [cache](#share-a-cache-and-locks) | A cache, a lock, a rate limit, and a scheduled task shared by two servers | Go |
| [stream](#keep-messages-in-the-events-stream) | Durable publishes, durable fanout, replay, `NATS_EVENTS_MAX_AGE`, and the slow consumer warning | Go |
| [outbox](#publish-through-the-outbox) | The transactional outbox on SQLite, with NATS down when the transaction commits | Go |

`basic` and `dedupe` use v0.2.0, the latest release. The others use the code in this repository, through a `replace` directive in their `go.mod`, because their features aren't released yet. Every example serves on port 8000, so run one at a time. Each one keeps its NATS data in its own `storage/nats`, so delete that directory to start again.

### Queue jobs

[examples/basic](examples/basic/main.go) is a small app with one job and a route that queues it. It uses the embedded server, so it needs only Go. From `examples/basic`, run the web server and a worker in two terminals:

```shell
go run . serve
go run . queue:work
```

Then queue a job now, and one that runs in 5 seconds:

```shell
curl 'localhost:8000/dispatch?message=hello'
curl 'localhost:8000/dispatch?message=later&delay=5s'
```

The worker logs `greet ran` for each job. The app keeps its jobs in `examples/basic/storage/nats`.

### Deduplicate jobs

[examples/dedupe](examples/dedupe/main.go) ships an order once, however many times it is dispatched. Run the same two commands from `examples/dedupe`, then ship order 42 three times and order 43 once:

```shell
curl 'localhost:8000/ship?order=42'
curl 'localhost:8000/ship?order=42'
curl 'localhost:8000/ship?order=42'
curl 'localhost:8000/ship?order=43'
```

Each request dispatches the job with `queue.DeduplicationID("ship-order-<order>")`, and each returns success. The worker logs `order shipped` once for order 42 and once for order 43.

### Send and receive messages

[examples/events](examples/events/main.go) is a shop that talks to a fulfilment service in Python, [service.py](examples/events/service.py), over plain NATS. It uses a core publish, a durable publish from the service, `Event[T]`, a durable subscription, a fanout subscription, `Request`, and `Reply`. The app itself publishes only core messages. [examples/stream](#keep-messages-in-the-events-stream) and [examples/outbox](#publish-through-the-outbox) show durable publishes from the app. From `examples/events`, start the web server and change a price, so the web server connects first and runs the embedded server:

```shell
go run . serve
curl 'localhost:8000/price?sku=mug&cents=1200'
```

Run the listener and the service in two more terminals:

```shell
go run . nats:listen
uv run service.py
```

Then place an order, change the price again, and ask for a shipping quote:

```shell
curl 'localhost:8000/order?id=42'
curl 'localhost:8000/price?sku=mug&cents=1200'
curl 'localhost:8000/quote?items=3'
```

The order goes to `orders.created`. The service answers with `orders.processed`, which `nats:listen` dispatches as a Laravel event, and with `payments.received`, which the `LARAVEL_EVENTS` stream stores. The service then asks the app for a price, and the app's `Reply` answers. The price change clears the cache in every `nats:listen` process, and the quote is a `Request` that the service answers.

Stop `nats:listen` and place another order to see the difference between core and stored messages. The service still processes the order, but the app loses `orders.processed` and the service's price request gets no responders. When `nats:listen` starts again, it handles the stored payment. This works because `serve` runs the embedded server. If `nats:listen` ran it, stopping `nats:listen` would move the server to another process, and the service would also miss core messages while it reconnected.

### Share a cache and locks

[examples/cache](examples/cache/main.go) keeps its cache, locks, and rate limits in NATS with `CACHE_STORE=nats`, and has no NATS queue. From `examples/cache`, run two web servers, as two servers behind a load balancer would:

```shell
go run . serve
SERVER_PORT=8001 go run . serve
```

The first request for the stats takes 2 seconds, and the other server reads them from the cache. Of two reports at once, one runs and the other server says it is already running. The two servers share one limit of 5 pings a minute:

```shell
curl localhost:8000/stats
curl localhost:8001/stats
curl localhost:8000/report & curl localhost:8001/report
for i in 1 2 3 4 5 6; do curl localhost:800$((i % 2))/ping; done
```

Run `go run . schedule:work` in two more terminals. Each minute, one of them logs `digest sent` and the other logs `digest skipped`, because the task uses `OnOneRunner`.

### Keep messages in the events stream

[examples/stream](examples/stream/main.go) shows what the `LARAVEL_EVENTS` stream adds: a durable fanout subscription, replay, the stream's max age, and the warning a slow subscription logs. `PriceChanged` has `PublishDurableOn`, so each price change waits until the stream stores it. From `examples/stream`, start the web server and change a price:

```shell
go run . serve
curl 'localhost:8000/price?sku=mug&cents=1200'
```

Wait a minute, change two more prices, and then start `nats:listen` in two more terminals, one after the other:

```shell
curl 'localhost:8000/price?sku=mug&cents=1300'
curl 'localhost:8000/price?sku=pen&cents=250'
go run . nats:listen
```

The cache subscription is `Durable("prices").Fanout().ReplayFrom(t)`, where `t` is a minute before the process started. So each process logs `cached the price` for the two newer prices, but not for the first one. The history subscription is `Durable("price-history").ReplayAll()`, and one consumer serves both processes, so only the first process logs `recorded the price in the history`, for all three prices. Then change a price:

```shell
curl 'localhost:8000/price?sku=mug&cents=1400'
```

Both processes log `cached the price`, because each has its own consumer, and one of them logs `recorded the price in the history`. Stop one `nats:listen` and start it again. It warms its cache again with the prices of the last minute, but the history doesn't replay, because its consumer already exists.

Now send 100 catalog snapshots of about 1 MB each with a core `Publish`, which no stream stores, to a `Fanout` subscription that takes 100 ms for each:

```shell
curl 'localhost:8000/catalog?count=100'
```

Each `nats:listen` process falls behind, and the client drops the snapshots past its limit of 64 MB. Each process logs a warning with the number of snapshots it had dropped when it warned. The first warning comes as soon as dropping begins, so its count can be well below the final total, and later warnings may follow:

```text
WARN a NATS subscription fell behind and dropped messages: raise its Concurrency, run more nats:listen processes, or make it Durable subject=catalog.snapshot dropped=18
```

Last, see how long the stream keeps messages:

```shell
curl 'localhost:8000/stream'
```

It keeps them for `168h0m0s`, the default of 7 days. Stop everything, start the web server with a max age of a minute, and change a price:

```shell
NATS_EVENTS_MAX_AGE=1m go run . serve
curl 'localhost:8000/price?sku=cup&cents=900'
curl 'localhost:8000/stream'
```

The web server applies the new max age the first time it publishes to the stream, which is the price change, and the stream deletes every price older than a minute at once. So `/stream` reports a max age of `1m0s`, and only the prices of the last minute and the new one. A minute later, it reports 0 messages. The app keeps the stream in `examples/stream/storage/nats`, so delete that directory to start again.

### Publish through the outbox

[examples/outbox](examples/outbox/main.go) places orders in SQLite and publishes each one through the transactional outbox, so an order placed while NATS is down still reaches NATS. Its [.env](examples/outbox/.env) sets `NATS_OUTBOX=true`, the database, and `NATS_URL`, because the example runs its own NATS server, which you can stop while the app runs. From `examples/outbox`, run NATS, the migrations, the web server, and the listener, each in its own terminal:

```shell
go run github.com/nats-io/nats-server/v2 -a 127.0.0.1 -js -sd storage/nats
go run . migrate
go run . serve
go run . nats:listen
```

Place an order:

```shell
curl 'localhost:8000/order?sku=mug'
curl 'localhost:8000/outbox'
```

The order and its `OrderPlaced` message are written in one transaction. `OrderPlaced` has `PublishDurableOn`, so its row is a durable publish. After the commit, the package publishes the message to `orders.placed`, waits until the `LARAVEL_EVENTS` stream stores it, and then deletes the row. So `nats:listen` logs `shipping the order`, and the outbox is empty. Now stop NATS and place another order:

```shell
curl 'localhost:8000/order?sku=pen'
curl 'localhost:8000/outbox'
```

The order still succeeds, after about 5 seconds, while the publish waits for NATS. The web server logs that the message wasn't published, and `/outbox` shows the row that waits:

```text
messages in the outbox: 1
message 2 to orders.placed: durable publish, 0 failed attempts, next try at 12:36:13 UTC
```

Stop the web server, as if it crashed. The outbox relay in `nats:listen` tries the row every 10 seconds and logs an error each time, but a try while NATS is down doesn't count as a failed attempt. Start NATS again. The relay publishes the row within about 10 seconds, and `nats:listen` logs `shipping the order` for the second order. The example keeps its database in `examples/outbox/database.sqlite` and NATS in `examples/outbox/storage/nats`.

## Publish events

You choose how each message goes out, as you do with `nats.go`. An event with a `PublishOn` method is a core publish, like `nc.Publish`. An event with a `PublishDurableOn` method is a JetStream publish, like `js.Publish`. Dispatch it as usual:

```go
type OrderCreated struct {
	OrderID int64 `json:"order_id"`
}

func (OrderCreated) PublishOn() string { return "orders.created" }

err := event.Dispatch(ctx, OrderCreated{OrderID: 42})
```

The message is the event's JSON, `{"order_id":42}`, with no Laravel envelope, so any NATS client can read it. An event dispatched in a database transaction publishes after the commit, and a rollback discards it. The publish doesn't need the queue, so it works with any `QUEUE_CONNECTION`.

A core publish doesn't wait for anyone, so clients that aren't connected miss the message. It never uses JetStream, even when a stream stores the subject. The stream still stores the message then, but the dispatch doesn't wait for it.

For a message that must not be lost, use `PublishDurableOn`:

```go
type PaymentReceived struct {
	PaymentID string `json:"payment_id"`
	Cents     int64  `json:"cents"`
}

func (PaymentReceived) PublishDurableOn() string { return "payments.received" }

func (e PaymentReceived) PublishID() string { return "payment-" + e.PaymentID }
```

The dispatch waits for the stream that stores the subject to acknowledge the message, and fails when no stream stores it. It never falls back to a core publish. `PublishID() string` is optional, and the stream drops copies with the same ID within its duplicate window. For a subject of `NATS_EVENTS_SUBJECTS`, the package creates the events stream before the first publish. When the stream is gone, such as after someone deletes it while the app runs, the publish creates it again and tries once more. An event can't have both methods, and dispatching one that does fails.

A failed publish fails the dispatch, and the event's later listeners don't run. To publish a message that isn't an event, call `laravelnats.Publish(ctx, "audit.login", v)` for a core publish, or `laravelnats.PublishDurable(ctx, "payments.refunded", v)` for a JetStream publish.

In tests, which run with `APP_ENV=testing`, publishing does nothing, so tests need no NATS server. To publish in a test, set `cfg.PublishInTests = true` in `Install`.

[examples/events](#send-and-receive-messages) runs core publishes, and [examples/stream](#keep-messages-in-the-events-stream) runs durable ones.

### Transactional outbox

Without an outbox, a crash between the commit and the publish loses the message. Set `NATS_OUTBOX=true`, or `cfg.Outbox = true`, and run the migration it adds:

```shell
NATS_OUTBOX=true
go run . migrate
```

An event dispatched in a database transaction, and a `Publish` or `PublishDurable` in one, then writes the message to the `nats_outbox` table in that transaction. A rollback discards the row with the rest of the transaction's writes. After the commit, the package publishes the message and deletes the row. The row remembers whether the message was a core or a durable publish, and it is always sent that way, so a durable row is deleted only after a stream stores it. When that publish fails, the transaction still succeeds, and the row waits. Each process that runs ticks, `serve`, `queue:work`, and `nats:listen`, publishes rows that are older than 10 seconds every 10 seconds. The rows of a process that crashed after its commit are published the same way. Processes lock the rows they take, with `SKIP LOCKED` on PostgreSQL and MySQL, and the publish after a commit takes the same lock. So two relays don't send the same row, and neither do a relay and the publish after a commit, even when the transaction took longer than 10 seconds. `SKIP LOCKED` needs PostgreSQL 9.5, MySQL 8.0, or MariaDB 10.6 or later. On SQLite, each of them holds the database's write lock instead.

The outbox works with transactions on the default database connection, where `migrate` creates the table and the relay looks for rows. A publish in a transaction on another connection fails when that database has no `nats_outbox` table. If you migrate one there, the relay still never reads it, so a row left by a crash stays.

A message can be published twice, such as when a process crashes after the publish but before it deletes the row. Each outbox message has an ID, the event's `PublishID` or a random one, so a stream that stores the subject drops the copy within its duplicate window. A publish to a subject that no message can have, such as one with a space, fails at once, even in a transaction. When a row still can't publish, such as when a stream rejects a durable row or no stream answers, the relay counts the attempt, waits longer before the next one, from 20 seconds doubling up to an hour, and goes on to the rows behind it. After 20 attempts, about 12 hours, the relay reports the row and deletes it. The relay stops a run early only when NATS itself is unreachable, and then the row keeps its attempts. A row that can never publish, because its subject is invalid or it is larger than the server's `max_payload`, is reported and deleted at once. Outside a transaction, a publish doesn't use the outbox and works as it does without one.

[examples/outbox](#publish-through-the-outbox) runs the outbox on SQLite, and places an order while NATS is down that reaches NATS when it is back.

## Handle messages

List the subjects to handle in `Install`. `Event` decodes each message from JSON and dispatches it as a Laravel event, so your listeners handle it. `Subscribe` calls a handler that takes a context and the decoded message, as a listener does:

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	cfg.Subscriptions = []laravelnats.Subscription{
		laravelnats.Event[events.OrderProcessed]("orders.processed"),
		laravelnats.Subscribe("prices.updated", ForgetPrice).Fanout(),
		laravelnats.Subscribe("images.uploaded", ResizeImage).Concurrency(8),
	}
})

func ForgetPrice(ctx context.Context, e PriceUpdated) error {
	return cache.Forget(ctx, "price:"+e.SKU)
}
```

An event that `Event` dispatches must not publish back to the subject it came from, or it would receive itself forever. The app refuses to start when the event type publishes to a matching subject, and a message whose event would publish to one is reported instead of dispatched.

The `nats:listen` command runs the subscriptions. `laravel dev` doesn't start it, so run it in another terminal, next to the web server and the queue worker, and restart it after you change its code:

```shell
go run . nats:listen
```

Run as many `nats:listen` processes as you need. Each subscription joins a queue group named after `APP_NAME`, so each message goes to one process. `nats:listen` warns while `APP_NAME` is still `Laravel`, because other apps may have that name too and would then take some of the messages. `Fanout` gives every process every message, such as to clear a cache each process keeps. To subscribe twice to one subject, give one subscription its own group with `Queue("name")`.

`nats:listen` is the same binary with another argument, so it needs no servers of its own. In Kubernetes, run it as a second container in the pod that runs the queue worker. It then scales with the workers, and each container drains its own work when the pod stops:

```yaml
containers:
  - name: worker
    image: your-app
    args: ["queue:work"]
  - name: listener
    image: your-app
    args: ["nats:listen"]
```

Run it in its own deployment only when message load and job load grow apart.

A process handles one message of a subscription at a time, in order, unless `Concurrency(n)` lets it handle `n` at once. When a handler falls behind, the client drops messages and logs a warning that names the subject and how many it dropped, so raise the concurrency or run more processes. On SIGTERM, `nats:listen` stops taking messages, handles the ones it already received, and exits.

These subscriptions don't store messages, so a message sent while no `nats:listen` runs is lost, and the handler's error or a message that doesn't decode is reported, not tried again.

### Durable subscriptions

For messages you must not lose, such as payments, read them from a JetStream stream with `Durable`:

```go
laravelnats.Event[events.PaymentReceived]("payments.received").Durable("payments"),
```

```shell
NATS_EVENTS_SUBJECTS=payments.>
```

`Durable("payments")` creates a durable consumer on the stream that stores the subject. The consumer is named after `APP_NAME` and `payments`, such as `shop_payments`, so another app that also uses `Durable("payments")` gets every message too. Messages sent while no `nats:listen` runs wait in the stream. The consumer starts with the messages stored after it is first created, so adding a subscription doesn't replay old ones. The app's `nats:listen` processes share the consumer, so each message goes to one of them. A durable subscription can't use `Queue`.

To start a new consumer with older messages, add `ReplayAll()` for everything the stream keeps, or `ReplayFrom(t)` for the messages stored at or after `t`. Replay applies only when the consumer is created. A consumer that exists keeps its place, so adding `ReplayAll` to a subscription that already runs changes nothing. To replay again, give the subscription a new name:

```go
laravelnats.Event[events.PaymentReceived]("payments.received").Durable("payments-backfill").ReplayAll(),
```

`Durable("name").Fanout()` gives every `nats:listen` process every stored message, for state that each process keeps. Each process creates its own consumer when it starts and deletes it when it stops. The consumer keeps messages for its process through a network break or a server restart, and retries failures as a shared consumer does. When a process crashes, the server deletes its consumer after 5 minutes without a reader. A process that is cut off longer than that creates its consumer again after the last message it finished. A process that restarts gets a new consumer, which starts with new messages, unless the subscription also uses `ReplayAll` or `ReplayFrom`.

When the handler or a listener returns an error or panics, the message is tried again after 1 second, 10 seconds, 1 minute, and 5 minutes. After the fifth try, it is reported and dropped. A message that doesn't decode is reported and dropped at once. A message can arrive more than once, such as after a crash, so make the handlers idempotent. From the moment a message arrives until its handler returns, `nats:listen` tells the server it still has the message, so a slow handler, or a message that waits for one, isn't delivered twice.

The package never creates a stream for subjects it doesn't own. Set `NATS_EVENTS_SUBJECTS` to the subjects the package's stream stores, separated by commas, and it creates `LARAVEL_EVENTS` (or `NATS_EVENTS_STREAM`) for them, with `NATS_QUEUE_REPLICAS` replicas. That stream keeps each message for 7 days, or for `NATS_EVENTS_MAX_AGE`, such as `72h` or `30d`. Set it to `0` to keep messages until the stream reaches another limit. A max age under 5 minutes also shortens the stream's duplicate window to the max age. Each process applies the value when `nats:listen` starts, or the first time it makes a durable publish to the stream, so lowering it deletes older messages then. To read a stream that someone else owns, leave its subjects out of `NATS_EVENTS_SUBJECTS`, and `Durable` finds it by subject. The app refuses to start `nats:listen` when no stream stores a durable subscription's subject.

[examples/events](#send-and-receive-messages) runs a durable subscription, and [examples/stream](#keep-messages-in-the-events-stream) runs `Durable("name").Fanout()`, `ReplayAll`, `ReplayFrom`, and `NATS_EVENTS_MAX_AGE`.

### Request and reply

`Request` sends a message and waits for one answer. Any NATS service can answer it:

```go
quote, err := laravelnats.Request[ShippingQuote](ctx, "shipping.quote", QuoteRequest{OrderID: 42})
```

`Request` waits until `ctx` ends, or 5 seconds when `ctx` has no deadline. When nothing listens on the subject, it fails at once with an error that wraps `nats.ErrNoResponders`. When the service answers with an error in the `Nats-Service-Error` header, it returns a `*laravelnats.ServiceError` with the code and description. In tests, `Request` returns an error unless `cfg.PublishInTests` is set.

To answer requests, add a `Reply` to the subscriptions:

```go
laravelnats.Reply("pricing.quote", func(ctx context.Context, req PriceRequest) (PriceQuote, error) {
	product, err := model.Find[models.Product](ctx, req.ProductID)
	if err != nil {
		return PriceQuote{}, err
	}

	return PriceQuote{ProductID: product.ID, Cents: product.Price}, nil
}),
```

The app's `nats:listen` processes share the requests. When the handler returns an error or panics, the caller gets it in `Nats-Service-Error` with code `500`, and the error is reported. A request that doesn't decode gets code `400`. A reply can use `Queue` and `Concurrency`, but not `Fanout` or `Durable`, because each request needs exactly one answer.

## Choose a pattern

| You want to | Use | Stored? |
| --- | --- | --- |
| Tell other services something happened, and a missed message is fine | A `PublishOn` event | No |
| Tell other services something happened, and it must not be lost | A `PublishDurableOn` event, with a stream that stores the subject | Yes |
| Publish from a transaction, and keep the message through a crash after the commit | The above, with `NATS_OUTBOX=true` | Yes, in the database until it is published |
| Send a message that isn't a Laravel event | `laravelnats.Publish`, or `laravelnats.PublishDurable` to store it | With `PublishDurable` |
| Handle each message once in your app | `Subscribe` | No |
| Turn each message into a Laravel event | `Event[T]` | No |
| Update state that every process keeps | `Subscribe(...).Fanout()` | No |
| Handle one subject in two separate ways | `Subscribe(...).Queue("name")` | No |
| Handle slow messages in parallel | `Subscribe(...).Concurrency(n)` | No |
| Handle each message once, even after downtime, with retries | `Subscribe(...).Durable("name")` or `Event[T](...).Durable("name")` | Yes |
| Update state that every process keeps, without losing messages during a network break | `Subscribe(...).Durable("name").Fanout()` | Yes |
| Handle messages the stream stored before the subscription existed | `.Durable("name").ReplayAll()` or `.ReplayFrom(t)` | Yes |
| Ask another service and wait for the answer | `Request[T]` | No |
| Answer requests from other services | `Reply` | No |

Each example below is a complete use. The subscriptions go in `cfg.Subscriptions` in `Install`.

**Broadcast a change that is stale in seconds.** `PublishOn` makes this a core publish. A service that isn't connected misses it, and that's fine because the next change replaces it:

```go
type PriceChanged struct {
	SKU   string `json:"sku"`
	Cents int64  `json:"cents"`
}

func (PriceChanged) PublishOn() string { return "prices.changed" }

err := event.Dispatch(ctx, PriceChanged{SKU: "mug", Cents: 1200})
```

**Publish something that must not be lost.** With `NATS_EVENTS_SUBJECTS=payments.>`, the `LARAVEL_EVENTS` stream stores the message, the dispatch waits for its acknowledgement, and `PublishID` drops a repeat within 5 minutes:

```go
type PaymentReceived struct {
	PaymentID string `json:"payment_id"`
	Cents     int64  `json:"cents"`
}

func (PaymentReceived) PublishDurableOn() string { return "payments.received" }

func (e PaymentReceived) PublishID() string { return "payment-" + e.PaymentID }
```

**Send a message that isn't an event**, such as an audit record for another system. Use `PublishDurable` when a stream must store it:

```go
err := laravelnats.Publish(ctx, "audit.login", LoginAudit{UserID: user.ID})
err = laravelnats.PublishDurable(ctx, "payments.refunded", Refund{PaymentID: id})
```

**Handle each message once in your app.** However many `nats:listen` processes run, one of them handles each order:

```go
laravelnats.Subscribe("orders.created", func(ctx context.Context, e OrderCreated) error {
	return mail.To(mail.Addr(e.Email)).Send(ctx, mails.OrderReceipt{OrderID: e.OrderID})
}),
```

**Turn a message from another service into a Laravel event.** Your `Listen`, `ListenQueued`, and `ListenAtDispatch` listeners for `OrderProcessed` then handle it:

```go
laravelnats.Event[events.OrderProcessed]("orders.processed"),
```

**Update state that every process keeps.** Each `nats:listen` process clears its own cache:

```go
laravelnats.Subscribe("prices.changed", func(ctx context.Context, e PriceChanged) error {
	localPrices.Delete(e.SKU)
	return nil
}).Fanout(),
```

**Handle one subject in two separate ways.** Without its own group, the audit handler would split the orders with the receipt handler instead of seeing all of them:

```go
laravelnats.Subscribe("orders.created", SendReceipt),
laravelnats.Subscribe("orders.created", RecordAudit).Queue("audit"),
```

**Handle slow messages in parallel.** Each process resizes up to 8 images at once, which also keeps the client from falling behind and dropping messages:

```go
laravelnats.Subscribe("images.uploaded", ResizeImage).Concurrency(8),
```

**Handle each message once, even after downtime.** Payments sent while `nats:listen` is down wait in the stream, and a failure is tried again 4 more times:

```go
laravelnats.Event[events.PaymentReceived]("payments.received").Durable("payments"),
```

**Update state in every process, and keep messages through a network break.** Each `nats:listen` process has its own consumer, so each one gets every stored price change:

```go
laravelnats.Subscribe("prices.changed", func(ctx context.Context, e PriceChanged) error {
	localPrices.Delete(e.SKU)
	return nil
}).Durable("prices").Fanout(),
```

**Process the history a stream already keeps**, such as when you add a report that needs every past payment:

```go
laravelnats.Event[events.PaymentReceived]("payments.received").Durable("payment-report").ReplayAll(),
```

**Give several apps every stored message.** Each app's consumer is named after its `APP_NAME`, so `shop` and `billing` both get every payment from the same `Durable("payments")`.

**Ask another service and wait**, or **answer requests**: see [Request and reply](#request-and-reply).

## Cache and locks

`CACHE_STORE=nats` keeps cached values and [atomic locks](https://go.laravel.com/docs/cache#atomic-locks) in a JetStream key-value bucket. Every process and server that reaches the same NATS servers shares them, so these work without a database or Redis:

- `cache.Remember`, `cache.Add`, `cache.IncrementOrAdd`, and the rest of the `cache` package
- `cache.Lock`, including a lock taken in one process and released in another
- the scheduler's `OnOneRunner`, `WithoutOverlapping`, and `schedule:interrupt`
- debounced jobs (`DebounceFor`) and rate limits

```go
s.Command("reports:generate").Fridays().At("17:00").OnOneRunner().WithoutOverlapping()
```

The store uses the same connection as the queue and the events, and connects the first time the app uses the cache. With no `NATS_URL`, it uses the shared embedded server, so the processes that `laravel dev` starts share one cache. The name works anywhere a store's name does, such as `cache.Use("nats")` and `CACHE_FAILOVER_STORES=nats,memory`.

[examples/cache](#share-a-cache-and-locks) runs the cache, a lock, a rate limit, and `OnOneRunner` across two servers.

### How it maps to KV

The bucket `LARAVEL_CACHE` is the stream `KV_LARAVEL_CACHE`, which keeps one message for each key. Values are under `v.<key>` and locks under `l.<name>`. KV keys allow only letters, digits, and `-_/=.`, so the store writes each other byte, and `=` and `.`, as `=XX`. The cache key `users:count` with the default prefix is `v.laravel_cache_users=3Acount`, so you can read it with the `nats` CLI:

```shell
nats kv ls LARAVEL_CACHE
nats kv get LARAVEL_CACHE 'v.laravel_cache_users=3Acount'
```

- Each message has a `Laravel-Expires` header in Unix milliseconds, and each read compares it with the clock. The server also removes the message with a `Nats-TTL`, rounded up to whole seconds, so expired keys don't pile up and no pruning is needed.
- `Add`, `CompareAndSwap`, `Increment`, and every lock operation read the key, then write with `Nats-Expected-Last-Subject-Sequence` set to the sequence they read. If another process wrote the key in between, the server refuses the write, and the store reads again and retries.
- `Increment` writes the new total with the key's old expiry.
- A lock's value is its owner's token. `AcquireLock` writes it when the lock is free, expired, or already the owner's, which also extends the lock. `ReleaseLock` removes it only when the owner matches, or always for `ForceReleaseLock`.
- `Forget` and a released lock write a purge marker, which the server removes after a second.
- `Flush`, and so `cache:clear`, purges the `v.>` keys and keeps the locks, so it doesn't release the scheduler's locks.
- Reads go to the stream's leader, so a process sees a lock or value that another process just wrote.
- When the bucket already exists, such as one you made with `nats kv add`, the store keeps its limits, such as a size cap. It changes only what it needs: it turns on per-message TTLs, turns off direct reads, sets the history to 1, and raises the replicas to `NATS_QUEUE_REPLICAS`. It never lowers them. Setting the history to 1 discards the older revisions of each key, because an old revision would become a key's value again once a newer one expired or was removed.

### Limits of the cache

- **Expiry depends on each host's clock.** A host whose clock is 5 seconds ahead sees values and locks expire 5 seconds early, as with the `database` store. Keep your servers' clocks in sync.
- **`client.Travel` doesn't move NATS expiry.** The store reads the real clock, as the `redis` store does. Laravel's tests use the `memory` store, so this affects only a test that selects `nats`.
- **Writes to one key queue up.** Processes that increment the same counter or race for the same lock retry each time another write comes first, with a read and a write each time. Rate limits and debouncing are well within this, but a counter that hundreds of processes update every second would be slow.
- **Each key is one request.** The store doesn't implement `cache.ManyStore`, so `cache.Many` and `cache.PutMany` make one request for each key.
- **Long keys are hashed.** A subject must fit the server's 4 KB control line, so a key longer than 512 bytes once escaped is stored under `=H` and its SHA-256. `nats kv ls` shows the hash rather than the key.
- **A value holds at most the server's `max_payload`**, 1 MB by default.
- **Other KV clients ignore `Laravel-Expires`.** `nats kv get` can show a value for up to a second after it expired, until the server removes it.
- **Purging the bucket releases every lock.** If you purge or delete `KV_LARAVEL_CACHE` by hand, `OnOneRunner` can run a task twice in that minute, and `WithoutOverlapping` can let runs overlap. After a delete, the next cache call in each process fails, and the call after it creates the bucket again.
- **A max age on the bucket removes values and locks before they expire.** A lock taken for 24 hours by `WithoutOverlapping` is gone once the bucket's max age passes, so a run can overlap the one before it. The store keeps a max age that you set, such as with `nats kv add --ttl`, and logs a warning when it starts. Leave it unset.
- **One replica can lose recent writes**, as the queue can. Set `NATS_QUEUE_REPLICAS=3` in production, which the cache bucket shares.

## Embedded server

`laravel dev` runs the web server and the queue worker as separate processes, so they share one embedded server. The first process to use the queue starts the server on `127.0.0.1:4222`, and the others connect to it. When that process stops, as it does each time `laravel dev` rebuilds, the next process to reconnect starts the server again with the jobs it kept. A lock on `storage/nats` keeps two processes from running a server on it at once.

The embedded server listens only on loopback and takes no credentials or TLS, so the application refuses to start when you set them without `NATS_URL`. While it runs, the `nats` CLI reaches it with no options.

In production, each process logs a warning when it uses an embedded server, because each host then has its own queue that only its own workers see. That suits a single-host app. For more than one host, set `NATS_URL`.

To run a server you made yourself inside the process, pass it as `Embedded`. The driver then connects to it in memory and ignores `NATS_URL`:

```go
laravelnats.Install(func(cfg *laravelnats.Config) { cfg.Embedded = ns })
```

## Clusters

List several servers in `NATS_URL`, separated by commas, and set `NATS_QUEUE_REPLICAS=3`. The stream and the lease bucket then have three replicas. A worker keeps its reservation when the server it is connected to fails, and settles the job through another server.

## Authentication

Set one of these. The app refuses to start if you set two, set half of a pair, or name a file that doesn't exist.

| Model | Variables |
| --- | --- |
| Token | `NATS_TOKEN` |
| User and password | `NATS_USER`, `NATS_PASSWORD` |
| NKey | `NATS_NKEY_SEED` (a seed file) |
| Decentralized JWT | `NATS_CREDS` (a credentials file), or `NATS_USER_JWT` and `NATS_USER_SEED` |
| TLS client certificate | `NATS_TLS_CERT`, `NATS_TLS_KEY` |

`NATS_TLS_CA` sets the CA that verifies the servers, and `NATS_TLS_HANDSHAKE_FIRST=true` matches servers with `handshake_first`. You can combine TLS with any of the models above. For an auth callout, or a JWT signed by a callback, add your own `nats.Option` values to `Config.NATSOptions`.

### Permissions

The app's NATS user needs these permissions and no more. They assume the default stream `LARAVEL_QUEUES`, subject `laravel.queues`, and cache bucket `LARAVEL_CACHE`. If you change one, replace it in each line.

| Permission | Why |
| --- | --- |
| Publish `laravel.queues.>` | Push jobs |
| Publish `$JS.ACK.LARAVEL_QUEUES.>` | Delete, release, and renew jobs |
| Publish `$KV.LARAVEL_QUEUES_LEASES.>`, `$JS.API.DIRECT.GET.KV_LARAVEL_QUEUES_LEASES.>` | Write and read lease records |
| Publish `$JS.API.INFO`, `$JS.API.STREAM.*.LARAVEL_QUEUES`, `$JS.API.STREAM.*.KV_LARAVEL_QUEUES_LEASES`, `$JS.API.STREAM.MSG.GET.LARAVEL_QUEUES` | Set up the stream and bucket, clear queues, and read sizes |
| Publish `$JS.API.CONSUMER.*.LARAVEL_QUEUES.>`, `$JS.API.CONSUMER.MSG.NEXT.LARAVEL_QUEUES.*` | Create consumers and reserve jobs |
| Publish `$KV.LARAVEL_CACHE.>`, `$JS.API.STREAM.*.KV_LARAVEL_CACHE`, `$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE` | Set up, write, read, and flush the cache. Only needed when the app uses the `nats` cache store |
| Subscribe `_INBOX.>` | Receive replies |
| Subscribe `laravel.queues.*.jobs` | Wake up on new jobs. Only needed with `NATS_QUEUE_BLOCK_FOR` |
| Publish the subjects of your events, such as `orders.>` | Publish events. Only needed when you publish |
| Publish the subjects you send requests to, such as `shipping.quote` | Send requests. Only needed with `Request` |
| Publish `$JS.API.STREAM.NAMES` | Find the stream that stores a subject. Only needed with `Durable` |
| Subscribe the subjects of your subscriptions, such as `orders.processed` | Handle messages. Only needed for `nats:listen` |
| Publish `_INBOX.>`, or set `allow_responses` on the user | Answer requests. Only needed with `Reply` |
| Publish `$JS.API.STREAM.*.LARAVEL_EVENTS` | Set up the events stream. Only needed with `NATS_EVENTS_SUBJECTS` |
| Publish `$JS.API.CONSUMER.*.<stream>.>`, `$JS.API.CONSUMER.MSG.NEXT.<stream>.*`, `$JS.ACK.<stream>.>` | Create, read, acknowledge, and delete the consumers of durable subscriptions, such as `$JS.API.CONSUMER.*.LARAVEL_EVENTS.>`. The create subject ends with the filter subject, and a fanout consumer's name ends with a random ID, so name the stream, not the consumer. Only needed with `Durable` |

**Anyone who can publish to `laravel.queues.>` can queue a job that your workers run**, so grant it only to your application. Likewise, **anyone who can publish to `$KV.LARAVEL_CACHE.>` can take or release your locks** and change cached values.

In a server config file:

```conf copy Copy Server Config
authorization {
  users = [
    {
      user: laravel
      password: $LARAVEL_NATS_PASSWORD
      permissions: {
        publish: {
          allow: [
            "laravel.queues.>"
            "$JS.ACK.LARAVEL_QUEUES.>"
            "$KV.LARAVEL_QUEUES_LEASES.>"
            "$JS.API.DIRECT.GET.KV_LARAVEL_QUEUES_LEASES.>"
            "$JS.API.INFO"
            "$JS.API.STREAM.*.LARAVEL_QUEUES"
            "$JS.API.STREAM.*.KV_LARAVEL_QUEUES_LEASES"
            "$JS.API.STREAM.MSG.GET.LARAVEL_QUEUES"
            "$JS.API.CONSUMER.*.LARAVEL_QUEUES.>"
            "$JS.API.CONSUMER.MSG.NEXT.LARAVEL_QUEUES.*"
            "$KV.LARAVEL_CACHE.>"
            "$JS.API.STREAM.*.KV_LARAVEL_CACHE"
            "$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE"
          ]
        }
        subscribe: {
          allow: ["_INBOX.>", "laravel.queues.*.jobs"]
        }
      }
    }
  ]
}
```

For a decentralized JWT user, with `nsc`:

```shell copy Copy nsc Command
nsc edit user --name laravel \
  --allow-pub 'laravel.queues.>,$JS.ACK.LARAVEL_QUEUES.>,$KV.LARAVEL_QUEUES_LEASES.>,$JS.API.DIRECT.GET.KV_LARAVEL_QUEUES_LEASES.>,$JS.API.INFO,$JS.API.STREAM.*.LARAVEL_QUEUES,$JS.API.STREAM.*.KV_LARAVEL_QUEUES_LEASES,$JS.API.STREAM.MSG.GET.LARAVEL_QUEUES,$JS.API.CONSUMER.*.LARAVEL_QUEUES.>,$JS.API.CONSUMER.MSG.NEXT.LARAVEL_QUEUES.*,$KV.LARAVEL_CACHE.>,$JS.API.STREAM.*.KV_LARAVEL_CACHE,$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE' \
  --allow-sub '_INBOX.>,laravel.queues.*.jobs'
```

## How it maps to JetStream

- One work-queue stream holds every queue. Queue `q` publishes jobs to `<prefix>.q.jobs`. A durable pull consumer named `q` reads them, with `AckWait` set to `queue.Lease`.
- `Reserve` fetches from each queue in the order given, so the first queue with a job wins.
- `Delete` sends `+ACK` and `Release` sends `-NAK` with a delay. `Renew` sends `+WPI`. `Attempts` is the server's delivery count.
- A delayed `Push` publishes a message schedule (`Nats-Schedule: @at …`). The server publishes it to the queue when it comes due. The job is never delivered early, and its first run is attempt 1.
- A job dispatched with `queue.DeduplicationID(id)` is published with `Nats-Msg-Id: <prefix>.q.jobs id`, so each queue has its own IDs. The stream drops a job whose ID it stored in the last 5 minutes, the same window as SQS. This holds for delayed jobs too, and the server removes the ID when a delayed job comes due, so the due job isn't dropped.
- A key-value bucket records which delivery holds each job. The server accepts an ack from any delivery of a message, including a stale one. The bucket lets a lapsed worker's `Renew`, `Delete`, and `Release` return false.
- `Clear` purges the queue's job and schedule subjects and returns the purged count.

## Durability

Jobs are delivered at least once, as with the `database` driver: a job whose worker dies or stops renewing its lease runs again. To make that as safe as a Postgres queue, configure the server:

- **Run three replicas in production** with `NATS_QUEUE_REPLICAS=3`. By default nats-server writes to disk every 2 minutes, rather than on each write as Postgres does. On a single-replica server, a power cut or kernel crash can lose jobs that `Dispatch` already returned for. With three replicas, a loss needs a majority of the servers to fail at once. The server's `sync_interval` setting trades throughput for durability if you need it on a single node.
- **Leave stream limits off.** Message schedules rule out the discard-new policy, so a `max_msgs`, `max_bytes`, or `max_age` on the stream would silently delete the oldest jobs. The driver sets no limits, and resets them when it starts. Bound the account's JetStream storage instead: a full account then refuses new jobs with an error, rather than dropping old ones.
- **Keep payloads under the server's `max_payload`**, 1 MB by default. A larger job fails at `Dispatch` with an error.

The driver never lowers the replicas of an existing stream or bucket, so a deploy without `NATS_QUEUE_REPLICAS` doesn't undo a change an operator made.

These cases differ from the `database` driver:

- If `Push` times out waiting for the server, the job may still be stored, so dispatching it again can queue it twice. The `database` driver has the same ambiguity when a commit's connection drops.
- A job can lose an attempt without running if the lease bucket fails just after the job is fetched. With the default of one try, the worker then moves the job to `failed_jobs`, where `queue:retry` can run it again. A worker that stops during `Reserve` doesn't lose an attempt.
- If storage fills when a delayed job comes due, the server keeps the job but doesn't try to queue it again until its stream changes leader or the server restarts.
- If a job's `Delete` fails after the worker ran it, and no worker reserves the queue for the next 5 minutes, the job runs again.

## Limits

- Delays use the NATS server's clock, so `client.Travel` in tests doesn't bring a delayed job forward.
- `Sizes` reports approximate counts. JetStream keeps released jobs and jobs with expired leases in `Reserved` while they await redelivery, even after an immediate release or once a retry delay ends. `OldestPending` excludes these jobs. If you autoscale workers, don't rely on `Pending` alone to scale to zero. A worker may still be able to take a job.
- A schedule fires at the earliest 250 ms after it comes due.

## Limits of events and messages

Core NATS, which `Subscribe`, `Event`, `Fanout`, `Queue`, `Request`, `Reply`, `Publish`, and `PublishOn` events use, delivers each message at most once:

- **A message sent while no subscriber is connected is lost.** This includes the gap while `nats:listen` restarts, a deploy, a network break, and the moment `laravel dev` hands the embedded server to another process.
- **A failed handler isn't tried again.** The error is reported, and the message is gone.
- **A subscriber that falls behind loses messages.** The client keeps up to 500,000 messages or 64 MB for each subscription, then drops new ones and logs a warning, and the server cuts off a client that reads too slowly. Use `Concurrency`, more processes, or `Durable`.
- **Order holds only within one process and one subscription at a concurrency of 1.** A queue group spreads messages across processes, so two messages can finish in either order.
- **A message holds at most the server's `max_payload`, 1 MB by default.** A larger publish fails. Put large data, such as images, somewhere else and send a reference.

JetStream, which `Durable`, `PublishDurable`, and `PublishDurableOn` events use, stores messages but brings its own limits:

- **Delivery is at least once.** A message can arrive twice, such as after a crash or a missed acknowledgement, so make durable handlers idempotent.
- **`PublishID` deduplicates only within the stream's duplicate window.** That is 5 minutes for `LARAVEL_EVENTS`, or `NATS_EVENTS_MAX_AGE` when that is shorter, and 2 minutes by default for streams you create. A repeat after the window is stored again.
- **A stream keeps messages only up to its limits.** `LARAVEL_EVENTS` keeps them for `NATS_EVENTS_MAX_AGE`, 7 days by default. A consumer that is down longer misses the older ones, and a stream that reaches a size limit deletes its oldest messages.
- **A new durable consumer starts with new messages**, unless it uses `ReplayAll` or `ReplayFrom`. Replay happens only when the consumer is created, so it can't rewind a consumer that exists.
- **A retried message comes after the messages behind it**, so durable subscriptions don't keep order through failures.
- **A durable publish waits for the stream's acknowledgement**, so it is slower than a core publish, and it fails when no stream stores the subject or the stream is unavailable.
- **A durable subscription goes to one process of each app**, unless it uses `Fanout`. It can't serve requests.
- **A durable fanout consumer lives as long as its process.** A process that restarts starts with new messages, so it misses what the stream stored while it was down, unless the subscription replays. A process cut off for more than 5 minutes creates its consumer again and misses nothing that the stream still keeps.

These limits come from the package:

- **Without the outbox, a publish isn't part of the database transaction.** It runs after the commit, so a crash between the commit and the publish loses the message. `NATS_OUTBOX=true` closes the gap for publishes in a transaction.
- **A failed publish fails the dispatch**, and the event's later listeners don't run. With the outbox, a publish in a transaction can't fail the dispatch after the commit, because the row waits for the relay.
- **The outbox delivers at least once, and out of order.** A process that crashes after a publish but before it deletes the row publishes the message again from the relay. A stream drops the repeat within its duplicate window, but subscribers of a core publish get it twice. The outbox can't do more for a core publish than NATS does: its row is done once the server has the message, whether or not a subscriber was connected. The relay also sends a row after the publish that follows its commit failed, and a row that failed waits longer before each attempt, so later messages can reach NATS first.
- **The outbox gives up on a row after 20 attempts**, about 12 hours, such as when a stream keeps rejecting it as too large or doesn't answer for that long. The relay reports the row and deletes it. An outage of NATS itself doesn't count.
- **The outbox needs a process that runs ticks**, such as `serve`, `queue:work`, or `nats:listen`, to publish rows left by a crash. A row waits at least 10 seconds before the relay takes it. On SQLite, which allows one writer at a time, the relay and the publish after each commit hold the write lock while they publish.
- **The outbox needs a database with `SKIP LOCKED`**, which MySQL 5.7 and MariaDB before 10.6 don't have, and it works only with transactions on the default connection.
- **Messages are JSON.** The handler's type sets what decodes: unknown fields are ignored, missing fields are zero, and a message that doesn't decode is reported and dropped.
- **`laravel dev` doesn't run `nats:listen`**, so run it yourself and restart it after a change.
- **Tests don't publish or request** unless `cfg.PublishInTests` is set.
- **NATS can't be a broadcasting connection.** Laravel for Go v0.3.0 accepts only `reverb`, `log`, and `discard` for WebSockets.
