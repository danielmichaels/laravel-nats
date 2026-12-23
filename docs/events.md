# Laravel events and NATS

A Laravel event tells listeners in your application that something happened. A NATS message tells subscribers on a subject. You can connect the two in either direction, or use [NATS messaging](messaging.md) without Laravel events.

| What you need | What to use |
| --- | --- |
| React inside this app | `event.Dispatch` and `laravel.Listen` |
| Run that work later | [A queued listener](queues.md#what-runs-on-the-queue) and `queue:work` |
| Send a message from one place in your code | `Publish` or `PublishDurable` |
| Send a message whenever Laravel dispatches an event locally | `PublishOn` or `PublishDurableOn` on the event type |
| Handle an incoming message directly | `Subscribe` and `nats:listen` |
| Run existing Laravel listeners for an incoming message | `Event[T]` and `nats:listen` |

## Start with a local event

Suppose the shop dispatches an event after it creates an order:

```go
type OrderCreated struct {
	OrderID int64 `json:"order_id"`
}

err := event.Dispatch(ctx, OrderCreated{OrderID: 42})
```

Register `laravel.Listen(UpdateDashboard)` in `laravel.Options.Listeners` to run `UpdateDashboard(ctx context.Context, order OrderCreated) error`. Laravel matches listeners by Go type. A plain listener runs on the caller's goroutine, normally after commit if you dispatch inside a transaction.

Selecting `QUEUE_CONNECTION=nats` doesn't send `orders.created` to anyone. It changes how Laravel transports jobs, including work from queued listeners.

## Send the event to another app

If another service needs to know about each new order, add a method to `OrderCreated` in the shop:

```go
func (OrderCreated) PublishOn() string { return "orders.created" }
```

The shop keeps its `event.Dispatch` call. The package listens for the event and publishes `{"order_id":42}`. Any NATS client can read it. Don't also call `Publish` for the same announcement, or you'll send it twice.

For a dashboard that can refresh, a live message may be enough. For a receipt printer that must catch up after downtime, use `PublishDurableOn` **instead of** `PublishOn`, [store the subject in a stream](messaging.md#streams-and-retention) and give the printer a [durable subscription](messaging.md#durable-subscriptions).

## Receive it in the dashboard

For a single handler, start with `laravelnats.Subscribe("orders.created", UpdateDashboard)`. If the dashboard app already has Laravel listeners for `OrderCreated`, use `Event` instead:

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	cfg.Subscriptions = []laravelnats.Subscription{
		laravelnats.Event[OrderCreated]("orders.created"),
	}
})
```

Run `go run . nats:listen` in the dashboard app. `Event` decodes the JSON and calls `event.Dispatch` there. The sender can be a different language, as in the [Python example](../examples/events).

**Choose where retries belong.** A durable `Event` subscription acknowledges one delivery for the whole dispatch. If a later listener fails, an earlier one may run again. If the receipt printer and the till need independent retries, give each its own consumer instead:

```go
cfg.Subscriptions = []laravelnats.Subscription{
	laravelnats.Subscribe("orders.created", PrintReceipt).Durable("receipts"),
	laravelnats.Subscribe("orders.created", RingTill).Durable("till"),
}
```

## Avoid sending a message back to yourself

The receiving app can share `OrderCreated` with the shop, including its publishing method. `Event` runs the local listeners without publishing the received event again. If a listener uses its context to dispatch another `OrderCreated`, that dispatch also stays local, even with a different order ID. Other Go types publish as usual. `OrderCreated` and `*OrderCreated` are different types.

To forward an order deliberately, call `laravelnats.Publish(ctx, "billing.created", order)` or `PublishDurable` on a subject the listener doesn't receive. To check whether a listener is handling a NATS message, use `laravelnats.MessageFrom(ctx)`.

If the shop also subscribes to `orders.created` with `Event[OrderCreated]`, its listeners can still run twice: once in the shop's original dispatch and once when the message comes back through `nats:listen`. Use a direct `Subscribe` handler for separate work or leave that subscription out.

## Keep the message with the order

The package builds the event's message at dispatch. Later changes to the event don't change the message. By default, a transaction delays the send until commit and a rollback discards it. A crash after commit can still lose the message. Enable the [transactional outbox](outbox.md) to save it in the order's transaction and retry delivery. See [publish events](messaging.md#publish-events) for timing and errors, and [test messaging](testing.md) to exercise both apps against a real server.

[Back to laravel-nats](../README.md#documentation)
