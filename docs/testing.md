# Test messaging

In tests, `Publish` and `PublishDurable` do nothing and `Request` returns an error, so most tests need no NATS server. To test what your application sends and handles, use `natstest`. It runs a real NATS server with JetStream inside the test, so subjects, streams, replies and retries work as they do in production. It needs no Docker and opens no port.

```go
import "github.com/danielmichaels/laravel-nats/natstest"

func TestAPaidOrderIsShipped(t *testing.T) {
	client := tests.New(t)
	nats := natstest.New(t, client)
	nats.Serve(laravelnats.Reply("shipping.quote", func(context.Context, QuoteRequest) (Quote, error) {
		return Quote{Cents: 1250}, nil
	}))
	nats.Listen()

	client.Post("/orders/42/pay", nil).AssertOK()

	nats.AssertPublished("orders.paid", func(o events.OrderPaid) bool { return o.OrderID == 42 })
	nats.AssertHandled("orders.paid")
	client.AssertDatabaseHas("shipments", db.Values{"order_id": 42})
}
```

Call `natstest.New` before the application uses NATS. It replaces the server, credentials and JetStream domain in your settings, and keeps your streams, subscriptions and outbox. Each test gets its own empty server, and the queue, cache and session stores use it too when the test selects the `nats` driver.

| To | Use |
| --- | --- |
| Run your subscriptions, or only some services | `Listen()`, `Listen("billing")` |
| Stand in for another service | `Serve(laravelnats.Reply(...))`. Return a `*laravelnats.ReplyError` to test a failure |
| Test an offline service | Don't serve its subject. `Request` fails with `nats.ErrNoResponders` |
| Check a message or request that the application sent | `AssertPublished`, `AssertNotPublished` |
| Wait for a handler to succeed | `AssertHandled`, `AssertHandledTimes` |
| Wait for a handler to fail | `AssertFailed(subject, target)`, or a `nil` target for any failure |
| Send a message to your handlers | `laravelnats.Publish(client.Context(), ...)` |

- **Handlers run in the background.** `AssertPublished`, `AssertHandled`, `AssertHandledTimes` and `AssertFailed` wait up to 5 seconds. Wait with one of them before you check the database. `AssertNotPublished` doesn't wait.
- **Retries take real time.** `client.Travel` doesn't move the server's clock, so the default first retry comes after 1 second and the second after 10.
- Assertions see what the application sends through this package, not calls on `Connection` or `JetStream`. `AssertPublished` matches the exact subject.
- The server has no authentication, so it doesn't test [permissions](production.md#permissions).

To test a handler's logic alone, call its Go function with `client.Context()`.

[Back to laravel-nats](../README.md)
