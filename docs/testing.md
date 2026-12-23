# Test messaging

In tests, dispatching an event, `Publish` and `PublishDurable` check the subject and encode the message, but send nothing. `Request` returns an error. So most tests need no NATS server. To test what your application sends and handles, use `natstest`. It runs a real NATS server with JetStream inside the test, so subjects, streams, replies and retries work as they do in production. It needs no Docker and opens no port.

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

Call `natstest.New` before the application uses NATS. It keeps your streams, subscriptions, outbox, inbox prefix and `NATSOptions`, with these differences:

- Your server addresses, credentials, TLS, JetStream domain and API prefix don't apply. The application still checks them when it boots, so a missing credentials file fails before `natstest.New`.
- Each stream, bucket and consumer that the package manages has one replica, whatever `Replicas` says. So has one that you create directly on `laravelnats.JetStream(ctx)`. A consumer that you create on a `jetstream.Stream` keeps its `Replicas`, and more than one fails on the single server.

Each test gets its own empty server, and the queue, cache and session stores use it too when the test selects the `nats` driver.

| To | Use |
| --- | --- |
| Run your subscriptions, or only some services | `Listen()`, `Listen("billing")` |
| Stand in for another service | `Serve(laravelnats.Reply(...))`. Return a `*laravelnats.ReplyError` to test a failure |
| Test an offline service | Don't serve its subject. `Request` fails with `nats.ErrNoResponders` |
| Check a message or request that the application sent | `AssertPublished`, `AssertPublishedTimes` |
| Check that it didn't send one | `AssertNotPublished[any]("orders.paid")`, or pass a match function to rule out only some messages |
| Read the messages that it sent | `Published[OrderPaid]("orders.paid")` |
| Wait for a handler to succeed | `AssertHandled`, `AssertHandledAtLeast` |
| Wait for a handler to fail | `AssertFailed(subject, target)`, or a `nil` target for any failure |
| Send a message to your handlers | `laravelnats.Publish(client.Context(), ...)` |

- **Handlers run in the background.** The positive assertions wait up to 5 seconds. Before you check the database, wait with `AssertHandled` or `AssertHandledAtLeast`. `AssertPublished` isn't enough, because a handler can publish before it finishes.
- **`AssertPublishedTimes`, `AssertNotPublished` and `Published` can miss a message that a handler publishes later.** They wait for the outbox, not for handlers. If handlers could publish, wait for all of them first. For example, call `AssertHandledAtLeast("orders.paid", 2)` before `AssertPublishedTimes("labels.print", 2)`.
- **A request is recorded when it ends.** One that still waits for a reply isn't there yet. `Published` gives the order in which calls finished, so check order only for messages that one goroutine sends.
- **A filtered `AssertNotPublished` fails for a message that doesn't decode**, because it can't tell whether the message matches. Use `laravelnats.Raw` when a subject carries several formats.
- **`Serve` runs another application.** It doesn't read `.env` or the process environment, and it has no database. Give its handlers the values they need in the test.
- **Call `Serve` before `Listen`.** When the test ends, running handlers finish before the services they call stop.
- **A published message isn't always a stored one.** A stream drops a repeated message ID, and `AssertPublished` still sees the publish. To check, read the stream with `laravelnats.JetStream(client.Context())`.
- **A handled request isn't always an answered one.** A reply larger than the server's limit fails after the handler succeeds. Send the request with `laravelnats.Request` and check its result.
- **Retries take real time.** `client.Travel` doesn't move the server's clock, so the default first retry comes after 1 second and the second after 10. A `Reject` and the last try aren't retried.
- `Listen` doesn't run ticks. An outbox message that failed to publish waits until you call `client.Tick("laravelnats:outbox")`.
- Assertions see what the application sends through this package, not calls on `Connection` or `JetStream`. `AssertPublished` matches the exact subject.
- The server has no authentication, so it doesn't [test permissions](#test-permissions).

To test a handler's logic alone, call its Go function with `client.Context()`.

## Test permissions

With `APP_ENV=testing`, which tests use, the package publishes nothing outside `natstest`. To test your server's permissions, start a server with them, and give that test another environment and the server's address:

```go
client := laraveltest.New(t, bootstrap.Options(), laraveltest.Env(map[string]string{
	"APP_ENV":  "local",
	"NATS_URL": server.ClientURL(),
}))
```

**Always set `NATS_URL` with it**, or the test publishes to your development server. `APP_ENV=local` also changes whatever else your application reads from it.

[Back to laravel-nats](../README.md)
