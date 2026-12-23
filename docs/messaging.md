# Messaging

Use Core NATS for live updates that can be missed. Use JetStream when subscribers need to catch up after downtime. A durable publish confirms storage. A durable subscription tracks which messages the handler has acknowledged. You can use either with services written in any language.

## Choose a pattern

| You want to | Use | Requires storage? |
| --- | --- | --- |
| Tell other services something happened, and a missed message is fine | A `PublishOn` event | No |
| Tell other services something happened, and confirm storage | A `PublishDurableOn` event, with a stream that stores the subject | Yes |
| Publish from a transaction, and keep the message through a crash after the commit | [Transactional outbox](outbox.md) with either publish method | Yes, in the database until it is published |
| Send a message that isn't a Laravel event | `laravelnats.Publish`, or `laravelnats.PublishDurable` to store it | With `PublishDurable` |
| Send each live message to one member of a group | `Subscribe(...).Queue("workers")` | No |
| Turn each message into a Laravel event | `Event[T]` | No |
| Update state that every process keeps | `Subscribe` | No |
| Send or receive messages that aren't JSON | [`Raw`](#send-and-receive-messages-that-arent-json) | No |
| Handle slow messages in parallel | `Subscribe(...).Concurrency(n)` | No |
| Share work across processes with retries after downtime | `Subscribe(...).Durable("name")` or `Event[T](...).Durable("name")` | Yes |
| Read a consumer managed by another team | `Subscribe(...).Bind("STREAM", "name")` or `Event[T](...).Bind("STREAM", "name")` | Yes |
| Update state that every process keeps, without losing messages during a network break | `Subscribe(...).Durable("name").Fanout()` | Yes |
| Skip messages the stream stored before the subscription existed | `.Durable("name")` with a `DeliverPolicy` in [`Configure`](#start-position) | Yes |
| Reject messages with fields that the handler's type doesn't have | `Subscribe(...).Strict()`, `Event[T](...).Strict()`, or `Reply(...).Strict()` | No |
| Ask another service and wait for the answer | `Request[T]` | No |
| Collect several answers to one request | `RequestMany[T]` | No |
| Answer requests from other services | `Reply` | No |
| Stream several answers from one handler | `ReplyMany` | No |

## Publish events

You choose how each message goes out, as you do with `nats.go`. An event with a `PublishOn` method is a core publish, like `nc.Publish`. An event with a `PublishDurableOn` method is a JetStream publish, like `js.Publish`. Dispatch it as usual:

```go
type OrderCreated struct {
	OrderID int64 `json:"order_id"`
}

func (OrderCreated) PublishOn() string { return "orders.created" }

err := event.Dispatch(ctx, OrderCreated{OrderID: 42})
```

The message is the event's JSON, `{"order_id":42}`, with no Laravel envelope, so any NATS client can read it. The publish doesn't need the queue, so it works with any `QUEUE_CONNECTION`.

The NATS listener builds the subject and encodes the message at dispatch. Changes that later listeners make to the event don't change the message. In a database transaction, the message waits for the commit and a rollback discards it. Without the outbox, an event whose `AtDispatch()` returns `true` publishes immediately, even if the transaction later rolls back.

A core publish doesn't wait for anyone, so clients that aren't connected miss the message. A matching stream can still store the message.

To wait for a storage acknowledgement, use `PublishDurableOn`:

```go
type PaymentReceived struct {
	PaymentID string `json:"payment_id"`
	Cents     int64  `json:"cents"`
}

func (PaymentReceived) PublishDurableOn() string { return "payments.received" }

func (e PaymentReceived) MessageID() string { return "payment-" + e.PaymentID }
```

The dispatch waits for the stream that stores the subject to acknowledge the message, and fails when no stream stores it. It never falls back to a core publish. `MessageID() string` is optional, and the stream drops copies with the same ID within its duplicate window. For a [managed subject](#streams-and-retention), the package creates the events stream before the first publish. When the stream is gone, such as after someone deletes it while the app runs, the publish creates it again and tries once more. An event can't have both methods, and dispatching one that does fails.

### Put event fields in the subject

Name a token in the subject, and add a `nats` tag to the field that fills it. Other fields need no `nats` tag:

```go
type Shipped struct {
	ID    string `json:"id" nats:"id"`
	Grams int    `json:"grams"`
}

var shipped = laravelnats.MustPattern[Shipped]("orders.{id}.shipped")

func (Shipped) PublishOn() string { return shipped.String() }

err := event.Dispatch(ctx, Shipped{ID: "7", Grams: 300}) // publishes to orders.7.shipped
```

**`MustPattern` checks the tags when the app starts**, and panics when `Shipped` has no field for a token. You can also return the string `"orders.{id}.shipped"` from `PublishOn`, but then a missing tag fails only when you dispatch the event. The values are always checked when you publish.

Exactly one exported string or integer field must have the tag. An embedded struct can hold it, even if the outer struct has a field with the same Go name. A field with `json:"-"` fills the subject and stays out of the body. Publishing can read a field through an embedded pointer if it isn't nil. `NewPattern` and `MustPattern` require an embedded value instead, so `Params` can fill the field in a zero value.

The publish fails with an error that wraps `nats.ErrBadSubject` for a nil event pointer, a missing or duplicate tag, or an invalid token such as `""`, `7.eu` or `7 8`. Joining strings instead would send the ID `7.eu` to `orders.7.eu.shipped`. Return `""` from `PublishOn` only to skip the publish on purpose.

`PublishDurableOn`, `Publish` and `PublishDurable` fill tokens in the same way:

```go
var weighed = laravelnats.MustPattern[Weighed]("orders.{id}.weighed")

err := laravelnats.Publish(ctx, weighed.String(), Weighed{ID: "7", Grams: 300})
```

When the value isn't in the message, [build the subject](#name-subject-tokens) from a struct that holds it. `Request` and `RequestMany` don't fill tokens.

### Handle failures and publish without an event

A subject or encoding error fails the dispatch before commit and stops later listeners. A send error also fails the dispatch if the message goes out immediately. If the send fails after commit, Laravel reports the error but cannot roll back the transaction. Use the [outbox](outbox.md) for retries.

To publish a message that isn't an event, call `laravelnats.Publish(ctx, "audit.login", v)` for a core publish, or `laravelnats.PublishDurable(ctx, "payments.refunded", v)` for a JetStream publish.

`Publish`, `PublishDurable`, `Request` and `RequestMany` accept `WithHeader` for one value or `WithHeaders` for a `nats.Header`. `WithHeaders` copies the values when you create the option, so you can reuse it even if the original map changes. Both publish functions also accept `WithMessageID`:

```go
return laravelnats.PublishDurable(ctx, "payments.refunded", refund,
	laravelnats.WithHeaders(nats.Header{"X-Trace": {traceID}, "X-Tag": {"billing", "refund"}}),
	laravelnats.WithMessageID(refundID),
)
```

Header names are case-sensitive. Repeating a name appends values in order. `Nats-Msg-Id` takes one non-empty value without spaces around it, and each JetStream expectation takes one non-empty value. In a `Subscribe`, `Reply` or `ReplyMany` handler, or a listener for an incoming `Event`, call `laravelnats.MessageFrom(ctx)` to read the incoming subject and headers, such as `m.Header.Get("X-Trace")`. Use `Values` to read all values for a name. Treat the headers as read-only. In a durable subscription, `m.Metadata` holds the JetStream metadata, such as the stream sequence and the delivery count.

`PublishDurable` can check the stream before it stores a message. For example, to publish only if nobody has updated this order since you read it:

```go
err := laravelnats.PublishDurable(ctx, "orders.123", order,
	laravelnats.WithExpectStream("ORDERS"),
	laravelnats.WithExpectLastSequencePerSubject(lastSeq),
)
if errors.Is(err, laravelnats.ErrConflict) {
	return reloadOrder(ctx)
}
return err
```

Use the stream sequence of the last message on that subject, not a message count. Zero requires that the subject has no messages. `WithExpectLastSequenceForSubject(seq, subject)` checks another subject in the same stream. `WithExpectLastSequence(seq)` and `WithExpectLastMsgID(id)` check the last message across the whole stream. If JetStream rejects an expectation, `errors.As` can still recover the `*jetstream.APIError`.

Get the sequence from `laravelnats.LastSequence(ctx, "orders.123")`, which returns 0 when the subject has no messages, or from `MessageFrom(ctx).Metadata.Sequence.Stream` in a durable handler. To chain writes without reading again, pass `WithAck(&ack)` and use `ack.Sequence` as the expectation of the next publish:

```go
var ack jetstream.PubAck
for _, change := range changes {
	if err := laravelnats.PublishDurable(ctx, "orders.123", change,
		laravelnats.WithExpectLastSequencePerSubject(seq),
		laravelnats.WithAck(&ack),
	); err != nil {
		return err
	}
	seq = ack.Sequence
}
```

The expectations and `WithAck` don't compile with core `Publish`, which also refuses the equivalent NATS headers. Inside an [outbox](outbox.md) transaction, `PublishDurable` accepts only `WithExpectStream`. It rejects sequence and last message ID checks before writing a row because the caller can't handle a conflict after commit. It rejects `WithAck` too, because nothing is published before the commit. The outbox applies the same rules to the equivalent headers. Unsupported options and headers return an error that wraps `nats.ErrInvalidArg`.

In tests, which run with `APP_ENV=testing`, publishing checks the subject and encodes the message, but sends nothing, so tests need no NATS server. An invalid subject, or a value that can't be encoded, fails as it does in production. `LastSequence` returns an error instead, because it has no sequence to give. To publish and handle messages in a test, use [`natstest`](testing.md), which runs a real server inside the test.

[examples/events](../examples/events) runs core publishes, and [examples/stream](../examples/stream) runs durable ones.

To recover from a crash between commit and publish, enable the [transactional outbox](outbox.md).

## Upgrade from v0.8.0

`APP_NAME` no longer selects a queue group or prefixes a JetStream consumer name. In both, v0.8.0 replaced every character outside `[A-Za-z0-9_-]` with `_`, so `APP_NAME=pizza.shop` used `pizza_shop`. Check the names on the server, including any queue or consumer permissions, before deploying.

| Subscription | v0.9.0 default | Keep v0.8.0 delivery for `APP_NAME=shop` |
| --- | --- | --- |
| Live `Subscribe` or `Event` | Every matching subscriber gets a copy | Add `.Queue("shop")` to share work across replicas |
| `Reply` or `ReplyMany` | One responder in `q` | Add `.Queue("shop")` to keep the old group |
| `.Durable("payments")` | Consumer `payments` | Use `.Durable("shop_payments")` to resume the existing consumer |

Keep the same group during a rolling upgrade. A plain subscription receives its own copy alongside a queue group, and two different groups both handle the same request. To switch groups, pause publishers and drain the old listeners before starting replacements.

Check `nats consumer info <stream> <name>` before deploying. Use the full existing name to resume. An unused name starts a separate consumer that handles every message the stream still keeps again. For durable fanout, check permissions for the new `name_<id>` prefix.

**A new durable consumer now starts with the first stored message.** v0.8.0 started with new messages. An existing consumer keeps its position, but if someone deletes it, the listener creates it again from the first stored message. Durable fanout creates a consumer each time a process starts, so it now replays the stream on every restart. To keep the old behavior, set [`DeliverNewPolicy`](#start-position).

**A message that fails its last try stays in the stream.** v0.8.0 terminated it. If you collect dead letters, read the `MAX_DELIVERIES` advisory as well as `MSG_TERMINATED`.

**The events stream has no age limit, and deduplicates for 2 minutes.** v0.8.0 deleted events after 7 days and dropped repeated message IDs for 5 minutes. An existing stream loses the old values when v0.9.0 first sets it up. To keep them, add `s.MaxAge` and `s.Duplicates` to the `ConfigureEvents` callback that sets your subjects. A second callback replaces the first:

```go
cfg.ConfigureEvents = func(s *jetstream.StreamConfig) {
	s.Subjects = []string{"payments.>"} // your existing settings
	s.MaxAge = 7 * 24 * time.Hour
	s.Duplicates = 5 * time.Minute
}
```

**If the events stream has `Sources`, set `s.Duplicates`.** NATS gives such a stream no default window, so without it the stream stores every repeated message ID.

During a rolling upgrade, a v0.8.0 process that sets up the stream restores its 7-day limit and deletes older events.

**The events stream keeps subjects that you no longer declare.** v0.8.0 removed them, which stopped other applications and older versions from storing their events. To stop storing a subject, delete it from your configuration, then remove it from the stream with `nats stream edit`. If a new subject partly overlaps a stored one, such as `*.paid` with `orders.*`, the server refuses both together and the listener does not start. Edit the subjects of the stream first.

**Each kind of subscription has its own type, so invalid combinations no longer compile.** Most registrations stay the same. Change these:

- Remove `Fanout()` from a live `Subscribe` or `Event`, which already fans out. Durable subscriptions and replies keep it.
- Remove `ReplayAll()`, which is now the default. Replace `ReplayFrom(t)` with a [start position](#start-position).
- Declare a variable as `laravelnats.Subscription` if it can hold different kinds, such as `Subscribe(...)` in one branch and `Subscribe(...).Queue("shop")` in another.

**`Durable` manages settings for every reader.** If the new name already exists, check its filter, retry policy, limits and metadata. `Durable` can overwrite those settings, including the filter, or remove metadata. Use [Bind](#bind-to-an-existing-consumer) to share work without changing the configuration, or choose an unused name for independent delivery.

## Handle messages

List the subjects to handle in `Install`. `Event` decodes each message from JSON and dispatches it as a Laravel event, so your listeners handle it. `Subscribe` calls a handler that takes a context and the decoded message, as a listener does:

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	cfg.Subscriptions = []laravelnats.Subscription{
		laravelnats.Event[events.OrderProcessed]("orders.processed"),
		laravelnats.Subscribe("prices.updated", ForgetPrice),
		laravelnats.Subscribe("images.uploaded", ResizeImage).Queue("images").Concurrency(8),
	}
})

func ForgetPrice(ctx context.Context, e PriceUpdated) error {
	return cache.Forget(ctx, "price:"+e.SKU)
}
```

An event that `Event` dispatches must not publish to a subject the subscription receives, or it would receive itself forever. The listener checks the event's zero value at startup and each decoded event against the incoming subject before dispatch.

Another reader can change a JetStream consumer's filters while the listener runs. Before dispatching an event that would publish to a different subject, the listener asks JetStream for the current filters. If a filter matches or the consumer has no filters, the listener also checks the stream's subjects when available. For example, a consumer filtered to `regions.>` can safely publish to `regions.eu.moved` if its stream stores only `regions.*.planned`. If either request fails, the listener follows the consumer's retry policy instead of dispatching the event.

An event with a [named token](#put-event-fields-in-the-subject), such as `orders.{id}.shipped`, is refused at startup when the subscription receives every subject of the pattern. When it receives only some, such as `orders.7.*`, the listener rejects each message that would publish back to it. It also rejects a message whose fields can't fill the subject.

The `nats:listen` command runs the subscriptions. `laravel dev` doesn't start it, so run it in another terminal, next to the web server and the queue worker, and restart it after you change its code:

```shell
go run . nats:listen
```

Live `Subscribe` and `Event` use plain Core NATS subscriptions. Each matching subscription gets a copy, even when several run in the same process. If three billing processes listen on `orders.created`, all three receive each order.

Use `Queue("billing")` to send each order to one member of `billing`. Any NATS client on the same subject and group can share the work. [Replies](#request-and-reply) default to `q`.

**Handle one subject in two separate ways.** Use separate groups so one process sends a receipt and one records the audit for each order:

```go
laravelnats.Subscribe("orders.created", SendReceipt).Queue("receipts"),
laravelnats.Subscribe("orders.created", RecordAudit).Queue("audit"),
```

### Send and receive messages that aren't JSON

Use `laravelnats.Raw` in place of a JSON type to send or receive a body as it is, such as text, Protobuf or a sensor's binary format:

```go
laravelnats.Subscribe("sensors.{id}", RecordReading).Queue("readings"),
laravelnats.Reply("device.{id}.command", RunCommand),

func RecordReading(ctx context.Context, body laravelnats.Raw) error {
	return readings.Store(ctx, laravelnats.Param(ctx, "id"), body)
}

err := laravelnats.Publish(ctx, "sensors.7", laravelnats.Raw(frame))
reply, err := laravelnats.Request[laravelnats.Raw](ctx, "device.7.command", laravelnats.Raw("status"))
```

`Publish`, `PublishDurable`, `Request`, `RequestMany`, `Subscribe`, `Reply` and `ReplyMany` all take `Raw`. Everything else stays the same, including `Durable`, middleware, retries and the [outbox](outbox.md). You can mix the two, such as a JSON request with a `Raw` reply. To accept an empty reply, request a `Raw`.

- **`Raw` is the whole message.** A plain `[]byte`, a `*Raw`, or a `Raw` inside a struct, is sent as JSON, which encodes the bytes in base64.
- Return [`Reject`](#retries) for a body that you can't parse. `Strict` has no effect.
- An empty `Raw` from `ReplyMany` looks like the end marker to `UntilEmpty`. If an empty value means something, set a header on the values with `ReplyHeaders(ctx)`. The end marker has no headers, so the caller can stop at the first message without that header, using `Sentinel`.

### Name subject tokens

`Subscribe`, `Event`, `Reply` and `ReplyMany` accept a name in braces for a single token. For example, `billing.{account}.invoice` registers `billing.*.invoice` with NATS. A durable consumer uses that filter unless you override it in `Configure`. Keep native `*` and `>` when you don't need a name. Use a unique name starting with a letter or underscore, followed by letters, digits or underscores (ASCII).

**Before upgrading to v0.8**, check subscriptions for literal braces. A literal `orders.{id}` now receives every subject matching `orders.*`. Other uses of braces, such as `orders.prefix{id}`, fail registration. Rename literal tokens in producers and consumers before upgrading. Update permissions, stream filters and stored-message handling to match. There is no escape syntax.

Read `laravelnats.Param(ctx, "account")` in middleware or the handler. It returns the raw token, or `""` if the parameter is absent. `MessageFrom(ctx)` still gives the concrete subject. Parameters identify parts of a subject. They do not authenticate a caller.

Publishing [fills named tokens from the message](#put-event-fields-in-the-subject). For `Request`, or to publish with values that aren't in the message, declare a pattern with a struct that has one exported string or integer field per name:

```go
type InvoiceSubject struct {
	Account int64 `nats:"account"`
}

var invoices = laravelnats.MustPattern[InvoiceSubject]("billing.{account}.invoice")

subject, err := invoices.Build(InvoiceSubject{Account: 7})
if err != nil {
	return err
}
```

`Build` rejects empty tokens, dots, wildcards, braces, whitespace and control characters. **It can't tell a missing integer from `0`**, so set every field. A pattern can't contain anonymous wildcards. `Request` and `RequestMany` do not fill tokens. They refuse a subject with braces, so a pattern can't reach a handler as if it were a value. The events stream takes native subjects, such as `billing.*.paid`, and the app refuses to start when one has braces.

Share the pattern between callers and listeners: register `invoices.String()` and read `invoices.Params(ctx)` in the handler. `Params` fills only the tagged fields. `MustPattern` panics on an invalid declaration, such as a name without a field or a tag that the pattern doesn't name. `NewPattern` returns the error.

Return an error from `Params` as it is. An invalid token, such as `07` or a number too large for the field, is already marked with `Reject`. A subscription to a different pattern is a mistake in the listener, so its error is not. Use string fields for identifiers that must retain their spelling. See a [typed credit contract](application.md#layout-2-let-a-native-client-call-billing) for a full example.

### Run services separately

One binary can run separate roles. Put subscriptions in a named service in `Config.Services`:

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	cfg.Subscriptions = []laravelnats.Subscription{
		laravelnats.Event[events.UserSignedUp]("users.signed_up"),
	}
	cfg.Services = []laravelnats.Service{
		{Name: "billing", Subscriptions: []laravelnats.Subscription{
			laravelnats.Reply("billing.invoice", Invoice).Concurrency(4),
			laravelnats.Event[events.OrderPaid]("orders.paid").Durable("payments"),
		}},
	}
})
```

`nats:listen` runs every subscription: those in `Config.Subscriptions` and those of every service. `nats:listen --service=billing` runs only the billing subscriptions. Repeat the option to run more services, such as `--service=billing --service=shipping`. `nats:listen` refuses a name that no service has, and lists the names.

A service changes only which processes run its subscriptions. With three `nats:listen` processes and two `nats:listen --service=billing` processes, all five receive each plain billing event. They share `billing.invoice` requests in `q` and `orders.paid` messages through the `payments` consumer. Only the first three receive `users.signed_up`.

Service names use letters, digits, `-` and `_`. The app refuses to start when two services have the same name, a service has no subscriptions, a service's subscription shares a subject and queue group with another subscription, a service has a `nil` middleware, a service has a [version](#discover-services) that is not a semantic version, or a service has a description or metadata without a version.

### Run middleware around a service

`Service.Middleware` runs around each message of the service's subscriptions, in every `nats:listen` process that runs them. The first entry runs outermost. Subscriptions in `Config.Subscriptions` and direct calls of a handler from HTTP or Go don't run it, so keep checks that every caller needs in the handler's Go function.

```go
func Audit(ctx context.Context, next func(context.Context) error) error {
	msg, _ := laravelnats.MessageFrom(ctx)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	start := time.Now()
	err := next(ctx)
	slog.InfoContext(ctx, "handled", "service", "billing", "subject", msg.Subject, "took", time.Since(start), "failed", err != nil)
	return err
}

cfg.Services = []laravelnats.Service{
	{Name: "billing", Middleware: []laravelnats.Middleware{Audit}, Subscriptions: billing},
}
```

A middleware starts before the message is decoded, inside the listener's trace span. `ctx` carries `MessageFrom` and, in a reply, `ReplyHeaders`. Call `next` once and synchronously with `ctx` or a context derived from it, or return an error without calling it, such as `Reject` or a `*ReplyError`. Returning `nil` without calling `next` is a failure. A second call of `next` returns an error and runs nothing. A panic in a middleware is recovered, so outer middleware and the listener still finish. A deadline in a middleware only tells the handler to stop. It can't undo work the handler did.

To deny a message for good, return `Reject` around a `*ReplyError`. A `Reply` caller gets the code, and a durable subscription drops the message without retries. A `*ReplyError` on its own gives the caller the same code, but a durable subscription [tries the message again](#retries):

```go
return laravelnats.Reject(&laravelnats.ReplyError{Code: "access_denied", Description: "Access denied"})
```

To only observe the work, return the error from `next`. The listener keeps the first failure, with its `*ReplyError` or `Reject` meaning, even when a middleware returns `nil` or another error. For example, if `next` fails and middleware returns `errors.Join(err, auditErr)`, the listener keeps the original outcome and reports the audit failure separately.

When a middleware fails or panics after the handler succeeds, the listener reports the failure and then:

| Subscription | What the caller or stream gets |
| --- | --- |
| `Reply` | One error reply instead of the value. The listener holds the value until the middleware returns. The reply drops headers that the handler set, and keeps the headers that a middleware set. |
| `ReplyMany` | The values already sent, then one error and the end marker. Values are sent at once, not held. |
| Core `Subscribe` or `Event` | Nothing more. The message isn't delivered again. |
| Durable `Subscribe` or `Event` | The message is acknowledged and isn't tried again. A failure before the handler succeeds keeps the usual retry rules. |

After a late failure, the caller can't tell whether the work committed. Commit writes, audit rows and outbox records inside the handler before it returns. Don't commit a transaction in a middleware after `next`: a failed commit would look like a late failure, and the durable message wouldn't be tried again. A header in a message proves no identity, so a middleware can't authenticate a caller by reading one.

### Discover services

Set `Version` on a service to advertise it to NATS service discovery. Then `nats micro ls`, `nats micro info`, `nats micro stats` and `nats micro ping` show it next to micro services in other languages:

```go
cfg.Services = []laravelnats.Service{
	{Name: "billing", Version: "1.4.0", Description: "Invoices and credits",
		Metadata: map[string]string{"team": "finance"}, Subscriptions: billing},
}
```

Each `nats:listen` process that runs the service is one instance with its own ID. A process that runs everything and a process with `--service=billing` are two billing instances. The `Reply` and `ReplyMany` subscriptions of the service are its endpoints. Events, durable subscriptions, services without `Version` and subscriptions in `Config.Subscriptions` are not advertised.

| Field | Shows |
| --- | --- |
| Name | The service name as written, such as `billing`. Service names are shared by the whole NATS account, so give two apps on one account different service names |
| Version | A semantic version without a `v` prefix, such as `1.4.0`. Read it from an environment variable to give every role the release version |
| Description, Metadata | Returned by `nats micro info`. They need `Version` |
| Endpoint name | The subject template with `_` between tokens, such as `billing_account_invoice` for `billing.{account}.invoice`. A `*` token becomes `any` and `>` becomes `all`. `Queue("east")` adds `_east`. An explicit `Queue("q")` adds `_q`. `Fanout` adds `_fanout`. The default queue adds no suffix |
| Endpoint subject | The NATS subject the listener subscribes to, such as `billing.*.invoice` |
| Endpoint metadata | `kind` is `reply` or `stream`. A `Fanout` reply has no queue group |

Changing `APP_NAME` keeps the same endpoint names. Reordering subscriptions also keeps their names, except when several `Fanout` replies share the same subject template. Those replies get their numbers in declaration order. Adding a reply can rename an existing endpoint if their names collide. For example, `billing_quote` becomes `billing_quote_2` when you add `billing.quote`, because `billing.quote` sorts first.

The statistics count a request when it finishes, after the middleware and the reply. The processing time starts when the request gets a [concurrency](#delivery-and-concurrency) slot, so it excludes the time it waited for one. A stream counts as one request. Each error reply counts once: a rejection, a decode error, a handler error, a late middleware failure or a failed send. The last error is the code and description that the caller got, such as `pricing_unavailable:Try again later.`, never the private cause. When only the end marker of a successful stream fails to send, the last error is the send error. A `Reply` message without a reply subject counts as a request but never as an error, because no caller gets the error. The counters are per process and reset when it restarts. Use [traces](production.md#trace-listener-work) for request metrics.

A process answers discovery only after the server confirms its subscriptions, so `nats micro ping billing` finds a new instance when it can receive messages. On shutdown, the process leaves discovery first, then finishes the messages it already has. The process needs [permission](production.md#permissions) to subscribe to `$SRV.>`.

### Strict decoding

By default, a subscription ignores unknown fields and decodes missing fields as zero. So when another service renames a field, the handler gets a zero value and no error. Add `Strict()` to a subscription to reject a message with a field that the handler's type doesn't have:

```go
laravelnats.Event[events.PaymentReceived]("payments.received").Durable("payments").Strict(),
laravelnats.Reply("pricing.quote", Quote).Strict(),
```

The subscription handles a rejected message as a message that doesn't decode. A core subscription reports it and drops it. A durable subscription reports it and drops it at once, without retries. A reply answers it with code `400` in `Nats-Service-Error-Code`. `Strict` doesn't reject missing fields. They still decode as zero.

### Delivery and concurrency

Each subscription handles one message at a time by default. Use `Concurrency(n)` to run up to `n` handlers in parallel. On SIGTERM, `nats:listen` stops accepting messages and drains its work. See [Deploy the listener](production.md#deploy-the-listener).

Core subscriptions deliver at most once.

- **A message sent while no subscriber is connected is lost.** This includes the gap while `nats:listen` restarts, a deploy, a network break, and the moment `laravel dev` hands the embedded server to another process.
- **A failed handler isn't tried again.** The error is reported, and the message is gone.
- **A subscriber that falls behind loses messages.** The client keeps up to 500,000 messages or 64 MB for each subscription, then drops new ones and logs a warning, and the server cuts off a client that reads too slowly. Use `Concurrency`, more processes, or `Durable`.
- **Order holds only within one process and one subscription at a concurrency of 1.** A queue group spreads messages across processes, so two messages can finish in either order.

## Durable subscriptions

To resume after downtime, add `Durable` to your subscription. Set the subjects in `ConfigureEvents` if the application manages the stream.

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	cfg.ConfigureEvents = func(s *jetstream.StreamConfig) {
		s.Subjects = []string{"payments.>"}
	}
	cfg.Subscriptions = []laravelnats.Subscription{
		laravelnats.Event[events.PaymentReceived]("payments.received").Durable("payments"),
	}
})
```

`Durable("payments")` uses the consumer `payments` on the stream that stores the subject. All readers of that consumer share work and acknowledgement state, even across apps. Use separate names for independent copies. The listener creates the consumer or updates its settings, including its [filters](#consumer-settings). A durable subscription can't use `Queue`.

A new consumer starts with the first message that the stream keeps, as in JetStream. Messages sent while no listener runs wait in the stream. Restart with the same name to resume.

The listener finds the stream by subject. If several streams store matching messages, it refuses to start and names them. Choose one with `Stream`, and add a subscription for each other stream:

```go
laravelnats.Subscribe("orders.>", AuditOrder).Durable("audit").Stream("ORDERS_EU"),
laravelnats.Subscribe("orders.>", AuditOrder).Durable("audit").Stream("ORDERS_US"),
```

### Bind to an existing consumer

Use `Bind` when another team owns the consumer. Leave the stream's subjects out of `ConfigureEvents` and `EventsSubjects` if that team also manages the stream.

```go
laravelnats.Subscribe("payments.received", RecordPayment).Bind("PAYMENTS", "ledger").Concurrency(4),
```

The listener reads the existing durable pull consumer `ledger` on the stream `PAYMENTS`, which can be a mirror. It acknowledges messages, so it advances the same position as other readers. It never creates, updates, deletes or recreates that consumer. A missing consumer fails startup. If the server reports its deletion, the listener exits with an error. Restart the listener after the owner restores or reconfigures it.

The consumer must use explicit acknowledgements and deliver message bodies. It can have no filter, one or several, but the subscription's subject must cover everything it delivers. For example, use `payments.*` for a consumer that filters `payments.received` and `payments.refunded`. If the owner changes the filter and a delivery falls outside the subscription, the listener exits without acknowledging that message. Use a consumer without priority groups. If it sets `MaxRequestExpires`, allow at least one second. The listener requests batches by message count, without a byte limit.

`Bind` takes its retry limits and timing from JetStream, including unlimited deliveries. After the last try, the message stays in the stream and the server publishes a `MAX_DELIVERIES` advisory. A rejected or undecodable message still terminates immediately. Use `Strict` and `Concurrency` as usual. No other setting applies to a bound consumer.

### Retries

By default, `Durable` retries a handler error or panic after 1 second, 10 seconds, 1 minute, and 5 minutes. Use `Tries` and `Backoff` to change this, as in a job's options:

```go
laravelnats.Subscribe("payments.received", ChargePayment).
	Durable("charge").
	Tries(3).
	Backoff(time.Second, 10*time.Second),
```

`Tries` counts the first run. The last wait in `Backoff` repeats if there are more retries. After the last try, the message is reported and not delivered to that consumer again. It stays in the stream until the stream's retention removes it. On a work queue, it stays until a stream limit or you remove it. A message that doesn't decode is reported and terminated at once, which deletes it from a work queue. To collect both, see [Dead letters](#dead-letters). A message can arrive more than once, such as after a crash, so make the handlers idempotent. From the moment a message arrives until its handler returns, `nats:listen` tells the server it still has the message, so a slow handler, or a message that waits for one, keeps its lease.

A retry can't fix a bad message, such as one with a missing ID. To drop it at once, return the error through `laravelnats.Reject`. The message is reported and dropped without retries:

```go
func ChargePayment(ctx context.Context, e events.PaymentReceived) error {
	if e.OrderID == 0 {
		return laravelnats.Reject(errors.New("the payment has no order_id"))
	}
	// ...
}
```

`Reject` also works in a listener of an `Event` subscription. On a core subscription it changes nothing, because a core subscription never retries.

Later messages can arrive before a retry, so handlers may see messages out of order.

### Consumer settings

`Configure` runs once after the package fills in the JetStream consumer settings. Use it for settings without a method of their own, such as how many messages can wait for an acknowledgement:

```go
laravelnats.Subscribe("payments.received", ChargePayment).
	Durable("charge").
	Configure(func(c *jetstream.ConsumerConfig) {
		c.MaxAckPending = 100
		c.AckWait = time.Minute
	})
```

`Configure` runs last, so `MaxDeliver` overrides `Tries` and `BackOff` overrides `Backoff`. Set `MaxDeliver` to `-1` for unlimited retries, as in JetStream.

**Prefer `Backoff` to the native `BackOff`.** `BackOff` also replaces `AckWait`. With a first wait of 1 second, a process that pauses for longer than that loses its message to another process, and both handle it. `Backoff` keeps the 30-second `AckWait`.

To read several subjects through one consumer, subscribe to a subject that covers them and set `FilterSubjects`. The server delivers only those:

```go
laravelnats.Subscribe("orders.*", RecordOrder).
	Durable("ledger").
	Configure(func(c *jetstream.ConsumerConfig) {
		c.FilterSubjects = []string{"orders.created", "orders.paid"}
	})
```

The filters are native subjects, so use `*` and not a `{name}`. They can't overlap. The subject you pass to `Subscribe` still finds the stream and names the [subject tokens](#name-subject-tokens). If a filter delivers `users.42` to `orders.{account}`, the handler still runs and `MessageFrom` gives the actual subject. `Param(ctx, "account")` returns `""` and the typed pattern's `Params` returns an error.

**Filters follow JetStream, and you control them.** When you deploy a different subject or filter list under the same durable name, `nats:listen` updates the consumer:

- The consumer keeps its position. A subject that you add delivers the messages stored after that position, not earlier ones. To read those too, use a new durable name.
- The change applies to every process that reads the consumer. During a rolling deploy, old processes also receive the added subjects, and an old process that restarts puts its own filters back.
- Two applications that use the same durable name on one stream replace each other's filters, and one can stop receiving its messages. Give each application its own name, or use [`Bind`](#bind-to-an-existing-consumer) to read a consumer without changing it.

The application refuses to start if you change `Durable` or `AckPolicy`, set `DeliverSubject` or enable `HeadersOnly`. The listener acknowledges each message when its handler finishes, so it needs explicit acknowledgements. The listener reports progress every third of the shortest acknowledgement wait, so `AckWait` or each entry in `BackOff` must be at least 3 ns.

The package sets where a fanout consumer that it creates again starts, and a fanout consumer always has one replica. The server refuses to change some settings of a consumer that exists. When you change one, `nats:listen` fails to start, so give the subscription a new name.

### Dead letters

When a message doesn't decode, or the handler returns `Reject`, `nats:listen` reports the error and terminates the message. The server stops delivering it to that consumer and publishes a `MSG_TERMINATED` advisory with its stream sequence:

```json
{"type":"io.nats.jetstream.advisory.v1.terminated","stream":"LARAVEL_EVENTS","consumer":"shop_charge","consumer_seq":3,"stream_seq":1,"deliveries":3}
```

When a message fails its last try, the server stops delivering it to that consumer and publishes a `MAX_DELIVERIES` advisory with the same `stream_seq` field.

A message that failed its last try stays in the stream with every retention policy. A terminated message stays only with `LimitsPolicy`. `WorkQueuePolicy` and `InterestPolicy` can remove it immediately, so keep a separate copy if you need to recover it. The server publishes advisories with Core NATS, and a process that isn't connected misses them. To keep them, store them in a stream:

```sh
nats stream add DEAD_LETTERS --defaults \
  --subjects '$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.LARAVEL_EVENTS.>,$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.LARAVEL_EVENTS.>'
```

Then read `DEAD_LETTERS` with a durable consumer. For each advisory, get the message at `stream_seq` from the stream that `stream` names, such as `nats stream get LARAVEL_EVENTS 1` or `GetMsg` in the `jetstream` package, and save it where you keep dead letters. Get it before a stream limit removes it. `LARAVEL_EVENTS` has no limits by default.

- **Capture both advisories.** `MAX_DELIVERIES` covers failed retries and a process that stops during the last try. `MSG_TERMINATED` covers rejected and undecodable messages. A durable fanout process deletes its consumer when it stops, so a message that fails during shutdown can produce neither.
- **Consumer names end the subject.** The example uses `Durable("shop_charge")`. A fanout consumer's name ends with a random ID, so match consumers with `>`.
- **The reader needs permissions** to read `DEAD_LETTERS` and to publish `$JS.API.STREAM.MSG.GET.LARAVEL_EVENTS`.

### Start position

A new consumer starts with everything the stream keeps. This is the JetStream default, `DeliverAllPolicy`. To start elsewhere, set the native policy in `Configure`. For new messages only:

```go
laravelnats.Subscribe("payments.received", NotifyPayment).
	Durable("notify").
	Configure(func(c *jetstream.ConsumerConfig) { c.DeliverPolicy = jetstream.DeliverNewPolicy }),
```

To start with the messages stored at or after a time, set `DeliverByStartTimePolicy` and `OptStartTime`. A work queue stream accepts only the default. The start applies when the consumer is created, and a consumer that exists keeps its place. If someone deletes a shared consumer while listeners run, a listener creates it again with the start that the subscription sets, so handlers can see old messages again. With `DeliverNewPolicy`, it skips the messages stored before it creates the consumer again. If someone deletes the stream, the listener logs a warning, checks for the stream every 5 seconds, and creates the consumer when the stream exists again. A `Bind` subscription stops the listener with an error instead, because it never creates a consumer. To replay on purpose, give the subscription a new name:

```go
laravelnats.Event[events.PaymentReceived]("payments.received").Durable("payments-backfill"),
```

### Fanout

`Durable("name").Fanout()` gives every `nats:listen` process every stored message, for state that each process keeps. Each process creates its own consumer when it starts and deletes it when it stops. The consumer keeps messages for its process through a network break or a server restart, and retries failures as a shared consumer does. When a process crashes, the server deletes its consumer after 5 minutes without a reader. A process that is cut off longer than that creates its consumer again after the last message it finished. If someone deletes the stream and creates it again, the process starts with the first message of the new stream. A process that restarts gets a new consumer, which replays everything the stream keeps. For new messages only, set [`DeliverNewPolicy`](#start-position). For recent ones, set `DeliverByStartTimePolicy` with `OptStartTime`. A work queue stream gives each message to one consumer, so it refuses `Fanout`.

### Streams and retention

Retention belongs to the JetStream stream, not the subscription. Core NATS has no retention. Choose a policy when creating a stream:

```go
cfg.ConfigureEvents = func(s *jetstream.StreamConfig) {
	s.Subjects = []string{"images.uploaded"}
	s.Retention = jetstream.WorkQueuePolicy
}
cfg.Subscriptions = []laravelnats.Subscription{
	laravelnats.Subscribe("images.uploaded", ResizeImage).Durable("images"),
}
```

| Policy | When JetStream removes a message |
| --- | --- |
| `jetstream.LimitsPolicy` (default) | A stream limit expires or evicts it, independent of acknowledgements |
| `jetstream.InterestPolicy` | All interested consumers acknowledge it. With no matching consumer, the stream does not retain it |
| `jetstream.WorkQueuePolicy` | The worker acknowledges it. Consumer filters cannot overlap, so share one consumer across workers |

Stream age, size and count limits still apply to all three policies. `Queue("images")` only distributes live Core NATS messages. It does not store work.

Set `s.Subjects` in `ConfigureEvents` to manage `LARAVEL_EVENTS`. Use `s.Name` for another name. The application can add subjects to an existing stream with that name and replace its limits if the retention policy and subject transform match. It keeps subjects that you did not declare, so a rolling deploy or another application does not lose events. Two processes that change the subjects at the same moment can still overwrite each other, so start one process first when you add a subject. Applications that share a stream also overwrite its limits, so use a separate name for each application. A durable publish to a managed subject fails if another stream receives it.

Each process applies the configuration when `nats:listen` starts or on the first durable publish to the managed stream. Lowering `s.MaxAge` deletes older messages then.

**The events stream has no age, size or count limit by default, as in JetStream.** It grows until the server or account runs out of JetStream storage, and then durable publishes fail. In production, set a limit. For example, to keep a week of events:

```go
cfg.ConfigureEvents = func(s *jetstream.StreamConfig) {
	s.Subjects = []string{"payments.>"}
	s.MaxAge = 7 * 24 * time.Hour
}
```

You can also set `s.MaxBytes` or `s.MaxMsgs` there.

To read a stream that someone else owns, leave its subjects out of the managed stream. `Durable` finds it by subject, or by name with `Stream`. With no managed subjects, the package creates no events stream. The app refuses to start `nats:listen` when no stream stores a durable subscription's subject.

- **`MessageID` deduplicates only within the stream's duplicate window.** The server default is 2 minutes, or the stream's age limit when that is shorter. A stream with `Sources` has no default window and stores every repeat. A repeat after the window is stored again. Set `s.Duplicates` in `ConfigureEvents` for a longer window.
- **A stream keeps messages only up to its limits.** A consumer that is down longer than the retention period misses older messages. At a size limit, the default discard policy deletes the oldest messages.

[examples/events](../examples/events) runs a durable subscription, and [examples/stream](../examples/stream) demonstrates `Durable("name").Fanout()`, start positions and event retention.

## Request and reply

`Request` sends a message and waits for one answer. In the [events example](../examples/events), a Python service answers shipping requests.

```go
reply, err := laravelnats.Request[ShippingQuote](ctx, "shipping.quote", map[string]int{"items": 3})
if err != nil {
	return err
}
fmt.Println(reply.Value, reply.Header.Get("X-Carrier"))
```

`Request` waits until `ctx` ends, or 5 seconds when `ctx` has no deadline. When nothing listens on the subject, it fails at once with an error that wraps `nats.ErrNoResponders`. A reply with `Nats-Service-Error` or `Nats-Service-Error-Code` returns a `*laravelnats.ServiceError` with the available code and description. In tests, `Request` returns an error unless the test uses [`natstest`](testing.md), which is recommended, or sets `cfg.PublishInTests`.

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

`Reply` and `ReplyMany` join `q` by default, the same queue group as `nats.go/micro`. One responder in that group handles each request, even across apps with different `APP_NAME` values. This applies with or without service discovery. Use different subjects for unrelated operations. A reply can use `Queue`, `Fanout`, `Concurrency`, and `Strict`, but not `Durable`.

If separate apps each need to reply, give each a distinct explicit group. [Check the group before a rolling upgrade](#upgrade-from-v080).

`Request` has no strict option, because the caller decodes the reply. To reject unknown fields in a reply, request a `jsontext.Value` and decode it with `json.RejectUnknownMembers(true)`:

```go
raw, err := laravelnats.Request[jsontext.Value](ctx, "shipping.quote", map[string]int{"items": 3})
if err != nil {
	return err
}
var quote ShippingQuote
err = json.Unmarshal(raw.Value, &quote, json.RejectUnknownMembers(true))
```

### Request and reply headers

Pass `laravelnats.WithHeader("X-Request-ID", id)` to `Request` or `RequestMany`. Header names are case-sensitive. In the handler, read the request headers from `laravelnats.MessageFrom(ctx)` and set response metadata with `laravelnats.ReplyHeaders(ctx).Set("X-Carrier", "express")`. In `ReplyMany`, these response headers apply to subsequent replies until the handler changes or deletes them. The end marker carries no headers.

Outside a NATS reply, such as when HTTP calls the same Go function or middleware runs around a `Subscribe`, `ReplyHeaders` returns empty headers that nothing sends. So you can set a header without checking for a reply.

`Request` returns one `laravelnats.Response[T]`. `RequestMany` yields one per reply. Read the decoded value from `r.Value` and the headers from `r.Header`. The headers remain available when the service returns an error or the reply doesn't decode. A `*laravelnats.ServiceError` also carries the reply headers in `Header`. Treat incoming headers as untrusted input.

To show a request and its reply in one trace across applications, set `NATS_PROPAGATE_TRACES=true` on trusted connections. The calls and handlers stay the same. See [Join traces across NATS](production.md#join-traces-across-nats) for what crosses the wire and the trust checks to do first.

### Let callers choose what to do after a failure

An HTTP controller and a plain NATS client can call the same subject. Put checks that apply to both callers in the operation or its trusted service boundary. An HTTP middleware check alone cannot protect a direct request. A service name selects subscriptions, and a caller-supplied actor header proves no identity.

Return a `*laravelnats.ReplyError` to choose the public code and description. For example, a pricing handler can tell both callers to choose another product without making them match the error text:

```go
if soldOut {
	return PriceQuote{}, &laravelnats.ReplyError{
		Code:        "sold_out",
		Description: "Choose another product.",
	}
}
if err != nil {
	laravelnats.ReplyHeaders(ctx).Set("Retry-After", "5")
	return PriceQuote{}, &laravelnats.ReplyError{
		Code:        "pricing_unavailable",
		Description: "Try again later.",
		Cause:       err,
	}
}
```

`Reply` and `ReplyMany` send an empty body and set `Nats-Service-Error-Code` and `Nats-Service-Error` on failure. Other reply headers remain public. Read `se.Code` on a `*laravelnats.ServiceError`, or `msg.Header.Get("Nats-Service-Error-Code")` on a raw NATS reply. In a stream, check for an error before treating an empty body as the end. The error can follow valid results.

Both fields must be nonempty, single-line strings without control characters or surrounding whitespace. Codes are case-sensitive. A single `%w` wrapper preserves the public error without publishing the wrapper text. The outermost `*ReplyError` wins. `Reject` keeps the code and description of a `*ReplyError` that it wraps. Explicitly map joined errors and upstream `*ServiceError` values or the caller gets a generic `500`.

With `Cause`, the listener reports the typed error once through `laravel.Report`. Its text contains only the public code and description. The application's `Errors.Report` hook can inspect the cause with `errors.Is` or `errors.As`. Don't also report it manually. Laravel logs before calling the hook, so keep secrets out of public fields, headers and ordinary error messages.

**Upgrading from v0.7:** `Reject(err)` now sends `400` with `request rejected`, unless `err` is or wraps a `*ReplyError`. A decoding failure sends `400` with `invalid request`. Neither is reported. The listener logs the reason as a warning with the subject. To keep a deliberate public rejection message, return a `*ReplyError` with code `"400"` and that description, on its own or inside `Reject`. Durable subscription retry rules are unchanged.

Ordinary errors, panics, invalid public errors, encoding failures and replies larger than the server's `max_payload` send `500` with `internal service error`. Laravel reports the failure locally. Even if a custom JSON marshaler returns a `*ReplyError`, only the local report can unwrap the encoding failure. The marshaler cannot choose the public code or description.

| What the caller observes | What an HTTP controller can do |
| --- | --- |
| Service code `sold_out` | Ask the customer to choose another product. |
| Service code `500` or an unknown code | Return a generic failure. Don't assume a remote service sends safe descriptions. |
| `errors.Is(err, nats.ErrNoResponders)` | Return `503`. No subscription matched the request. |
| `errors.Is(err, context.DeadlineExceeded)` | Return `504`. The operation may still finish. Do not repeat a side effect unless it is safe to do so. |

A wildcard subscriber that only observes traffic can match the request without answering it. In that case the caller can time out even when the pricing service is offline.

### Share checks across handlers

Use a Go function that checks access to the requested resource using an identity the service has verified. Call it before the operation runs. Keep the decision separate from how each handler reports it:

- In `Reply`, return a `*ReplyError` with a code such as `access_denied` that an HTTP controller can map to `403`.
- In `ReplyMany`, check access inside the iterator before yielding any data. On denial, yield the error once and return. Start and finish tracing inside the iterator too. A `defer` in the function that returns the iterator runs before iteration starts.
- In a durable `Subscribe`, use `Reject` for a permanent denial. If replies share the check, wrap the `*ReplyError` in `Reject`. Return a normal error if the policy service is temporarily unavailable. Let the listener handle retries and acknowledgements.

These checks run after decoding. They cannot hide a subject or prevent a client from publishing to it. Configure NATS account and subject permissions separately.

### Collect several replies

`RequestMany` sends one request. To get one quote per carrier, give each carrier a different `Reply(...).Queue(name)` group. To ask every listening process, use `Reply(...).Fanout()` instead. All those processes run the handler even if the caller stops reading early.

```go
replies, err := laravelnats.RequestMany[ShippingQuote](ctx, "shipping.quote", map[string]int{"items": 3},
	laravelnats.MaxReplies(3), laravelnats.Stall(250*time.Millisecond))
if err != nil {
	return err
}
var quotes []ShippingQuote
for r, err := range replies {
	if err != nil {
		log.Print(err)
		continue
	}
	quotes = append(quotes, r.Value)
}
```

The loop stops after three replies or 250 ms without another reply after the first. A service or decoding error counts as one reply and doesn't prevent the next one. If the service sends an end marker, use `laravelnats.Sentinel(func(m *nats.Msg) bool { return m.Header.Get("Done") == "true" })` to stop before decoding that message.

Use `laravelnats.UntilEmpty()` for an empty end marker. It passes service errors through to the loop even when the payload is empty. With several responders, a marker from the first one to finish would stop collection for all of them.

The context deadline (5 seconds by default) ends collection normally unless you requested an end marker. If the deadline arrives before that marker, the loop yields `context.DeadlineExceeded` so you can detect an incomplete stream. `Stall` and `MaxReplies` still end collection normally if reached first. Only `RequestMany` accepts these stopping conditions. Explicit cancellation or `nats.ErrNoResponders` gives the loop a final error. Read the iterator once. Use `break` to release the inbox early. As with `Request`, use [`natstest`](testing.md) to send requests in tests.

### Stream results from one handler

Register `laravelnats.ReplyMany("shipping.quotes", Quotes)` in `Config.Subscriptions`. The handler returns a Go iterator:

```go
func Quotes(ctx context.Context, req ShippingRequest) iter.Seq2[ShippingQuote, error] {
	return func(yield func(ShippingQuote, error) bool) {
		for _, carrier := range carriers {
			quote, err := carrier.Quote(ctx, req)
			if !yield(quote, err) {
				return
			}
		}
	}
}
```

Call `RequestMany` with `laravelnats.UntilEmpty()`. Each value arrives as a separate message. The first error ends the stream with the same error headers as `Reply`. The handler sends an empty end marker even after an error or when there are no results. Allow enough response publishes for all results and the marker if you use NATS `allow_responses`.

`ReplyMany` ignores messages without a reply inbox. Core NATS doesn't tell the handler when the caller stops reading. Bound the work in the handler with its own timeout or result limit.

## Payloads and framework limits

- **Messages are JSON, except for [`Raw`](#send-and-receive-messages-that-arent-json).** The handler's type sets what decodes: unknown fields are ignored unless the subscription uses [`Strict`](#strict-decoding), missing fields are zero, and a message that doesn't decode is reported and dropped.
- **A message holds at most the server's `max_payload`, 1 MB by default.** A larger publish fails. Put large data, such as images, somewhere else and send a reference.
- **NATS can't be a broadcasting connection.** Laravel for Go v0.5.0 accepts only `reverb`, `log`, and `discard` for WebSockets.

[Back to laravel-nats](../README.md)
