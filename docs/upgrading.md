# Upgrade laravel-nats

## Upgrade from v0.10.0

`cfg.QueueLeases` is now a `jetstream.StreamConfig`, like the settings of the other buckets. `MaxBytes`, `Replicas`, `Storage` and `Placement` keep their names. The bucket on the server doesn't change.

| v0.10.0 | Now |
| --- | --- |
| `cfg.QueueLeases.Bucket`, `TTL` | `Name` and `MaxAge`, which the package sets |
| `cfg.QueueLeases.MaxValueSize` | `MaxMsgSize` |
| `cfg.QueueLeases.Compression = true` | `Compression = jetstream.S2Compression` |

The queue no longer needs permission to publish `$JS.API.INFO`. Remove it once no v0.10.0 process runs, unless your own code calls `AccountInfo` or creates key-value buckets.

## Upgrade from v0.9.0

**If you use the outbox, run the migration before you start updated processes.** It adds the `base64` column. Without that column, every publish through the outbox fails, including JSON. Follow the [outbox instructions](outbox.md#enable-the-outbox).

**Stop every old process before you start updated ones.** Two changes don't work across versions:

- Old and new queue workers don't see each other's reservations. A job whose lease runs out while both run can run twice.
- With the [embedded server](configuration.md#embedded-server), an updated process refuses to connect to a server that an old process runs, even with the same directory. It also refuses another application's server and your own `nats-server`. Set `NATS_EMBEDDED_PORT` or `NATS_URL` for those.

### Move your settings

Each stream and bucket now has its [native configuration](configuration.md#configure-the-streams) in `Config`. The old names don't compile, and the streams and buckets on the server don't change.

| v0.9.0 | Now |
| --- | --- |
| `cfg.EventsSubjects`, `cfg.EventsMaxAge` | `cfg.EventsStream.Subjects`, `cfg.EventsStream.MaxAge` |
| `cfg.EventsStream = "NAME"` | `cfg.EventsStream.Name = "NAME"` |
| `cfg.CacheBucket = "NAME"` | `cfg.CacheStream.Name = "KV_NAME"`, or `NATS_CACHE_BUCKET=NAME` |
| `cfg.SessionBucket`, `cfg.FeatureBucket` | `cfg.SessionsStream.Name` and `cfg.FeaturesStream.Name`, also with `KV_`, or their variables |
| `cfg.ConfigureEvents`, `ConfigureCache`, `ConfigureLocks`, `ConfigureSessions`, `ConfigureFeatures` | Set the fields of `cfg.EventsStream`, `CacheStream`, `LocksStream`, `SessionsStream` and `FeaturesStream` |
| `cfg.Driver.Stream`, `cfg.Driver.ConfigureStream` | `cfg.QueueStream.Name`, the fields of `cfg.QueueStream` |
| `cfg.Driver.ConfigureLeases` | The fields of `cfg.QueueLeases` |
| `cfg.Driver.Subject`, `cfg.Driver.BlockFor` | `cfg.QueueSubject`, `cfg.QueueBlockFor` |
| `cfg.Driver.Replicas` | `cfg.Replicas` |
| `cfg.Embedded = ns` | `nats.InProcessServer(ns)` in `cfg.NATSOptions`, with [`cfg.URL` set](configuration.md#embedded-server) |
| `cfg.PublishInTests = true` | `APP_ENV=local` in [that test's environment](testing.md#test-permissions) |
| `*laravelnats.Package` | `laravel.Package`, returned by `laravelnats.Install` |

**Move `EventsMaxAge` rather than delete it.** Without `MaxAge`, the events stream has no age limit.

**Settings that the package ignored with a warning now stop the application.** The error names the field to remove. Laravel can print more errors after it, such as `CACHE_STORE is set to "nats", which isn't a cache store`, because the package didn't register. Fix the first error, and the others go away.

The fields for credentials, TLS files and the inbox prefix are gone. Their [environment variables](production.md#authentication) stay. If you set them in code, use the client's options:

| v0.9.0 | In `cfg.NATSOptions` |
| --- | --- |
| `cfg.Token` | `nats.Token` |
| `cfg.User`, `cfg.Password` | `nats.UserInfo` |
| `cfg.NKeySeed` | The option that `nats.NkeyOptionFromSeed` returns |
| `cfg.Credentials` | `nats.UserCredentials` |
| `cfg.UserJWT`, `cfg.UserSeed` | `nats.UserJWTAndSeed` |
| `cfg.TLSCA` | `nats.RootCAs` |
| `cfg.TLSCert`, `cfg.TLSKey` | `nats.ClientCert` |
| `cfg.TLSFirst` | `nats.TLSHandshakeFirst` |
| `cfg.InboxPrefix` | `nats.CustomInboxPrefix` |

### Replace publish options

| v0.9.0 | Now |
| --- | --- |
| `WithHeaders(headers)` | `WithHeader(name, value)`, repeated |
| `WithExpectStream(s)`, `WithExpectLastSequence(n)`, `WithExpectLastSequencePerSubject(n)`, `WithExpectLastMsgID(id)` | `WithHeader` with `jetstream.ExpectedStreamHeader`, `ExpectedLastSeqHeader`, `ExpectedLastSubjSeqHeader` or `ExpectedLastMsgIDHeader` |
| `WithExpectLastSequenceForSubject(n, subject)` | `WithHeader` with `ExpectedLastSubjSeqHeader`, and again with `ExpectedLastSubjSeqSubjHeader` |
| `WithAck(&ack)` | `Publish` on the [native client](messaging.md#publish-only-if-the-stream-hasnt-changed), which returns the acknowledgement |
| `LastSequence(ctx, subject)` | `GetLastMsgForSubject` on the native client's stream |

Options that only `RequestMany` accepts no longer compile with `Request`. If you keep them in a slice, use `[]laravelnats.RequestManyOption`.

### Check your JetStream clients

If you call `jetstream.New` on `laravelnats.Connection(ctx)`, call `laravelnats.JetStream(ctx)` instead. The old call still compiles, but its client ignores `NATS_JETSTREAM_DOMAIN` and `NATS_JETSTREAM_API_PREFIX`. See [Access the connection](configuration.md#access-the-connection).

### Check your events and tests

- **An event's message is fixed at dispatch.** In a transaction without the outbox, v0.9.0 built the message after the commit, so it included changes that listeners made to the event. Make those changes before you dispatch.
- **Tests that don't send messages still check them.** An invalid subject, or a value that can't be encoded, now returns an error instead of `nil`.
- **An event that came from NATS isn't published again.** v0.9.0 published it if its type named a different subject. Dispatching another event of the same Go type with the listener's context now runs only local listeners. To send it to NATS, [call `Publish` or `PublishDurable` explicitly](events.md#avoid-sending-a-message-back-to-yourself).
- **An application can now receive an event type that it also publishes.** v0.9.0 refused to start. If the application both dispatches and receives the event, its listeners [run twice](events.md#avoid-sending-a-message-back-to-yourself).
- **`nats:listen` exits with an error when its connection closes for good**, such as after `nats.MaxReconnects` attempts. Run it under a supervisor that restarts it. It still reconnects without limit by default.

### Replace Subject and Params

`laravelnats.Subject` and the `laravelnats.Params` map are gone, because a wrong name failed only when the code ran. Declare the pattern with a struct instead. `MustPattern` checks the names when the application starts. `NewPattern` is gone too:

```go
// v0.9.0
subject, err := laravelnats.Subject("billing.{account}.invoice", "account", "7")

// Now
type InvoiceSubject struct {
	Account string `nats:"account"`
}

var invoices = laravelnats.MustPattern[InvoiceSubject]("billing.{account}.invoice")

subject, err := invoices.Build(InvoiceSubject{Account: "7"})
```

To publish a message that holds the values, tag its fields and [let the publish fill the subject](messaging.md#put-event-fields-in-the-subject).

**Patterns whose names are known only at run time have no replacement.** Build that subject yourself, and check each value first. Refuse an empty value, and one that contains a dot, `*`, `>`, a brace, whitespace or a control character. The package can't find every bad value for you. `7.eu` adds a token, and a publish fills `{account}` from the message's own field.

### Replace manual queue registration

`laravelnats.New`, `laravelnats.Connect` and the concrete `laravelnats.Driver` type are gone. Remove the driver from `laravel.Options.QueueConnections`. Register `laravelnats.Install` once in `bootstrap/app.go`, or update your existing registration:

```go
Packages: []laravel.Package{
	laravelnats.Install(func(cfg *laravelnats.Config) {
		cfg.Queue = "billing"
		cfg.QueueStream.Name = "JOBS"
		cfg.QueueSubject = "jobs"
		cfg.Replicas = 3
	}),
},
```

Keep your existing default queue, stream name, subject prefix and replica count. **Set `cfg.Queue` or `NATS_QUEUE` to the `Queue` of your old connection.** Otherwise, jobs without a queue name go to `default`. `Options.Replicas` becomes `cfg.Replicas`, which applies to all managed resources. To change only the queue and its leases, set `cfg.QueueStream.Replicas` and `cfg.QueueLeases.Replicas` instead.

Set `NATS_URL` to your servers and move client options to `cfg.NATSOptions`. Laravel opens the shared connection on first use and closes it on shutdown. Use `QUEUE_CONNECTION=nats` and replace any custom connection name with `nats`.

`Install` does more than the driver did, and allows less:

- **It publishes your events.** If you registered only the driver before, dispatching an event with `PublishOn` or `PublishDurableOn` now sends it to NATS.
- It always makes its own connection, so you can't pass one that you opened. To use its connection, call `laravelnats.Connection(ctx)`.
- You can't call the driver's methods, such as `Push` or `Clear`. Use Laravel's queue API instead.
- An application can have only one NATS queue connection.

[Back to laravel-nats](../README.md)
