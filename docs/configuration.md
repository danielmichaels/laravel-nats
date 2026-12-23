# Configuration

Register `laravelnats.Install()` once in [bootstrap/app.go](../README.md#installation). The drivers and messaging share one connection in each application. Choose the features independently:

- **Laravel drivers:** Set `QUEUE_CONNECTION=nats` for [jobs](queues.md), `CACHE_STORE=nats` for [cache and locks](cache.md), `SESSION_DRIVER=nats` for [sessions](sessions.md) or `FEATURE_STORE=nats` for [feature flags](feature-flags.md).
- **NATS messaging:** [Publish directly](messaging.md#publish-a-message) or register [subscriptions](messaging.md#handle-messages) in `Install`. Keep your existing drivers if you like. To connect messages to Laravel listeners, see [Laravel events and NATS](events.md).

`App.Close()` closes the shared NATS connection. If this process started the shared embedded server, it also stops the server and releases the storage lock. This works with any default queue, such as `QUEUE_CONNECTION=sync`, and when you replace the `nats` queue connection with your own.

**Don't use the queue connection name `nats-shutdown`.** The package registers it so that Laravel always closes the shared connection.

## Environment variables

| Variable | Sets | Default |
| --- | --- | --- |
| `NATS_URL` | The servers, separated by commas | None, so an embedded server runs |
| `NATS_EMBEDDED_PORT` | The embedded server's loopback port | `4222` |
| `NATS_EMBEDDED_DIR` | Where the embedded server keeps jobs | `storage/nats` |
| `NATS_QUEUE` | The connection's default queue | `default` |
| `NATS_INBOX_PREFIX` | Reply inbox prefix, such as `_INBOX.billing`, without a trailing dot or wildcard | `_INBOX` |
| `NATS_JETSTREAM_DOMAIN` | The [JetStream domain](#jetstream-domains) for every feature, such as `hub` | None |
| `NATS_JETSTREAM_API_PREFIX` | The JetStream API prefix, instead of a domain | `$JS.API` |
| `NATS_QUEUE_BLOCK_FOR` | Seconds an idle `Reserve` waits for a push | `0` |
| `NATS_CACHE_BUCKET` | The value bucket. Locks use `LARAVEL_LOCKS` by default and `LOCKS_<bucket>` for a custom bucket. | `LARAVEL_CACHE` |
| `NATS_SESSION_BUCKET` | The sessions' key-value bucket | `LARAVEL_SESSIONS` |
| `NATS_FEATURE_BUCKET` | The feature flags' key-value bucket | `LARAVEL_FEATURES` |
| `NATS_OUTBOX` | Enable the [transactional outbox](outbox.md) | `false` |
| `NATS_PROPAGATE_TRACES` | [Join traces across NATS](production.md#join-traces-across-nats) for `Request` and replies | `false` |

Give each store its own bucket. The app rejects duplicate stream names at startup, including the queue and events streams and the `KV_` streams behind the buckets. On first use, a store refuses to change an existing stream unless its only subject is `$KV.<bucket>.>`.

For external servers, use **nats-server 2.14 or later**. The package does not check the version. Older servers may leave expired cache keys in storage. See [Authentication and TLS](production.md#authentication) for credentials.

## JetStream domains

Set `NATS_JETSTREAM_DOMAIN=hub` when the application connects to a leaf node and its streams live in the `hub` domain. Queues, events, durable subscriptions, the cache, sessions and feature flags all use it. For a JetStream API imported from another account, set `NATS_JETSTREAM_API_PREFIX` to the imported prefix instead. Import the subjects that you publish and the acknowledgement subjects too. The stores and the queue leases write keys under the prefix, so also map the exported `$KV.>` to `<prefix>.$KV.>` in the import.

**Set `response: stream` on the export of the JetStream API.** The default allows one response for each request, so a listener that pulls several messages at once loses the others:

```text
exports: [
  { service: "$JS.API.>", response: stream, accounts: [APP] }
]
```

On a leaf node or with an imported prefix, replace `$JS.API` with the new prefix in the [permissions](production.md#permissions), such as `$JS.hub.API`. The stores write keys through that prefix too, so allow `$JS.hub.API.$KV.<bucket>.>` instead of `$KV.<bucket>.>`. A connection made directly to a server in the domain keeps the original permissions.

**Use different subjects in each domain.** Jobs and events are published to plain subjects, which cross a leaf node connection. If streams in both domains store `laravel.queues.>`, each stores the job and it runs twice. Set another `QueueSubject` and other event subjects for the applications in one domain.

## Configure the streams

Each stream and bucket has its native JetStream configuration in `Config`. The package fills in its defaults before your `Install` function runs, so change only what you need:

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	cfg.Replicas = 3
	cfg.EventsStream.Subjects = []string{"payments.>"}
	cfg.EventsStream.MaxAge = 7 * 24 * time.Hour
	cfg.EventsStream.MaxBytes = humanize.GiByte
	cfg.QueueStream.MaxBytes = 2 * humanize.GiByte
	cfg.QueueLeases.MaxBytes = 256 * humanize.MiByte
	cfg.CacheStream.MaxBytes = 512 * humanize.MiByte
	cfg.LocksStream.MaxBytes = 16 * humanize.MiByte
	cfg.SessionsStream.MaxBytes = 512 * humanize.MiByte
	cfg.FeaturesStream.MaxBytes = 64 * humanize.MiByte
})
```

| Field | Resource | Default name |
| --- | --- | --- |
| `EventsStream` | The events stream. Without `Subjects`, the package creates none | `LARAVEL_EVENTS` |
| `QueueStream` | The stream of every queue. If you set `Subjects`, they must cover the `QueueSubject` prefix, `laravel.queues` by default | `LARAVEL_QUEUES` |
| `QueueLeases` | The stream behind the queue's lease bucket, for settings such as storage limits and replicas | `KV_LARAVEL_LEASES` |
| `CacheStream` | The stream behind the [value bucket](cache.md#how-it-maps-to-kv) | `KV_LARAVEL_CACHE` |
| `LocksStream` | The stream behind the lock bucket. Its limits are independent of `CacheStream` | `KV_LARAVEL_LOCKS` |
| `SessionsStream`, `FeaturesStream` | The streams behind the session and feature buckets | `KV_LARAVEL_SESSIONS`, `KV_LARAVEL_FEATURES` |

`cfg.Replicas` sets the replicas of every resource whose own `Replicas` is zero. When both are zero, an existing resource keeps its count and a new one gets one replica.

To rename a bucket, set its [environment variable](#environment-variables), or set the stream's `Name` to `KV_` and the bucket. The lease bucket takes its name from the queue stream instead. Leave `Subjects` empty on the lease and store streams, because the package derives them from the name.

**The application refuses to start when a setting can't work.** The error names the stream, the field and the value it needs.

| Resource | Required settings |
| --- | --- |
| Queue, leases, events and stores | `NoAck = false` and `Sealed = false` so writes can succeed and receive an acknowledgement |
| Queue, leases and stores | No `SubjectTransform`, `DenyPurge` or `DiscardNewPerSubject`. Consumers and keys use their original subjects, clear operations need purge access and stores must replace keys. |
| Queue | `WorkQueuePolicy`, `AllowMsgSchedules` and `AllowRollup` so jobs can wait for workers and delayed jobs can run. JetStream rejects `DiscardNew` with schedules. |
| Queue leases | The package's `Name` and `MaxAge`, `MaxMsgsPerSubject = 1` and `LimitsPolicy`, so each job has one current reservation |
| Stores | `LimitsPolicy` so keys stay readable without a consumer |
| Cache, locks and sessions | `AllowMsgTTL` so the server can expire each key |
| Cache and locks | `MaxMsgsPerSubject = 1` so only the current revision is visible |
| Locks | `DiscardNew` so a full bucket cannot evict live locks |

The lease bucket follows the queue stream. `LARAVEL_QUEUES` uses `LARAVEL_LEASES`, and a stream with another name uses `LEASES_<stream>`. Two streams can assign the same sequence number to different jobs, so sharing reservation records could cause a worker to skip a job. The driver keeps each record for 5 times `queue.Lease` to cover redelivery.

The queue stream, lease bucket and store buckets keep their subjects. The package refuses to change an existing stream of the same name with other subjects, retention or subject transform. **The application owns the events stream by name** and can add subjects and replace its limits. It keeps subjects that you no longer declare. Use a distinct name for each application sharing an account unless they deliberately manage the same stream.

Removing a limit requests the default on the next start. If the server refuses an update, such as a storage type change, the package returns the error without deleting the stream. **Renaming a stream doesn't move its data**, and the server refuses a new name for subjects that the old stream still stores.

The ownership check and the update are separate requests, because JetStream has no conditional update. If someone deletes one of these streams and creates another with the same name in the moment between them, the update applies the package's configuration to the new stream. Don't reuse the package's stream names for other streams.

## Embedded server

`laravel dev` runs the web server and the queue worker as separate processes, so they share one embedded server. The first process to connect starts the server on `127.0.0.1:4222`, and the others connect to it. When that process stops, as it does each time `laravel dev` rebuilds, the next process to reconnect starts the server again with the jobs it kept. A lock on `storage/nats` keeps two processes from running a server on it at once.

**Each application needs its own port.** An application connects only to an embedded server that uses the same `storage/nats` directory. If another application or your own `nats-server` holds the port, connecting fails with an error. To run two applications on one machine, set `NATS_EMBEDDED_PORT` to a free port in one of them. To use your own server, set `NATS_URL`, such as `NATS_URL=nats://127.0.0.1:4222`.

The embedded server listens only on loopback and takes no credentials or TLS, so the application refuses to start when you set them without `NATS_URL`. **Use it only when you trust every process that can reach that listener.** Any such process can read and write the buckets. While it runs, the `nats` CLI reaches it with no options.

In production, each process logs a warning when it uses an embedded server, because each host then has its own queue that only its own workers see. That suits a single-host app. For more than one host, set `NATS_URL`.

To run a server you made yourself inside the process, pass it to the client with `nats.InProcessServer`. Set `cfg.URL` too, or the package starts its own server. The client then connects in memory and doesn't use the address. Laravel closes the client connection. You must stop the server yourself after `App.Close()`:

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	cfg.URL = ns.ClientURL()
	cfg.NATSOptions = append(cfg.NATSOptions, nats.InProcessServer(ns))
})
```

## Access the connection

To use NATS directly, call `laravelnats.Connection(ctx)`. It returns the connection that the queue and the stores use, and connects first if needed, so it works with the embedded server and the settings above. Leave it open for Laravel to close on shutdown.

For the native JetStream API, call `laravelnats.JetStream(ctx)`. It applies `NATS_JETSTREAM_DOMAIN` or `NATS_JETSTREAM_API_PREFIX`, which `jetstream.New` on the connection does not. Use it for streams, key-value and object stores, or to publish many messages at once:

```go
js, err := laravelnats.JetStream(ctx)
if err != nil {
	return err
}
defer js.CleanupPublisher()
acks := make([]jetstream.PubAckFuture, len(readings))
for i, reading := range readings {
	if acks[i], err = js.PublishAsync("readings.imported", reading); err != nil {
		return err
	}
}
for _, ack := range acks {
	select {
	case <-ack.Ok():
	case err := <-ack.Err():
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
```

Check every future, because `PublishAsync` returns no error when the stream refuses a message, and `PublishAsyncComplete` doesn't report one. Each call of `JetStream` returns a new client. After its first asynchronous publish, a client keeps a subscription for acknowledgements until you call `CleanupPublisher`. Call it when you finish, because it also fails publishes that are still waiting.

Native calls skip the outbox, and they also run in the application's tests.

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
- With the [embedded server](#embedded-server), an updated process refuses to connect to a server that an old process runs, even with the same directory. It also refuses another application's server and your own `nats-server`. Set `NATS_EMBEDDED_PORT` or `NATS_URL` for those.

### Move your settings

Each stream and bucket now has its [native configuration](#configure-the-streams) in `Config`. The old names don't compile, and the streams and buckets on the server don't change.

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
| `cfg.Embedded = ns` | `nats.InProcessServer(ns)` in `cfg.NATSOptions`, with [`cfg.URL` set](#embedded-server) |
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

If you call `jetstream.New` on `laravelnats.Connection(ctx)`, call `laravelnats.JetStream(ctx)` instead. The old call still compiles, but its client ignores `NATS_JETSTREAM_DOMAIN` and `NATS_JETSTREAM_API_PREFIX`. See [Access the connection](#access-the-connection).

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
