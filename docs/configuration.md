# Configuration

Register `laravelnats.Install()` in [bootstrap/app.go](../README.md#installation). Set `QUEUE_CONNECTION=nats` for jobs, `CACHE_STORE=nats` for the cache, `SESSION_DRIVER=nats` for sessions and `FEATURE_STORE=nats` for feature flags. Each works without the others, and messaging works with any of them or none.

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

**Use different subjects in each domain.** Jobs and events are published to plain subjects, which cross a leaf node connection. If streams in both domains store `laravel.queues.>`, each stores the job and it runs twice. Set another `Queues.Subject` and other event subjects for the applications in one domain.

## Configure the streams

Set subjects, stream names, replicas and retention in Go. Each callback runs after the package applies your `Install` settings. `cfg.Replicas` sets the initial replica count for each resource. Each callback can override it. Zero keeps the existing count or creates a new resource with one replica.

| Field | Resource |
| --- | --- |
| `Queues.ConfigureStream` | The queue stream, `LARAVEL_QUEUES` by default. Its subjects must cover the `Queues.Subject` prefix, which defaults to `laravel.queues` |
| `Queues.ConfigureLeases` | The queue's lease bucket, for settings such as storage limits and replicas |
| `ConfigureEvents` | The events stream, `LARAVEL_EVENTS` by default. Set `s.Name` to rename it. |
| `ConfigureLocks` | The [lock bucket](cache.md#how-it-maps-to-kv), `LARAVEL_LOCKS` by default. Its limits are independent of `ConfigureCache`. |
| `ConfigureCache`, `ConfigureSessions`, `ConfigureFeatures` | The stream behind each store's bucket |

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	limit := func(bytes int64) func(*jetstream.StreamConfig) {
		return func(s *jetstream.StreamConfig) { s.MaxBytes = bytes }
	}
	cfg.Queues.ConfigureStream = limit(2 * humanize.GiByte)
	cfg.Queues.ConfigureLeases = func(kv *jetstream.KeyValueConfig) { kv.MaxBytes = 256 * humanize.MiByte }
	cfg.ConfigureEvents = func(s *jetstream.StreamConfig) {
		s.Subjects = []string{"payments.>"}
		s.MaxBytes = humanize.GiByte
	}
	cfg.ConfigureCache = limit(512 * humanize.MiByte)
	cfg.ConfigureLocks = limit(16 * humanize.MiByte)
	cfg.ConfigureSessions = limit(512 * humanize.MiByte)
	cfg.ConfigureFeatures = limit(64 * humanize.MiByte)
})
```

A standalone driver takes the same callbacks in `laravelnats.QueueOptions`. It has no `Config`, so set the replicas in both callbacks:

```go
driver := laravelnats.New(nc, laravelnats.QueueOptions{
	ConfigureStream: func(s *jetstream.StreamConfig) { s.Replicas, s.MaxBytes = 3, 2*humanize.GiByte },
	ConfigureLeases: func(kv *jetstream.KeyValueConfig) { kv.Replicas, kv.MaxBytes = 3, 256*humanize.MiByte },
})
```

The package warns and ignores changes to required settings. Other callback settings still apply, including storage limits.

| Resource | Required settings |
| --- | --- |
| Queue, managed events and stores | `NoAck = false` and `Sealed = false` so writes can succeed and receive an acknowledgement |
| Queue and stores | No `SubjectTransform`, `DenyPurge` or `DiscardNewPerSubject`. Consumers and keys use their original subjects, clear operations need purge access and stores must replace keys. |
| Queue | `WorkQueuePolicy`, `AllowMsgSchedules` and `AllowRollup` so jobs can wait for workers and delayed jobs can run. JetStream rejects `DiscardNew` with schedules. |
| Stores | `LimitsPolicy` so keys stay readable without a consumer |
| Cache, locks and sessions | `AllowMsgTTL` so the server can expire each key |
| Cache and locks | `MaxMsgsPerSubject = 1` so only the current revision is visible |
| Locks | `DiscardNew` so a full bucket cannot evict live locks |

The driver chooses the lease bucket after `ConfigureStream` runs. `LARAVEL_QUEUES` uses `LARAVEL_LEASES` and custom streams use `LEASES_<stream>`. Two streams can assign the same sequence number to different jobs, so sharing reservation records could cause a worker to skip a job. The driver keeps each record for 5 times `queue.Lease` to cover redelivery. If `ConfigureLeases` changes `Bucket` or `TTL`, the driver logs a warning for each changed field at construction and ignores only those changes.

The queue stream, lease bucket and store buckets keep their subjects. The package refuses to change an existing stream of the same name with other subjects, retention or subject transform. **The application owns the events stream by name** and can add subjects and replace its limits. It keeps subjects that you no longer declare. Use a distinct name for each application sharing an account unless they deliberately manage the same stream.

Removing a limit requests the default on the next start. If the server refuses an update, such as a storage type change, the package returns the error without deleting the stream. **Renaming a stream doesn't move its data**, and the server refuses a new name for subjects that the old stream still stores.

The ownership check and the update are separate requests, because JetStream has no conditional update. If someone deletes one of these streams and creates another with the same name in the moment between them, the update applies the package's configuration to the new stream. Don't reuse the package's stream names for other streams.

## Embedded server

`laravel dev` runs the web server and the queue worker as separate processes, so they share one embedded server. The first process to connect starts the server on `127.0.0.1:4222`, and the others connect to it. When that process stops, as it does each time `laravel dev` rebuilds, the next process to reconnect starts the server again with the jobs it kept. A lock on `storage/nats` keeps two processes from running a server on it at once.

**Each application needs its own port.** An application connects only to an embedded server that uses the same `storage/nats` directory. If another application or your own `nats-server` holds the port, connecting fails with an error. To run two applications on one machine, set `NATS_EMBEDDED_PORT` to a free port in one of them. To use your own server, set `NATS_URL`, such as `NATS_URL=nats://127.0.0.1:4222`.

The embedded server listens only on loopback and takes no credentials or TLS, so the application refuses to start when you set them without `NATS_URL`. **Use it only when you trust every process that can reach that listener.** Any such process can read and write the buckets. While it runs, the `nats` CLI reaches it with no options.

In production, each process logs a warning when it uses an embedded server, because each host then has its own queue that only its own workers see. That suits a single-host app. For more than one host, set `NATS_URL`.

To run a server you made yourself inside the process, pass it as `Embedded`. The driver then connects to it in memory and ignores `NATS_URL`:

```go
laravelnats.Install(func(cfg *laravelnats.Config) { cfg.Embedded = ns })
```

## Access the connection

To use NATS directly, call `laravelnats.Connection(ctx)`. It returns the connection that the queue and the stores use, and connects first if needed, so it works with the embedded server and the settings above. The application closes it when it stops.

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

You can also build a driver yourself with `laravelnats.New(nc, laravelnats.QueueOptions{...})` and add it to `laravel.Options.QueueConnections`.

## Upgrade from v0.9.0

**If you use the outbox, run the migration before you start updated processes.** It adds the `base64` column. Without that column, every publish through the outbox fails, including JSON. Follow the [outbox instructions](outbox.md#enable-the-outbox).

These settings have new names. The old names don't compile, and the streams and buckets don't change.

| v0.9.0 | Now |
| --- | --- |
| `cfg.Driver.Replicas` | `cfg.Replicas` |
| `cfg.Driver` | `cfg.Queues` |
| `cfg.EventsStream` | `s.Name` in `ConfigureEvents` |
| `cfg.EventsMaxAge` | `s.MaxAge` in `ConfigureEvents` |
| `laravelnats.Options` | `laravelnats.QueueOptions` |
| `laravelnats.Options.Replicas` | `Replicas` in both `ConfigureStream` and `ConfigureLeases` |
| `laravelnats.Connect(url, options)` | `laravelnats.New(nc, options)` with [your own connection](#replace-connect) |

**Move `EventsMaxAge` rather than delete it.** Without `s.MaxAge`, the events stream has no age limit. If you already set `ConfigureEvents`, add the line to that callback, because a second one replaces it.

Options that only `RequestMany` or `PublishDurable` accept no longer compile with `Request` or `Publish`. If you keep options in a slice, use `[]laravelnats.RequestManyOption` for `RequestMany` and `[]laravelnats.PublishDurableOption` for `PublishDurable`.

### Replace Connect

`Connect` dialed on first use, tried again on each later use, and reconnected without a limit. `nats.Connect` dials at once, and by default returns an error when no server answers. To start while the server is down and keep trying, set both of these options:

```go
nc, err := nats.Connect(url,
	nats.RetryOnFailedConnect(true),
	nats.MaxReconnects(-1),
	// the options that you passed to laravelnats.Connect
)
if err != nil {
	return err
}
defer nc.Close()
driver := laravelnats.New(nc, laravelnats.QueueOptions{})
```

Pass the NATS options that you gave to `laravelnats.Connect` to `nats.Connect` instead. Close the connection yourself when the application stops, because the driver doesn't close it.

- **`nats.Connect` returns no error while the server is down.** Until the server answers, a queue call waits up to 5 seconds and then returns an error. Calls work again after the client connects, without a restart.
- **`RetryOnFailedConnect` needs `MaxReconnects(-1)`.** With a limit, the client closes the connection after its last try, and the driver can't open it again.
- **Wrong credentials still close the connection.** The client stops when the server refuses the same credentials twice, and `nats.Connect` may not return that error. Check `nc.Status()` and `nc.LastError()`, or set `nats.ClosedHandler`.

[Back to laravel-nats](../README.md)
