# Configuration

Register `laravelnats.Install()` in [bootstrap/app.go](../README.md#installation). Set `QUEUE_CONNECTION=nats` for jobs and `CACHE_STORE=nats` for the cache. Messaging works with any queue or cache driver.

## Environment variables

| Variable | Sets | Default |
| --- | --- | --- |
| `NATS_URL` | The servers, separated by commas | None, so an embedded server runs |
| `NATS_EMBEDDED_PORT` | The embedded server's loopback port | `4222` |
| `NATS_EMBEDDED_DIR` | Where the embedded server keeps jobs | `storage/nats` |
| `NATS_QUEUE` | The connection's default queue | `default` |
| `NATS_QUEUE_STREAM` | The stream. The lease bucket is `<stream>_LEASES` | `LARAVEL_QUEUES` |
| `NATS_QUEUE_SUBJECT` | The subject prefix | `laravel.queues` |
| `NATS_QUEUE_REPLICAS` | Replicas of the queue's stream and bucket, the cache bucket and the events stream | `1` |
| `NATS_QUEUE_BLOCK_FOR` | Seconds an idle `Reserve` waits for a push | `0` |
| `NATS_CACHE_BUCKET` | The cache's key-value bucket | `LARAVEL_CACHE` |
| `NATS_EVENTS_SUBJECTS` | Comma-separated subjects for the [managed events stream](messaging.md#streams-and-retention) | None |
| `NATS_EVENTS_STREAM` | Name of the managed events stream | `LARAVEL_EVENTS` |
| `NATS_EVENTS_MAX_AGE` | How long to keep events. Use `0` for no age limit | `7d` |
| `NATS_OUTBOX` | Enable the [transactional outbox](outbox.md) | `false` |

For external servers, use **nats-server 2.14 or later**. The package does not check the version. Older servers may leave expired cache keys in storage. See [Authentication and TLS](production.md#authentication) for credentials.

## Embedded server

`laravel dev` runs the web server and the queue worker as separate processes, so they share one embedded server. The first process to connect starts the server on `127.0.0.1:4222`, and the others connect to it. When that process stops, as it does each time `laravel dev` rebuilds, the next process to reconnect starts the server again with the jobs it kept. A lock on `storage/nats` keeps two processes from running a server on it at once.

The embedded server listens only on loopback and takes no credentials or TLS, so the application refuses to start when you set them without `NATS_URL`. While it runs, the `nats` CLI reaches it with no options.

In production, each process logs a warning when it uses an embedded server, because each host then has its own queue that only its own workers see. That suits a single-host app. For more than one host, set `NATS_URL`.

To run a server you made yourself inside the process, pass it as `Embedded`. The driver then connects to it in memory and ignores `NATS_URL`:

```go
laravelnats.Install(func(cfg *laravelnats.Config) { cfg.Embedded = ns })
```

## Access the connection

To use NATS directly, call `laravelnats.Connection(ctx)`. It returns the connection that the queue and the cache use, and connects first if needed, so it works with the embedded server and the settings above. The application closes it when it stops.

You can also build a driver yourself with `laravelnats.New(nc, laravelnats.Options{...})` and add it to `laravel.Options.QueueConnections`.

[Back to laravel-nats](../README.md)
