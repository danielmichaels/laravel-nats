# Production

## Trace listener work

Use Laravel's tracing configuration (`OTEL_EXPORTER_OTLP_ENDPOINT` or `laravel.Options.TracerProvider`). Without a configured tracer, the listener records no spans. It does not install an exporter or read trace context from NATS headers.

`nats:listen` starts a span when a concurrency slot becomes available, before decoding. `nats.reply` covers one request, including all `ReplyMany` results and the end marker. `nats.process` covers one Core subscription or event delivery, or one durable attempt through settlement. A retry gets a new span. Pass the handler's `ctx` to Laravel queries and other instrumented work to see them as children.

The listener records `messaging.system=nats`, the configured subscription pattern in `messaging.destination.template`, `nats.service` for a named service and `nats.delivery.attempt` when JetStream supplies it. Keep identifiers out of configured names. A failed attempt or error reply, including an expected rejection, sets error status with a fixed description. This does not change which errors Laravel reports.

The listener keeps trace and span IDs on Laravel reports but passes a non-recording span to the report hook. This prevents Laravel from copying the listener's error logs into span events. Logs can still contain concrete subjects and internal errors. Application logs written with the handler context can become span events. Keep secrets out of them and use [typed reply errors](messaging.md#let-callers-choose-what-to-do-after-a-failure) to separate public descriptions from private causes.

## Clusters

List several servers in `NATS_URL`, separated by commas. Set three replicas in Go so a worker keeps its reservation when its server fails and can settle the job through another server.

```dotenv
NATS_URL=nats://nats-1:4222,nats://nats-2:4222,nats://nats-3:4222
```

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	cfg.Driver.Replicas = 3
})
```

Without `NATS_URL`, each host runs its own embedded server. Check the queue connection log on each host for the server, stream and replica count.

```text
INFO the nats queue connection is ready server=nats://nats-1:4222 stream=LARAVEL_QUEUES replicas=3
```

On a hosted account that requires `max_bytes`, such as some Synadia Cloud accounts, set a limit for each resource you use with the [callbacks](configuration.md#configure-the-streams). Without one, the first use fails with error 10113. Review [queue durability](queues.md#durability), [cache limits](cache.md#limits-of-the-cache), [session limits](sessions.md#limits-of-sessions), [feature flag limits](feature-flags.md#limits-of-feature-flags) and [event retention](messaging.md#streams-and-retention) before setting storage limits.

## Authentication

Choose one authentication method if your server requires credentials. The app refuses to start if you set two, set half of a pair, or name a file that doesn't exist.

| Model | Variables |
| --- | --- |
| Token | `NATS_TOKEN` |
| User and password | `NATS_USER`, `NATS_PASSWORD` |
| NKey | `NATS_NKEY_SEED` (a seed file) |
| Decentralized JWT | `NATS_CREDS` (a credentials file), or `NATS_USER_JWT` and `NATS_USER_SEED` |

For mutual TLS, set `NATS_TLS_CERT` and `NATS_TLS_KEY` together. `NATS_TLS_CA` sets the CA that verifies the servers, and `NATS_TLS_HANDSHAKE_FIRST=true` matches servers with `handshake_first`. You can combine TLS with any of the models above. For an auth callout, or a JWT signed by a callback, add your own `nats.Option` values to `Config.NATSOptions`.

## Permissions

Grant only the permissions for the features each process uses. These examples assume the default stream `LARAVEL_QUEUES`, subject `laravel.queues`, and buckets `LARAVEL_CACHE`, `LARAVEL_LOCKS`, `LARAVEL_SESSIONS`, and `LARAVEL_FEATURES`. If you change `NATS_CACHE_BUCKET`, update both the value and lock names.

| Permission | Why |
| --- | --- |
| Publish `laravel.queues.>` | Push jobs |
| Publish `$JS.ACK.LARAVEL_QUEUES.>` | Delete, release, and renew jobs |
| Publish `$KV.LARAVEL_LEASES.>`, `$JS.API.DIRECT.GET.KV_LARAVEL_LEASES.>` | Write and read lease records |
| Publish `$JS.API.INFO`, `$JS.API.STREAM.*.LARAVEL_QUEUES`, `$JS.API.STREAM.*.KV_LARAVEL_LEASES`, `$JS.API.STREAM.MSG.GET.LARAVEL_QUEUES` | Set up the stream and bucket, clear queues, and read sizes |
| Publish `$JS.API.CONSUMER.*.LARAVEL_QUEUES.>`, `$JS.API.CONSUMER.MSG.NEXT.LARAVEL_QUEUES.*` | Create consumers and reserve jobs |
| Publish `$KV.LARAVEL_CACHE.>`, `$JS.API.STREAM.*.KV_LARAVEL_CACHE`, `$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE` | Set up, write, read, and flush the cache. Only needed when the app uses the `nats` cache store |
| Publish `$KV.LARAVEL_LOCKS.>`, `$JS.API.STREAM.*.KV_LARAVEL_LOCKS`, `$JS.API.STREAM.MSG.GET.KV_LARAVEL_LOCKS` | Set up, acquire, check and release cache locks, including scheduler locks |
| Publish `$KV.LARAVEL_SESSIONS.>`, `$JS.API.STREAM.INFO.KV_LARAVEL_SESSIONS`, `$JS.API.STREAM.CREATE.KV_LARAVEL_SESSIONS`, `$JS.API.STREAM.UPDATE.KV_LARAVEL_SESSIONS`, `$JS.API.STREAM.MSG.GET.KV_LARAVEL_SESSIONS`, `$JS.API.STREAM.PURGE.KV_LARAVEL_SESSIONS` | Set up, write, read, and destroy sessions. The purge permission also allows deleting all sessions |
| Publish `$KV.LARAVEL_FEATURES.>`, `$JS.API.STREAM.INFO.KV_LARAVEL_FEATURES`, `$JS.API.STREAM.CREATE.KV_LARAVEL_FEATURES`, `$JS.API.STREAM.UPDATE.KV_LARAVEL_FEATURES`, `$JS.API.STREAM.MSG.GET.KV_LARAVEL_FEATURES`, `$JS.API.STREAM.PURGE.KV_LARAVEL_FEATURES` | Set up, write, read, list, and purge feature values |
| Subscribe `_INBOX.>` | Receive replies |
| Subscribe `laravel.queues.jobs.>` | Wake up on new jobs. Only needed with `NATS_QUEUE_BLOCK_FOR` |
| Publish the subjects of your events, such as `orders.>` | Publish events. Only needed when you publish |
| Publish the subjects you send requests to, such as `shipping.quote` | Send requests. Only needed with `Request` or `RequestMany` |
| Publish `$JS.API.STREAM.NAMES` | Find the stream that stores a subject. Only needed with `Durable` |
| Publish `$JS.API.STREAM.NAMES`, `$JS.API.STREAM.INFO.<stream>`, `$JS.API.STREAM.MSG.GET.<stream>` | Read the last sequence of a subject. Only needed with `LastSequence`. For a stream that allows direct get, publish `$JS.API.DIRECT.GET.<stream>.>` instead of the message get |
| Subscribe the subjects of your subscriptions, such as `orders.processed` | Handle messages. Only needed for `nats:listen` |
| Publish `_INBOX.>`, or set `allow_responses` on the user | Answer requests. For `ReplyMany`, allow all replies plus the final empty message |
| Publish `$JS.API.STREAM.*.LARAVEL_EVENTS` | Set up the events stream. Only needed when the application configures managed event subjects |
| Publish `$JS.API.CONSUMER.*.<stream>.>`, `$JS.API.CONSUMER.MSG.NEXT.<stream>.*`, `$JS.ACK.<stream>.>` | Create, read, acknowledge, and delete the consumers of durable subscriptions, such as `$JS.API.CONSUMER.*.LARAVEL_EVENTS.>`. The create subject ends with the filter subject, and a fanout consumer's name ends with a random ID, so name the stream, not the consumer. Only needed with `Durable` |

**Anyone who can publish to `laravel.queues.>` can queue a job that your workers run**, so grant it only to your application. Anyone who can publish to `$KV.LARAVEL_CACHE.>` can change cached values. **Anyone who can publish to `$KV.LARAVEL_LOCKS.>` can overwrite lock owners.** Stream purge access to that bucket can release all locks. **Anyone who can read `KV_LARAVEL_SESSIONS` can read your sessions' data** unless `SESSION_ENCRYPT=true`, and anyone who can publish to `$KV.LARAVEL_SESSIONS.>` can change it or log users out.

The examples below cover the queue, cache, sessions and feature flags. Remove the lines for stores you don't use, and add the relevant messaging permissions from the table when needed.

### Server configuration

```conf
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
            "$KV.LARAVEL_LEASES.>"
            "$JS.API.DIRECT.GET.KV_LARAVEL_LEASES.>"
            "$JS.API.INFO"
            "$JS.API.STREAM.*.LARAVEL_QUEUES"
            "$JS.API.STREAM.*.KV_LARAVEL_LEASES"
            "$JS.API.STREAM.MSG.GET.LARAVEL_QUEUES"
            "$JS.API.CONSUMER.*.LARAVEL_QUEUES.>"
            "$JS.API.CONSUMER.MSG.NEXT.LARAVEL_QUEUES.*"
            "$KV.LARAVEL_CACHE.>"
            "$JS.API.STREAM.*.KV_LARAVEL_CACHE"
            "$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE"
            "$KV.LARAVEL_LOCKS.>"
            "$JS.API.STREAM.*.KV_LARAVEL_LOCKS"
            "$JS.API.STREAM.MSG.GET.KV_LARAVEL_LOCKS"
            "$KV.LARAVEL_SESSIONS.>"
            "$JS.API.STREAM.INFO.KV_LARAVEL_SESSIONS"
            "$JS.API.STREAM.CREATE.KV_LARAVEL_SESSIONS"
            "$JS.API.STREAM.UPDATE.KV_LARAVEL_SESSIONS"
            "$JS.API.STREAM.MSG.GET.KV_LARAVEL_SESSIONS"
            "$JS.API.STREAM.PURGE.KV_LARAVEL_SESSIONS"
            "$KV.LARAVEL_FEATURES.>"
            "$JS.API.STREAM.INFO.KV_LARAVEL_FEATURES"
            "$JS.API.STREAM.CREATE.KV_LARAVEL_FEATURES"
            "$JS.API.STREAM.UPDATE.KV_LARAVEL_FEATURES"
            "$JS.API.STREAM.MSG.GET.KV_LARAVEL_FEATURES"
            "$JS.API.STREAM.PURGE.KV_LARAVEL_FEATURES"
          ]
        }
        subscribe: {
          allow: ["_INBOX.>", "laravel.queues.jobs.>"]
        }
      }
    }
  ]
}
```

For a decentralized JWT user, with `nsc`:

```shell
nsc edit user --name laravel \
  --allow-pub 'laravel.queues.>,$JS.ACK.LARAVEL_QUEUES.>,$KV.LARAVEL_LEASES.>,$JS.API.DIRECT.GET.KV_LARAVEL_LEASES.>,$JS.API.INFO,$JS.API.STREAM.*.LARAVEL_QUEUES,$JS.API.STREAM.*.KV_LARAVEL_LEASES,$JS.API.STREAM.MSG.GET.LARAVEL_QUEUES,$JS.API.CONSUMER.*.LARAVEL_QUEUES.>,$JS.API.CONSUMER.MSG.NEXT.LARAVEL_QUEUES.*,$KV.LARAVEL_CACHE.>,$JS.API.STREAM.*.KV_LARAVEL_CACHE,$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE,$KV.LARAVEL_LOCKS.>,$JS.API.STREAM.*.KV_LARAVEL_LOCKS,$JS.API.STREAM.MSG.GET.KV_LARAVEL_LOCKS,$KV.LARAVEL_SESSIONS.>,$JS.API.STREAM.INFO.KV_LARAVEL_SESSIONS,$JS.API.STREAM.CREATE.KV_LARAVEL_SESSIONS,$JS.API.STREAM.UPDATE.KV_LARAVEL_SESSIONS,$JS.API.STREAM.MSG.GET.KV_LARAVEL_SESSIONS,$JS.API.STREAM.PURGE.KV_LARAVEL_SESSIONS,$KV.LARAVEL_FEATURES.>,$JS.API.STREAM.INFO.KV_LARAVEL_FEATURES,$JS.API.STREAM.CREATE.KV_LARAVEL_FEATURES,$JS.API.STREAM.UPDATE.KV_LARAVEL_FEATURES,$JS.API.STREAM.MSG.GET.KV_LARAVEL_FEATURES,$JS.API.STREAM.PURGE.KV_LARAVEL_FEATURES' \
  --allow-sub '_INBOX.>,laravel.queues.jobs.>'
```

## Deploy the listener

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

Run it in its own deployment only when message load and job load grow apart. To scale one group of subscriptions apart from the others, put them in a [service](messaging.md#run-services-separately) and run more listeners with `args: ["nats:listen", "--service=billing"]`. They share the billing messages with the listeners that run everything.

[Back to laravel-nats](../README.md)
