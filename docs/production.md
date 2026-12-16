# Production

## Clusters

List several servers in `NATS_URL`, separated by commas, and set `NATS_QUEUE_REPLICAS=3`. The stream and the lease bucket then have three replicas. A worker keeps its reservation when the server it is connected to fails, and settles the job through another server.

```dotenv
NATS_URL=nats://nats-1:4222,nats://nats-2:4222,nats://nats-3:4222
NATS_QUEUE_REPLICAS=3
```

Without `NATS_URL`, each host runs its own embedded server. Check the queue connection log on each host for the server, stream and replica count.

```text
INFO the nats queue connection is ready server=nats://nats-1:4222 stream=LARAVEL_QUEUES replicas=3
```

Review [queue durability](queues.md#durability), [cache limits](cache.md#limits-of-the-cache) and [event retention](messaging.md#streams-and-retention) before setting storage limits.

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

Grant only the permissions for the features each process uses. They assume the default stream `LARAVEL_QUEUES`, subject `laravel.queues`, and cache bucket `LARAVEL_CACHE`. If you change one, replace it in each line.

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

These examples cover the queue and cache. Add the relevant messaging permissions from the table when needed.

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

```shell
nsc edit user --name laravel \
  --allow-pub 'laravel.queues.>,$JS.ACK.LARAVEL_QUEUES.>,$KV.LARAVEL_QUEUES_LEASES.>,$JS.API.DIRECT.GET.KV_LARAVEL_QUEUES_LEASES.>,$JS.API.INFO,$JS.API.STREAM.*.LARAVEL_QUEUES,$JS.API.STREAM.*.KV_LARAVEL_QUEUES_LEASES,$JS.API.STREAM.MSG.GET.LARAVEL_QUEUES,$JS.API.CONSUMER.*.LARAVEL_QUEUES.>,$JS.API.CONSUMER.MSG.NEXT.LARAVEL_QUEUES.*,$KV.LARAVEL_CACHE.>,$JS.API.STREAM.*.KV_LARAVEL_CACHE,$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE' \
  --allow-sub '_INBOX.>,laravel.queues.*.jobs'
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

Run it in its own deployment only when message load and job load grow apart.

[Back to laravel-nats](../README.md)
