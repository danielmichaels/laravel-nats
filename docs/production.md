# Production

Start with [cluster sizing](#clusters), [authentication](#authentication) and [permissions](#permissions). The drivers and messaging can share a server without sharing access to every subject. For example, a dashboard that reads `orders.created` doesn't need permission to submit Laravel jobs.

| What the process does | What to run |
| --- | --- |
| Process Laravel jobs, including queued listeners and workflow steps | [`queue:work`](queues.md#what-runs-on-the-queue) |
| Handle subscriptions, incoming events or requests | [`nats:listen`](#deploy-the-listener) |
| Use the stores, publish messages or send requests only | No extra worker or listener for those operations. With the outbox, keep a [relay process](outbox.md#what-happens-on-commit) running. |

If the application does both kinds of work, run both commands as separate processes. Each process uses its own connection. Give them separate credentials if they need different permissions.

## Trace listener work

Use Laravel's tracing configuration (`OTEL_EXPORTER_OTLP_ENDPOINT` or `laravel.Options.TracerProvider`). Without a configured tracer, the listener records no spans. The package does not install an exporter. By default it does not send or read trace context in NATS headers, so each application starts its own traces.

`Request` records a local `nats.request` span whenever Laravel tracing is active, even with propagation off. It does not record the outgoing subject. Pass the incoming context to nested requests to keep their local spans under the calling operation.

`nats:listen` starts a span when a concurrency slot becomes available, before decoding and before [service middleware](messaging.md#run-middleware-around-a-service). `nats.reply` covers one request, including all `ReplyMany` results and the end marker. `nats.process` covers one Core subscription or event delivery, or one durable attempt through settlement. A retry gets a new span. Pass the handler's `ctx` to Laravel queries and other instrumented work to see them as children.

The listener records `messaging.system=nats`, the configured subscription pattern in `messaging.destination.template`, `nats.service` for a named service and `nats.delivery.attempt` when JetStream supplies it. Keep identifiers out of configured names. A failed attempt or error reply, including an expected rejection, sets error status with a fixed description. This does not change which errors Laravel reports.

The listener keeps trace and span IDs on Laravel reports but passes a non-recording span to the report hook. This prevents Laravel from copying the listener's error logs into span events. Logs can still contain concrete subjects and internal errors. Application logs written with the handler context can become span events. Keep secrets out of them and use [typed reply errors](messaging.md#let-callers-choose-what-to-do-after-a-failure) to separate public descriptions from private causes.

## Join traces across NATS

Set `NATS_PROPAGATE_TRACES=true` or `cfg.PropagateTraces = true` to show a caller and the service that answers it in one trace. The setting applies to the application's NATS connection. Calls and handlers do not change. Laravel still owns tracing, sampling and export.

When the setting is on:

- `Request` sends the W3C `traceparent` of its local span. It adds no `tracestate`, baggage or identity headers. If the caller sets `traceparent` or `tracestate` with `WithHeader`, `Request` sends that header unchanged and adds nothing.
- `Reply` and `ReplyMany` subscriptions continue the trace from one valid `traceparent`, in any letter case. A missing, invalid or repeated header starts a new trace. Laravel's sampler decides whether to record the span. The default sampler does not record an unsampled parent.
- Without a configured tracer, the application sends and reads no trace context.
- `RequestMany`, `Publish`, `PublishDurable`, `Subscribe`, `Event`, the outbox and the queue driver do not send or read trace context.

If adding `traceparent` would exceed the server's `max_payload`, `Request` omits the automatic header. It keeps the caller's headers and records the local span.

### Decide which connections to trust

Sampling happens before middleware can authorize a request. Permission to call billing does not imply permission to choose sampling. Neither an account mapping nor a named actor parameter authenticates `traceparent`.

Leave propagation off when trusted and untrusted callers reach the same subject. Separate credentials alone cannot tell a listener which requests to trust. To continue only gateway traces, give the gateway a private subject and export a different subject to customers. Run separate listeners with distinct credentials and enable propagation only on the private route. Check that imports, mappings and wildcard subscriptions keep the two routes separate.

- **Enable it only when every client that can publish to the application's reply subjects is trusted.** That client chooses the parent trace and, with a parent-based sampler, whether your spans are recorded. Check direct permissions, imports, exports, subject mappings and wildcards. An account, service name or header in a message does not prove who sent it.
- **Enable it only when every client that can read the application's requests may see its trace IDs.** A wildcard subscriber that only observes traffic also receives the header.
- **At public HTTP ingress, ignore incoming trace headers.** Set Laravel's `Tracing.IgnoreIncomingTraces`, or remove `traceparent` and `tracestate` at a trusted proxy. Otherwise a browser can choose the trace ID and the sampling decision that NATS then carries.
- Never use a trace ID to authorize work. In the handler, the header from `MessageFrom` is still untrusted input.

### Check NATS server message tracing first

nats-server 2.14 and later can trace a message that carries a sampled `traceparent` when the account sets `msg_trace` ([ADR-41](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-41.md)). The server then publishes a trace event to the account's destination. The event can include other headers of the message. If the publisher has no permission to publish to that destination, the server can refuse to deliver the request. The connection then logs a permissions error.

The package never sets `Nats-Trace-Dest`, changes permissions or sends a request again. Before you enable the setting, send a sampled request with the real credentials. Make sure that it arrives and that only trusted users read the trace events. If you need application traces only, use an account without `msg_trace`. On server versions that you have tested, you can also set `Nats-Trace-Dest: trace disabled` yourself with `WithHeader`.

## Clusters

List several servers in `NATS_URL`, separated by commas. Set three replicas in Go so a worker keeps its reservation when its server fails and can settle the job through another server.

```dotenv
NATS_URL=nats://nats-1:4222,nats://nats-2:4222,nats://nats-3:4222
```

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	cfg.Replicas = 3
})
```

Without `NATS_URL`, each host runs its own embedded server. Check the queue connection log on each host for the server, stream and replica count.

```text
INFO the nats queue connection is ready server=nats://nats-1:4222 stream=LARAVEL_QUEUES replicas=3
```

After a lost connection, each process logs a warning and reconnects without limit. It also keeps trying when the server rejects its credentials, so a process recovers after you rotate them on the server. A process that reads a rotated credentials file (`NATS_CREDS`) uses the new contents on its next attempt. For any other changed credential, restart the process. To limit the attempts, add `nats.MaxReconnects` to `Config.NATSOptions`. When the connection then closes, `nats:listen` returns an error so that a supervisor can restart it.

On a hosted account that requires `max_bytes`, such as some Synadia Cloud accounts, set a limit for each resource you use in the [stream settings](configuration.md#configure-the-streams). Without one, the first use fails with error 10113. Review [queue durability](queues.md#durability), [cache limits](cache.md#limits-of-the-cache), [session limits](sessions.md#limits-of-sessions), [feature flag limits](feature-flags.md#limits-of-feature-flags) and [event retention](messaging.md#streams-and-retention) before setting storage limits.

## Authentication

Choose one authentication method if your server requires credentials. The app refuses to start if you set two, set half of a pair, or name a file that doesn't exist.

| Model | Variables |
| --- | --- |
| Token | `NATS_TOKEN` |
| User and password | `NATS_USER`, `NATS_PASSWORD` |
| NKey | `NATS_NKEY_SEED` (a seed file) |
| Decentralized JWT | `NATS_CREDS` (a credentials file), or `NATS_USER_JWT` and `NATS_USER_SEED` |

For mutual TLS, set `NATS_TLS_CERT` and `NATS_TLS_KEY` together. `NATS_TLS_CA` sets the CA that verifies the servers, and `NATS_TLS_HANDSHAKE_FIRST=true` matches servers with `handshake_first`. You can combine TLS with any of the models above. To set any of these in code, or for an auth callout or a JWT signed by a callback, add the client's own options to `Config.NATSOptions`, such as `nats.UserCredentials(path)`. The app doesn't check those at startup.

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
| Publish `$JS.API.STREAM.NAMES` | Find the stream that stores a subject for `Durable`. Not needed with `Stream` or `Bind`. Also publish `$JS.API.STREAM.INFO.<stream>` for `Stream` or `Fanout` |
| Publish `$JS.API.CONSUMER.INFO.<stream>.<consumer>`, `$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>`, `$JS.ACK.<stream>.<consumer>.>` | Read and acknowledge messages with `Bind`. No consumer creation, update or deletion permission is needed. For a consumer without a filter, also publish `$JS.API.STREAM.INFO.<stream>` |
| Subscribe the subjects of your subscriptions, such as `orders.processed` | Handle messages. Only needed for `nats:listen` |
| Publish to the requester's inbox, or set `allow_responses` on the user | Allow one reply per advertised service for global discovery. For `ReplyMany`, allow all replies plus the final empty message |
| Subscribe `$SRV.>` | Answer [service discovery](messaging.md#discover-services). Only needed for a service with `Version`. A listener that can't subscribe stops at startup. Allow only operators to publish to `$SRV.>`, because the answers list every endpoint, its subject and the last error that callers got |
| Publish `$JS.API.STREAM.*.LARAVEL_EVENTS` | Set up the events stream. Only needed when the application configures managed event subjects |
| Publish `$JS.API.CONSUMER.*.<stream>.>`, `$JS.API.CONSUMER.MSG.NEXT.<stream>.*`, `$JS.ACK.<stream>.>` | Create, read, acknowledge, and delete the consumers of durable subscriptions, such as `$JS.API.CONSUMER.*.LARAVEL_EVENTS.>`. The create subject ends with the filter subject, and a fanout consumer's name ends with a random ID, so name the stream, not the consumer. Only needed with `Durable` |

**Anyone who can publish to `laravel.queues.>` can queue a job that your workers run**, so grant it only to your application. Anyone who can publish to `$KV.LARAVEL_CACHE.>` can change cached values. **Anyone who can publish to `$KV.LARAVEL_LOCKS.>` can overwrite lock owners.** Stream purge access to that bucket can release all locks. **Anyone who can read `KV_LARAVEL_SESSIONS` can read your sessions' data** unless `SESSION_ENCRYPT=true`, and anyone who can publish to `$KV.LARAVEL_SESSIONS.>` can change it or log users out.

### Protect request and reply subjects

Use separate credentials for each process role. `--service` selects subscriptions on the process's existing connection. It does not change the NATS user. Set `NATS_INBOX_PREFIX=_INBOX.billing` for billing and grant it subscribe access to `_INBOX.billing.>` for replies. A client with `_INBOX.>` subscribe access can read other clients' replies in the same NATS account.

The requester chooses the reply subject. With `allow_responses`, a responder can send a reply even to a subject its normal publish permissions deny. Put untrusted clients in a separate NATS account and import only the services they need. A publisher in the same account can forge `Nats-Request-Info`. Do not use it as proof of identity on a subject that accepts direct requests from untrusted publishers.

With `share: true` on a service import, `Nats-Request-Info` can include the requester's user JWT. Avoid logging raw headers or copying them into spans. Allow only the fields you need for diagnostics.

Global `$SRV.PING`, `$SRV.INFO` and `$SRV.STATS` queries use one reply inbox for every service. The default `allow_responses` permits only one reply. If a listener advertises billing and pricing, set `allow_responses: { max: 2 }` or grant publish access to the operator's inbox prefix. Otherwise `nats micro ls` can omit a service even when both services answer by name. Size the limit for the most services the connection advertises and any longer reply streams.

For `ReplyMany` across accounts, set `response: stream` on the service export. The default export passes only the first reply. With `allow_responses`, allow time and enough messages for the values, a possible terminal error and the empty end marker.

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

Run it in its own deployment only when message load and job load grow apart. To scale one group of subscriptions apart from the others, put them in a [service](messaging.md#run-services-separately) and run more listeners with `args: ["nats:listen", "--service=billing"]`. Each new listener receives every plain billing event. Use a queue group or shared durable consumer to divide work among listeners.

Check the listener separately from HTTP. Laravel's `/up` can return 200 even if the listener failed to start. Use a supervisor to restart `nats:listen` if it cannot connect at startup. If NATS denies a subscription, correct the subject or queue permissions before restarting.

The listener checks the connection's last error after flushing subscriptions. `Listening to … NATS subscriptions` is a startup signal only. Another connection error can mask a denial. Check for permission errors and verify delivery to the new process before retiring old listeners. A reply from a shared queue group could come from an old process.

For a service with a [version](messaging.md#discover-services), use `nats micro ls` to find the new instance ID and version. Run `nats micro info billing <id>` to check its endpoints. Compare `nats micro stats billing` before and after normal traffic. Check that the request count for the expected endpoint increases on that ID and that the error count stays flat. `nats micro ping billing` alone only confirms that the instance answers discovery queries.

On shutdown, `nats:listen` drains messages it already received and waits for handlers to finish. `SERVER_SHUTDOWN_TIMEOUT` does not limit this wait. Set deadlines on handler work and allow enough termination grace time for queued messages and running handlers to finish.

[Back to laravel-nats](../README.md)
