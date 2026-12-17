# Sessions

`SESSION_DRIVER=nats` keeps each session in the JetStream key-value bucket `LARAVEL_SESSIONS`. Every server that reaches the same NATS servers reads the same sessions, so a load balancer needs no sticky sessions, and the sessions need no database table or Redis.

The store uses the same connection as the queue and the cache, and connects on the first request that uses a session. With no `NATS_URL`, it uses the shared embedded server.

In production, set `SESSION_ENCRYPT=true` and use TLS. Encryption protects the payload, but the session ID remains in the subject. A client that can write to the bucket can still delete sessions or replay a saved payload.

Use dedicated credentials and grant only the [permissions](production.md#permissions) the app needs. Give each app and environment separate buckets. Use separate NATS accounts for services that must not see each other's data. A client that can subscribe to `_INBOX.>` in the same account can also see other clients' replies, including session reads.

[examples/sessions](../examples/sessions) shares a session and a feature flag between two servers.

## How sessions map to KV

The bucket `LARAVEL_SESSIONS` is the stream `KV_LARAVEL_SESSIONS`. Each session is one key, its session ID, and its value is the payload that Laravel encodes, and encrypts when `SESSION_ENCRYPT=true`.

- Each write keeps the session for `SESSION_LIFETIME`, with a `Laravel-Expires` header and a `Nats-TTL`, as the cache does. A session that is idle for longer expires, and the server removes it, so no garbage collection is needed.
- With `SESSION_DRIVER=nats`, the package adds web middleware that keeps the session revision on each request. The store saves the session in one write with `Nats-Expected-Last-Subject-Sequence` set to that revision. If the revision changed, expired, or is unavailable, the store reads the session again and updates it only if it still exists. A request that overlaps a logout cannot bring the session back.
- Logout purges all revisions of the session ID without writing a marker, so it can remove the session even when the bucket is full. The [purge permission](production.md#permissions) also lets the app purge the entire session bucket.
- The store sets up the bucket as the [cache](cache.md#how-it-maps-to-kv) does. Each start applies the bucket's configuration, and `ConfigureSessions` changes it, such as to set a size limit.

## Limits of sessions

- **A password change leaves the other sessions in the bucket.** Laravel logs them out, because their password fingerprint no longer matches, but the store can't find a user's sessions, so their data stays until their lifetime ends. The `database` driver deletes them at once.
- **Expiry depends on each host's clock**, and **`client.Travel` doesn't move it**, as with the cache.
- **A session holds at most the server's `max_payload`**, 1 MB by default.
- **Purging or deleting the bucket logs out every user.** After a delete, the next request in each process fails, and the request after it creates the bucket again.
- **A full bucket can refuse new sessions and updates** rather than delete the oldest sessions. Laravel can still get an error when it saves a replacement session after logout. Size `MaxBytes` for your active sessions.
- **A max age on the bucket ends sessions early** when it is shorter than `SESSION_LIFETIME`. Each start replaces one set by hand, and the store logs a warning about one set by `ConfigureSessions`. Leave it unset.
- **One replica can lose recent writes**, as the queue can. Set `cfg.Driver.Replicas = 3` in production.

[Back to laravel-nats](../README.md)
