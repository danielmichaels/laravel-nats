# Cache and locks

`CACHE_STORE=nats` keeps cached values and [atomic locks](https://go.laravel.com/docs/cache#atomic-locks) in separate JetStream buckets. Every process and server that reaches the same NATS servers shares them, so these work without a database or Redis:

- `cache.Remember`, `cache.Add`, `cache.IncrementOrAdd`, and the rest of the `cache` package
- `cache.Lock`, including a lock taken in one process and released in another
- the scheduler's `OnOneRunner`, `WithoutOverlapping`, and `schedule:interrupt`
- debounced jobs (`DebounceFor`), unique jobs (`Unique` and `UniqueFor`), and rate limits

```go
s.Command("reports:generate").Fridays().At("17:00").OnOneRunner().WithoutOverlapping()
```

The store uses the same connection as the queue and the events, and connects the first time the app uses the cache. With no `NATS_URL`, it uses the shared embedded server, so the processes that `laravel dev` starts share one cache. The name works anywhere a store's name does, such as `cache.Use("nats")` and `CACHE_FAILOVER_STORES=nats,memory`.

[examples/cache](../examples/cache) runs the cache, a lock, a rate limit, and `OnOneRunner` across two servers.

## How it maps to KV

The default buckets are `LARAVEL_CACHE` for values and `LARAVEL_LOCKS` for locks. A custom `NATS_CACHE_BUCKET` gets its own lock bucket. For example, `NATS_CACHE_BUCKET=PIZZA` uses `PIZZA` and `LOCKS_PIZZA`. Each bucket is created on first use. A full cache does not prevent new locks unless the account or server also runs out of space.

Set limits independently with [`CacheStream` and `LocksStream`](configuration.md#configure-the-streams). For example, to evict old values but keep live locks:

```go
laravelnats.Install(func(cfg *laravelnats.Config) {
	cfg.CacheStream.MaxBytes = 512 << 20
	cfg.CacheStream.Discard = jetstream.DiscardOld
	cfg.LocksStream.MaxBytes = 16 << 20
})
```

Laravel adds `CACHE_PREFIX` before the store encodes a key or lock name. Laravel's default prefix, `<app>_cache_`, has no trailing dot, so it joins the first part of every name into one token. Set `CACHE_PREFIX=<app>.`, such as `CACHE_PREFIX=pizza.`, to filter on `pizza.>`. With `CACHE_PREFIX=pizza.`, a lock named `claim.orders.1.kitchen` uses `$KV.LARAVEL_LOCKS.pizza.claim.orders.1.kitchen`. Subscribe to `$KV.LARAVEL_LOCKS.pizza.claim.orders.1.*` to see every claim on order 1.

The store keeps letters, digits, `-`, `_`, `/`, and dots. If the prefixed name starts or ends with a dot or contains `..`, the store writes all its dots as `=2E`. It writes every other byte, including `=`, `*`, and `>`, as `=XX`. Read `users:count` with the default prefix like this:

```shell
nats kv ls LARAVEL_CACHE
nats kv get LARAVEL_CACHE 'laravel_cache_users=3Acount'
```

The store recognises these names immediately after `CACHE_PREFIX`. With `CACHE_PREFIX=pizza.`, use the following filters to watch writes:

| Laravel name | NATS filter |
|---|---|
| `framework/schedule-<hash>:overlap` | `$KV.LARAVEL_LOCKS.pizza.=schedule.*.overlap` |
| `framework/command:<length>:<command>` | `$KV.LARAVEL_LOCKS.pizza.=command.>` |
| `laravel:unique:<length>:<job>:<id>` | `$KV.LARAVEL_LOCKS.pizza.=laravel.unique.>` |
| `laravel:debounce:<job>:<id>` | `$KV.LARAVEL_CACHE.pizza.=laravel.debounce.>` |
| `laravel:flexible:created:orders.1` | `$KV.LARAVEL_CACHE.pizza.=laravel.flexible.created.orders.*` |

These rules also apply to application keys with the same prefixes. The leading `=` distinguishes the marker from a literal name: `laravel:queue-restart` becomes `pizza.=laravel.queue-restart`, `laravel.queue-restart` stays `pizza.laravel.queue-restart`, and `=laravel.queue-restart` becomes `pizza.=3Dlaravel.queue-restart`. Colons separate fields and dots inside fields are escaped. The `flexible:created:` and `flexible:lock:` suffixes are application keys, so they keep their dotted hierarchy.

## How the store updates keys

- Each message has a `Laravel-Expires` header in Unix milliseconds, and each read compares it with the clock. The server also removes the message with a `Nats-TTL`, rounded up to whole seconds, so expired keys don't pile up and no pruning is needed.
- `Add`, `CompareAndSwap`, `Increment`, and `AcquireLock` read the key, then write with `Nats-Expected-Last-Subject-Sequence` set to the sequence they read. If another process wrote the key in between, the server refuses the write, and the store reads again and retries.
- `Increment` writes the new total with the key's old expiry.
- A lock's value is its owner's token. `AcquireLock` writes it when the lock is free, expired, or already the owner's, which also extends the lock. `ReleaseLock` removes it only when the owner matches, or always for `ForceReleaseLock`.
- If `AcquireLock` fails after it sent the write, it tries to release the lock, because the server can store a lock whose reply is lost. `ReleaseLock` tries up to three times when requests fail. `ForceReleaseLock` returns an error if its first read fails. Once it reads a lock, it can only remove that revision.
- `Forget` purges all revisions of one value, even when the bucket is full. A lock with the same name stays in place.
- `ReleaseLock` purges only up to the revision it read, so it works even when the bucket is full. If JetStream removed nothing, the store checks ownership again. Only the caller that removed the lock reports success. If the reply to a purge is lost and the lock is gone on the next try, that caller reports success too.
- `Flush` and `cache:clear` purge only the value bucket.
- Reads go to each stream's leader by default. Each bucket keeps its existing replica count unless `cfg.Replicas` or its own configuration sets one.
- Both buckets keep one revision per key. This prevents expired values from exposing older revisions and stops a stale release from counting an older lock revision as a success. Do not recreate the lock bucket while clients use it. A new stream can reuse old sequence numbers.
- Both buckets refuse new keys at capacity by default. Only `CacheStream` can opt into `DiscardOld`. The lock bucket needs `DiscardNew`.
- **A full replicated lock bucket can refuse renewals.** It can also reject a new owner after a lock expires until JetStream removes the expired message. Leave room in `MaxMsgs` and `MaxBytes` above peak concurrent lock usage for renewals and expired keys awaiting removal. Releasing a lock still works at capacity.
- **Each waiting or running unique job holds a lock.** Count them in peak lock usage. A job with `Unique` and no `UniqueFor` holds its lock until it finishes, so a job that `queue:clear` deletes keeps its lock. Laravel then ignores dispatches with the same unique ID for 100 years, unless you release the lock. Prefer `UniqueFor`. When the lock bucket is full, `Dispatch` of a unique job returns the server's error and does not queue the job.

## Limits of the cache

- **A crash or a long outage can leave a lock behind until it expires.** Laravel's `WithoutOverlapping()` holds its lock for up to 24 hours. For a task that runs often, use `WithoutOverlappingFor` with a duration just longer than the task can take.
- **Expiry depends on each host's clock.** A host whose clock is 5 seconds ahead sees values and locks expire 5 seconds early, as with the `database` store. Keep your servers' clocks in sync.
- **`client.Travel` doesn't move NATS expiry.** The store reads the real clock, as the `redis` store does. Laravel's tests use the `memory` store, so this affects only a test that selects `nats`.
- **Writes to one key queue up.** Processes that increment the same counter or race for the same lock retry each time another write comes first, with a read and a write each time. Rate limits and debouncing are well within this, but a counter that hundreds of processes update every second would be slow.
- **Each key is one request.** The store doesn't implement `cache.ManyStore`, so `cache.Many` and `cache.PutMany` make one request for each key.
- **Long keys are hashed.** A subject must fit the server's 4 KB control line, so a key longer than 512 bytes once escaped is stored under `=H` and its SHA-256. `nats kv ls` shows the hash rather than the key.
- **A value holds at most the server's `max_payload`**, 1 MB by default.
- **Other KV clients ignore `Laravel-Expires`.** `nats kv get` can show a value for up to a second after it expired, until the server removes it.
- **Purging or deleting `KV_LARAVEL_LOCKS` releases every lock.** `OnOneRunner` can run a task twice and `WithoutOverlapping` can let runs overlap.
- **Leave `MaxAge` unset on locks.** A shorter limit removes a lock before its owner expects it to expire. A `MaxAge` set on cache values has no effect on locks.
- **One replica can lose recent writes**, as the queue can. Set `cfg.Replicas = 3` in production.

[Back to laravel-nats](../README.md)
