# Cache and locks

`CACHE_STORE=nats` keeps cached values and [atomic locks](https://go.laravel.com/docs/cache#atomic-locks) in a JetStream key-value bucket. Every process and server that reaches the same NATS servers shares them, so these work without a database or Redis:

- `cache.Remember`, `cache.Add`, `cache.IncrementOrAdd`, and the rest of the `cache` package
- `cache.Lock`, including a lock taken in one process and released in another
- the scheduler's `OnOneRunner`, `WithoutOverlapping`, and `schedule:interrupt`
- debounced jobs (`DebounceFor`) and rate limits

```go
s.Command("reports:generate").Fridays().At("17:00").OnOneRunner().WithoutOverlapping()
```

The store uses the same connection as the queue and the events, and connects the first time the app uses the cache. With no `NATS_URL`, it uses the shared embedded server, so the processes that `laravel dev` starts share one cache. The name works anywhere a store's name does, such as `cache.Use("nats")` and `CACHE_FAILOVER_STORES=nats,memory`.

[examples/cache](../examples/cache) runs the cache, a lock, a rate limit, and `OnOneRunner` across two servers.

## How it maps to KV

The bucket `LARAVEL_CACHE` is the stream `KV_LARAVEL_CACHE`, which keeps one message for each key. Values are under `v.<key>` and locks under `l.<name>`. KV keys allow only letters, digits, and `-_/=.`, so the store writes each other byte, and `=` and `.`, as `=XX`. The cache key `users:count` with the default prefix is `v.laravel_cache_users=3Acount`, so you can read it with the `nats` CLI:

```shell
nats kv ls LARAVEL_CACHE
nats kv get LARAVEL_CACHE 'v.laravel_cache_users=3Acount'
```

- Each message has a `Laravel-Expires` header in Unix milliseconds, and each read compares it with the clock. The server also removes the message with a `Nats-TTL`, rounded up to whole seconds, so expired keys don't pile up and no pruning is needed.
- `Add`, `CompareAndSwap`, `Increment`, and `AcquireLock` read the key, then write with `Nats-Expected-Last-Subject-Sequence` set to the sequence they read. If another process wrote the key in between, the server refuses the write, and the store reads again and retries.
- `Increment` writes the new total with the key's old expiry.
- A lock's value is its owner's token. `AcquireLock` writes it when the lock is free, expired, or already the owner's, which also extends the lock. `ReleaseLock` removes it only when the owner matches, or always for `ForceReleaseLock`.
- `Forget` purges all revisions of one value, even when the bucket is full. A lock with the same name stays in place.
- `ReleaseLock` purges only up to the revision it read, so it works even when the bucket is full. If JetStream removed nothing, the store checks ownership again. Only the caller that removed the lock reports success.
- `Flush`, and so `cache:clear`, purges the `v.>` keys and keeps the locks, so it doesn't release the scheduler's locks.
- Reads go to the stream's leader, so a process sees a lock or value that another process just wrote.
- Each start applies the store's configuration: by default, limits retention, no subject transform, rollups and per-message TTLs on, direct reads off and the discard-new policy. Without `cfg.Driver.Replicas` or a replica count from `ConfigureCache`, the bucket keeps its replicas.
- **The cache requires one revision per key.** If `ConfigureCache` sets `MaxMsgsPerSubject` to another value, the store logs a warning and uses 1. With more history, deleting an old revision could count as releasing a live lock. Do not change history or recreate the bucket while clients are using it. A new stream can reuse old sequence numbers.
- **A full bucket refuses new keys** rather than delete the oldest ones, which can be live locks. On a single server a key can still take a value of the same size, but a replicated bucket refuses every write once it is full. The store warns and ignores changes to `Discard` to protect live locks.

## Limits of the cache

- **Expiry depends on each host's clock.** A host whose clock is 5 seconds ahead sees values and locks expire 5 seconds early, as with the `database` store. Keep your servers' clocks in sync.
- **`client.Travel` doesn't move NATS expiry.** The store reads the real clock, as the `redis` store does. Laravel's tests use the `memory` store, so this affects only a test that selects `nats`.
- **Writes to one key queue up.** Processes that increment the same counter or race for the same lock retry each time another write comes first, with a read and a write each time. Rate limits and debouncing are well within this, but a counter that hundreds of processes update every second would be slow.
- **Each key is one request.** The store doesn't implement `cache.ManyStore`, so `cache.Many` and `cache.PutMany` make one request for each key.
- **Long keys are hashed.** A subject must fit the server's 4 KB control line, so a key longer than 512 bytes once escaped is stored under `=H` and its SHA-256. `nats kv ls` shows the hash rather than the key.
- **A value holds at most the server's `max_payload`**, 1 MB by default.
- **Other KV clients ignore `Laravel-Expires`.** `nats kv get` can show a value for up to a second after it expired, until the server removes it.
- **Purging the bucket releases every lock.** If you purge or delete `KV_LARAVEL_CACHE` by hand, `OnOneRunner` can run a task twice in that minute, and `WithoutOverlapping` can let runs overlap. After a delete, the next cache call in each process fails, and the call after it creates the bucket again.
- **A max age on the bucket removes values and locks before they expire.** A lock taken for 24 hours by `WithoutOverlapping` is gone once the bucket's max age passes, so a run can overlap the one before it. Each start replaces a max age that someone set by hand, such as with `nats kv add --ttl`. A max age from `ConfigureCache` stays, and the store logs a warning when it starts. Leave it unset.
- **One replica can lose recent writes**, as the queue can. Set `cfg.Driver.Replicas = 3` in production.

[Back to laravel-nats](../README.md)
