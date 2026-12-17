# Feature flags

`FEATURE_STORE=nats` keeps the stored values of [feature flags](https://go.laravel.com/docs/feature-flags) in the bucket `LARAVEL_FEATURES`. Every server then agrees on each user's value without a `features` table, and stored values survive deploys.

## How feature flags map to KV

The stream `KV_LARAVEL_FEATURES` stores one key per feature and scope. The store splits a scope at the first `|`, so `feature.KeyOf("User", 42)` gives the key `new_api.User.42` for `new_api`. Subscribe to `$KV.LARAVEL_FEATURES.*.User.42` for that user's flags, or `$KV.LARAVEL_FEATURES.new_api.>` for every scope of `new_api`.

Scopes without a `|`, including `__laravel_global` and `__laravel_null`, use one token. Within each token the store escapes every byte except letters, digits, `-`, `_`, and `/` as `=XX`. A literal scope `User.42` therefore becomes `User=2E42` and stays distinct from `User|42`.

```shell
nats kv get LARAVEL_FEATURES new_api.User.42
```

- Values never expire.
- The first check of a feature for a scope stores its value only if no other check stored one first, as KV `Create` does. When first checks race, one value wins, and every check returns it.
- `ForEveryone().Activate` and `Deactivate` list the feature's keys, then update each key that still has a value.
- `Forget`, `ForEveryone().Forget`, and `feature:purge` purge the keys from the stream, and leave no purge marker. `feature:purge` with no names lists every key in the bucket to find the features.
- The store sets up the bucket as the cache does.

## Limits of feature flags

- **Bulk reads have no shared snapshot.** `feature.Load` and `All` send one request per feature and scope pair to the stream leader, with up to 16 requests in flight per call. Large batches still take several round trips. If another process changes values during the read, the result can contain both old and new values.
- **Large key lists need a stable bucket.** At 100,000 matching keys or more, a write or deletion anywhere in the bucket can shift keys between pages. The store tries up to three times, then returns an error. Retry when the bucket is less busy.
- **Bulk writes can partly succeed.** `ForEveryone().Activate` and `Deactivate` read and write one scope at a time. For 100,000 users, that takes at least 200,000 requests. If an update or a multi-feature purge fails, earlier changes remain. Retry the same operation to finish it. For an immediate override, use a `Before` hook that checks a shared setting on every request.
- **Writes don't join database transactions.** The `database` store's writes roll back with the transaction, and this store's don't.
- **Feature names must fit in 512 bytes after escaping.** The store rejects longer names because `feature:purge` needs the original names. The store still hashes long scope keys.
- **A max age on the bucket removes stored values**, so the feature's function runs again, and a lottery draws again. Each start replaces one set by hand, and the store logs a warning about one set by `ConfigureFeatures`. Leave it unset.
- **A full bucket refuses new values** rather than delete the oldest ones. The store sets up the bucket as the [cache](cache.md#how-it-maps-to-kv) does, and `ConfigureFeatures` changes its configuration, such as to set a size limit.
- **Purging or deleting the bucket forgets every stored value**, as `feature:purge` does.
- **One replica can lose recent writes**, as the queue can. Set `cfg.Driver.Replicas = 3` in production.

[Back to laravel-nats](../README.md)
