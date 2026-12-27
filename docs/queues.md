# Queues

Set `QUEUE_CONNECTION=nats` and run `go run . queue:work`. Your jobs use Laravel’s usual queue API. Try [immediate and delayed jobs](../examples/basic), [deduplication](../examples/dedupe) or [workflows, queued listeners, queued email and scheduled jobs](../examples/workflow).

## What runs on the queue

Use a Laravel job when you want a worker to do something, such as print a receipt. Use a [NATS message](messaging.md) when you want to tell other services what happened, such as `orders.placed`. A service can receive that message and queue the receipt job. Other services don't need to know how Laravel encodes the job.

| In the [workflow example](../examples/workflow/main.go) | What Laravel sends to the NATS queue |
| --- | --- |
| `workflow.OnConnection("nats").Start(...)` | Jobs that advance the workflow, including delayed jobs that wake it after a sleep. SQLite keeps the workflow state. |
| `laravel.ListenQueued(QueueEmailEmployee).Connection("nats")` | The job that `QueueEmailEmployee` builds from a local event. This doesn't publish the event on a NATS subject for other apps. |
| `s.Job(SendDigest{}).OnConnection("nats").EveryThirtySeconds()` | A digest job each time Laravel's scheduler says it's due. Keep `schedule:work` running alongside the worker. |

`queue:work` processes Laravel jobs. `nats:listen` runs [subscriptions and reply handlers](messaging.md#handle-messages). Run both if your app uses both. A NATS queue group such as `.Queue("receipts")` shares incoming messages among subscribers and doesn't need a Laravel queue worker.

## Durability

Jobs are delivered at least once, as with the `database` driver: a job whose worker dies or stops renewing its lease runs again. For production, review the [cluster configuration](production.md#clusters) and these storage settings.

- **Run three replicas in production** with `cfg.Replicas = 3`. By default nats-server writes to disk every 2 minutes, rather than on each write as Postgres does. On a single-replica server, a power cut or kernel crash can lose jobs that `Dispatch` already returned for. With three replicas, a loss needs a majority of the servers to fail at once. The server's `sync_interval` setting trades throughput for durability if you need it on a single node.
- **Leave stream limits off when you can.** Message schedules rule out the discard-new policy, so a `max_msgs`, `max_bytes`, or `max_age` on the stream silently deletes the oldest jobs when the stream is full. By default the driver sets no limits, and each start applies its configuration, so it removes limits that someone added by hand. Bound the account's JetStream storage instead: a full account then refuses new jobs with an error, rather than dropping old ones.
- **An account that requires `max_bytes`**, as some hosted accounts do, refuses a stream without it. Set a limit for the stream and the lease bucket in the [stream settings](configuration.md#configure-the-streams), and size it well above your largest backlog.
- **Keep payloads under the server's `max_payload`**, 1 MB by default. A larger job fails at `Dispatch` with an error.

Zero preserves the replica count of an existing stream or bucket. An explicit `cfg.Replicas = 1` lowers three replicas to one. Set the same value in every process.

**Raising the count on an existing stream takes time.** The configuration shows the new count at once, but the servers still have to copy the data. Until they finish, the stream can have only one live copy, and creating a consumer, such as for a queue that no worker has read yet, can fail with a 503 (error code 10023). Before you rely on the new count, check the live copies of each stream:

```sh
nats stream info LARAVEL_QUEUES
nats stream info KV_LARAVEL_LEASES
```

With three replicas, `Cluster Information` must show a leader and two replicas that are `current`. The `Replicas` line only shows the configured count.

### Failure cases

During an outage, a worker can spend up to 15 seconds claiming a fetched job or up to a minute deleting a finished job. Allow time for these operations when stopping workers.

- If `Push` times out, NATS may still have stored the job. Dispatching it again can queue it twice.
- If a fetch takes more than 5 seconds, `Reserve` returns an error. NATS counts a try when it sends the job, even if the worker misses the reply or can't record the lease. A full lease bucket costs each fetched job a try. With the default of one try, the job can reach `failed_jobs` without running.
- If `Release` fails, the job can return when its lease ends instead of after the requested delay. A 90-second retry can run after about a minute.
- If the stream drops a [unique job](cache.md#how-the-store-updates-keys) for its repeated `DeduplicationID`, the driver releases the job's lock. If that fails, such as when the lock store is down or the dispatch context doesn't carry the application, the driver logs `couldn't release the unique lock of a job that the stream dropped`. Laravel then ignores dispatches with the same unique ID until the lock expires: after `UniqueFor`, or 100 years with only `Unique`. Prefer `UniqueFor`, or release the lock yourself with `cache.ForceReleaseLock(ctx, "laravel:unique:<length>:<job>:<id>")`, where `<length>` is the length of the job name in bytes.
- If `Delete` fails, a finished job can run again or go to `failed_jobs` if it has no tries left. Make handlers safe to repeat.
- If someone deletes the queue stream or lease bucket, the driver can recreate it but can't recover the jobs or reservations it contained.
- If storage fills when a delayed job comes due, the server keeps the job but doesn't try to queue it again until its stream changes leader or the server restarts.

## Limits

- Delays use the NATS server's clock, so `client.Travel` in tests doesn't bring a delayed job forward.
- `Sizes` reports approximate counts. JetStream keeps released jobs and jobs with expired leases in `Reserved` while they await redelivery, even after an immediate release or once a retry delay ends. `OldestPending` excludes these jobs. If you autoscale workers, don't rely on `Pending` alone to scale to zero. A worker may still be able to take a job.
- A schedule fires at the earliest 250 ms after it comes due.
- Release and retry delays are minimum waits when `Release` succeeds. A cluster restart can add election and redelivery time, including a lease interval.

## How it maps to JetStream

One work-queue stream holds every queue. With the default prefix, the queue `pizza.orders` uses these subjects:

| Subject | Purpose |
|---|---|
| `laravel.queues.jobs.pizza.orders` | Jobs ready for a worker |
| `laravel.queues.delayed.pizza.orders.<id>` | One schedule per delayed job |
| `$KV.LARAVEL_LEASES.pizza.orders.<sequence>-<time>` | The reservation for one job |

Queue names keep their dots, as [cache keys](cache.md#how-it-maps-to-kv) do. The durable pull consumer name must be a single token without slashes, so `pizza.orders` becomes `pizza=2Eorders`. The driver hashes long names to fit the server's name limit.

- The consumer reads only that queue's jobs, with `AckWait` set to `queue.Lease`.
- `Reserve` fetches from each queue in the order given, so the first queue with a job wins.
- `Delete` sends `+ACK` and `Release` sends `-NAK` with a delay. `Renew` sends `+WPI`. `Attempts` is the server's delivery count.
- A delayed `Push` publishes a message schedule (`Nats-Schedule: @at …`). The server publishes it to the queue when it comes due. The job is never delivered early, and its first run is attempt 1.
- A job dispatched with `queue.DeduplicationID(id)` is published with `Nats-Msg-Id: <prefix>.jobs.<queue> id`, so each queue has its own IDs. The stream drops a job whose ID it stored in the last 5 minutes, the same window as SQS. This holds for delayed jobs too, and the server removes the ID when a delayed job comes due, so the due job isn't dropped. When the stream drops a job, `Dispatch` still returns a job ID, and the driver releases the lock of a [unique job](cache.md#how-the-store-updates-keys) so that later dispatches work.
- A key-value bucket records which delivery holds each job. The server accepts an ack from any delivery of a message, including a stale one. The bucket lets a lapsed worker's `Renew`, `Delete`, and `Release` return false.
- `Clear` purges the queue's job and schedule subjects and returns the purged count.

[Back to laravel-nats](../README.md)
