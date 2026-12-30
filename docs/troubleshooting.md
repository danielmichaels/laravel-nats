# Troubleshooting

Check the first error in the process doing the work. An HTTP response from `/up` tells you nothing about the queue worker or listener. After changing configuration, restart the affected processes.

| Symptom | What to check |
| --- | --- |
| A job never runs | Set `QUEUE_CONNECTION=nats` in both processes. Run `go run . queue:work` on the job's queue. Check `failed_jobs` and the [queue failure cases](queues.md#failure-cases). |
| A live message never arrives | Start `go run . nats:listen` in the receiver **before** publishing again. Check the subject, selected service and [subscription permissions](production.md#deploy-the-listener). For separate apps, set the same [NATS_URL](../README.md#installation). |
| Every replica handles the same message | Plain subscriptions each get a copy. Share a [queue group](messaging.md#handle-messages) for live work or a [durable consumer](messaging.md#durable-subscriptions) for stored work. |
| A handler receives a zero ID | Compare the JSON field names on both sides. [Strict decoding](messaging.md#strict-decoding) rejects unknown fields. Validate required fields in the handler too. |
| A durable publish fails | Enable JetStream for the account. Check that a [stream covers the subject](messaging.md#streams-and-retention), has space and accepts the publisher's credentials. |
| A test passes but nothing arrives | `APP_ENV=testing` suppresses publishes. Start [natstest](testing.md) before the app uses NATS. Call `Listen()` and wait for `AssertHandled` before checking side effects. |
| The embedded server cannot use port 4222 | Check which app owns the port. Processes sharing an [embedded server](configuration.md#embedded-server) must use the same storage directory. Use another port for an unrelated app. |
| A lock remains after a crash | Check the [lock lifetime](cache.md#limits-of-the-cache) and host clocks. A cache clear leaves locks intact. Purging the lock bucket would release every owner's lock. |
| Outbox rows accumulate | Check that `serve`, `queue:work` or `nats:listen` runs with `NATS_OUTBOX=true` on the same default database. Check migrations, publish permissions and [relay errors](outbox.md#delivery-and-retries). A retry can wait up to an hour. |

[Back to laravel-nats](../README.md)
