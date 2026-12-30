# Transactional outbox

The outbox saves outgoing messages in the same transaction as your database changes. Laravel publishes them in the background after commit. If the app crashes, it can resume delivery on restart. You don't need a separate worker or scheduler.

## Enable the outbox

Set `NATS_OUTBOX=true` in your application's `.env` or set `cfg.Outbox = true` in `Install`. Then create the table on the default database connection.

```sh
go run . migrate
```

If you already use the outbox, run the migration with the new package before starting updated publishers or relays. It adds a nullable `headers` column. Existing rows still work. Upgrade all relay processes before sending headers because older relays ignore them.

v0.10.0 and later also need a `base64` column, for [`Raw`](messaging.md#send-and-receive-messages-that-arent-json) bodies that a text column can't hold. Run the migration before starting updated processes, and upgrade all relay processes before publishing such bodies in a transaction. An older relay sends their base64 text.

**Before you roll back to a version that doesn't know the `base64` column, drain those rows.** An older relay publishes their base64 text and deletes them. Stop publishing binary bodies in transactions, keep the updated relays running, and wait until no such row is left. A row that failed to publish can wait up to an hour for its next try:

```sql
SELECT COUNT(*) FROM nats_outbox WHERE base64 = TRUE;
```

Try the [SQLite example](../examples/outbox) to place an order while NATS is down and watch the message arrive when NATS comes back.

## What happens on commit

1. Inside a transaction, a publishing event, `Publish` or `PublishDurable` writes a row to `nats_outbox`. A rollback discards it. Invalid subjects, such as those containing spaces, fail immediately.
2. After commit, Laravel starts background delivery. The request can return before NATS receives the message. A successful commit means the database saved the message. It does not confirm delivery.
3. The built-in relay reserves one row at a time and deletes it after a successful publish. Concurrent commits share one relay per connection. A stream rejection delays that message without blocking later messages.
4. `serve`, `queue:work` and `nats:listen` also check for pending messages on startup and about every 10 seconds. Any one of these processes with the outbox enabled can recover messages from the same database.

Laravel waits for background work during graceful shutdown, up to `SERVER_SHUTDOWN_TIMEOUT`. A one-off command also waits on exit, but it does not run periodic retries. If no process is running, pending messages stay in the database until the next delivery pass. Custom hosts should call `app.WaitBackground(ctx)` before closing the app.

Outside a transaction, publishes bypass the outbox. `Request` and `RequestMany` always send immediately.

## Delivery and retries

The relay preserves the delivery choice you made in a [direct publish](messaging.md#publish-a-message) or a [Laravel event](events.md#send-the-event-to-another-app). A durable row waits for a stream acknowledgement before the relay considers it sent. A Core publish can still miss disconnected subscribers.

The outbox stores headers in plain text and sends them on every retry. Keep secrets out of headers. Each row keeps the event's `MessageID` or the `Nats-Msg-Id` you set with `WithMessageID`. If you supply neither, the outbox generates an ID.

Handlers should tolerate duplicates and out-of-order delivery. A crash after publishing but before deletion can cause a repeat. A stream drops duplicates within its duplicate window. Core subscribers can receive both copies.

| Failure | Relay behaviour |
| --- | --- |
| NATS unreachable | Stops the current run without counting an attempt. |
| Invalid subject, payload larger than `max_payload`, headers that don't decode, or an `ErrConflict`, such as a `Nats-Expected-Stream` mismatch | Reports and deletes the row immediately. |
| Other publish failure, such as a stream rejecting a message | Continues with later rows. Retries start after 20 seconds and double up to an hour. After 20 attempts (about 12 hours), the relay reports and deletes the row. |

## When the commit reply is lost

The connection can drop after the database commits but before your app hears back. `db.Transaction` then returns an error, although the order and its outbox row are saved. The relay can still pick up that row.

The outbox saves the order and its message together. Monitor [relay failures](#delivery-and-retries): the relay can discard a row without delivering it. Retrying the transaction can also save the same order twice:

| After the error, your app | Orders | Outbox rows created |
| --- | --- | --- |
| Does not retry | 1 | 1 |
| Retries without a unique reference | **2** | **2** |
| Retries with the same unique reference, also used as the message ID | 1 | 1 |

**Only retries need a unique reference.** Without a retry, the outbox does not save a second order. But retries are easy to miss: a user can click again, and a queued job or an HTTP client can try again on its own.

To make a retry safe:

1. Give each order a reference before the first attempt, such as an ID from the client. Reuse it on every attempt.
2. Put a unique index on the reference, and write the order in the same transaction as the message.
3. Build the `MessageID` from the reference. A database-generated ID changes on each attempt.
4. If the retry returns a unique violation, treat the order as already placed. Check that the saved order matches the request.

```go
err := db.Transaction(ctx, func(ctx context.Context) error {
	if err := db.Table("orders").Insert(ctx, db.Values{"ref": ref, "sku": sku}); err != nil {
		return err
	}
	return event.Dispatch(ctx, OrderPlaced{Ref: ref, SKU: sku})
})
if db.IsUniqueViolation(err) {
	// An earlier attempt saved this order and its message.
}
```

The [example](../examples/outbox) does this. Listeners can still receive a message twice, so use the reference to skip work that is already done.

Don't rely on `db.LostConnection` to detect a lost commit reply. PostgreSQL can return another error. To tell an unknown commit from a rollback, call `db.ObserveTransaction` inside the transaction and check for `db.TransactionUnknown` after it ends.

Outside a transaction, Laravel runs a write again if the connection drops, and can save it twice without an error. A unique index prevents the second row, but the retry then returns a unique violation even though the first write succeeded.

### Limit the wait on MySQL and MariaDB

A context deadline does not stop a `COMMIT` that is waiting for a reply on MySQL or MariaDB. Set `readTimeout` in the database URL to limit the wait:

```ini
DATABASE_URL=mysql://app:secret@db.internal/app?readTimeout=30s
```

The limit applies to every query on the connection, so set it longer than your slowest query. A query that reaches the limit counts as a lost connection. Outside a transaction, Laravel then runs it again, including writes.

## Database requirements

Use the **default database connection**. On another connection, writes fail if the table is missing. Even if you create the table there, the relay won't recover its rows.

The relay releases the database lock before it waits for NATS, including on SQLite. It uses `available_at` to reserve a message for one minute. If the process stops during delivery, another process can retry after that minute. Keep host clocks in sync. A late acknowledgement cannot delete a newer reservation.

PostgreSQL 9.5+, MySQL 8.0+ and MariaDB 10.6+ support the required `SKIP LOCKED` clause. SQLite serializes writes while the relay reserves a row.

[Back to laravel-nats](../README.md)
