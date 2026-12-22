# Transactional outbox

The outbox saves outgoing messages in the same transaction as your database changes. Laravel publishes them in the background after commit. If the app crashes, it can resume delivery on restart. You don't need a separate worker or scheduler.

## Enable the outbox

Set `NATS_OUTBOX=true` in your application's `.env` or set `cfg.Outbox = true` in `Install`. Then create the table on the default database connection.

```sh
go run . migrate
```

If you already use the outbox, run the migration with the new package before starting updated publishers or relays. It adds a nullable `headers` column. Existing rows still work. Upgrade all relay processes before sending headers because older relays ignore them.

Try the [SQLite example](../examples/outbox) to place an order while NATS is down and watch the message arrive when NATS comes back.

## What happens on commit

1. Inside a transaction, a publishing event, `Publish` or `PublishDurable` writes a row to `nats_outbox`. A rollback discards it. Invalid subjects, such as those containing spaces, fail immediately.
2. After commit, Laravel starts background delivery. The request can return before NATS receives the message. A successful commit means the database saved the message. It does not confirm delivery.
3. The built-in relay reserves one row at a time and deletes it after a successful publish. Concurrent commits share one relay per connection. A stream rejection delays that message without blocking later messages.
4. `serve`, `queue:work` and `nats:listen` also check for pending messages on startup and about every 10 seconds. Any one of these processes with the outbox enabled can recover messages from the same database.

Laravel waits for background work during graceful shutdown, up to `SERVER_SHUTDOWN_TIMEOUT`. A one-off command also waits on exit, but it does not run periodic retries. If no process is running, pending messages stay in the database until the next delivery pass. Custom hosts should call `app.WaitBackground(ctx)` before closing the app.

Outside a transaction, publishes bypass the outbox. `Request` and `RequestMany` always send immediately.

## Delivery and retries

The relay preserves the [publish method](messaging.md#publish-events). A durable row waits for a stream acknowledgement before the relay considers it sent. A Core publish can still miss disconnected subscribers.

The outbox stores headers in plain text and sends them on every retry. Keep secrets out of headers. Each row keeps the event's `MessageID` or the `Nats-Msg-Id` you set with `WithMessageID`. If you supply neither, the outbox generates an ID.

Handlers should tolerate duplicates and out-of-order delivery. A crash after publishing but before deletion can cause a repeat. A stream drops duplicates within its duplicate window. Core subscribers can receive both copies.

| Failure | Relay behaviour |
| --- | --- |
| NATS unreachable | Stops the current run without counting an attempt. |
| Invalid subject, payload larger than `max_payload`, headers that don't decode, or an `ErrConflict`, such as a `WithExpectStream` mismatch | Reports and deletes the row immediately. |
| Other publish failure, such as a stream rejecting a message | Continues with later rows. Retries start after 20 seconds and double up to an hour. After 20 attempts (about 12 hours), the relay reports and deletes the row. |

## Database requirements

Use the **default database connection**. On another connection, writes fail if the table is missing. Even if you create the table there, the relay won't recover its rows.

The relay releases the database lock before it waits for NATS, including on SQLite. It uses `available_at` to reserve a message for one minute. If the process stops during delivery, another process can retry after that minute. Keep host clocks in sync. A late acknowledgement cannot delete a newer reservation.

PostgreSQL 9.5+, MySQL 8.0+ and MariaDB 10.6+ support the required `SKIP LOCKED` clause. SQLite serializes writes while the relay reserves a row.

[Back to laravel-nats](../README.md)
