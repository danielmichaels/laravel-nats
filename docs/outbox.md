# Transactional outbox

By default, a publish inside a database transaction runs after commit. If the app crashes between the two, the message is lost. The outbox saves the message alongside your database changes so another process can publish it later.

## Enable the outbox

Set `NATS_OUTBOX=true` in your application's `.env` or set `cfg.Outbox = true` in `Install`. Then create the table on the default database connection.

```sh
go run . migrate
```

If you already use the outbox, run the migration with the new package before starting updated publishers or relays. It adds a nullable `headers` column. Existing rows still work. Upgrade all relay processes before sending headers because older relays ignore them.

Try the [SQLite example](../examples/outbox) to place an order while NATS is down and watch the message arrive when NATS comes back.

## What happens on commit

1. Inside a transaction, a publishing event, `Publish` or `PublishDurable` writes a row to `nats_outbox`. A rollback discards it. Invalid subjects, such as those containing spaces, fail immediately.
2. After commit, the app publishes the message and deletes the row on success. A publish failure leaves the row for the relay. The transaction still succeeds.
3. Every 10 seconds, processes running `serve`, `queue:work` or `nats:listen` look for rows older than 10 seconds. Keep at least one running to recover missed publishes.

Outside a transaction, publishes bypass the outbox.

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

The relay and the publisher that runs after commit lock the same rows so they can't publish a row concurrently, even after a long transaction.

- PostgreSQL 9.5+, MySQL 8.0+ and MariaDB 10.6+ support the required `SKIP LOCKED` clause.
- SQLite holds the database write lock during publication, so other writes may have to wait.

[Back to laravel-nats](../README.md)
