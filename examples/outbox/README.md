# Publish through the outbox

![NATS, the web server, nats:listen, and a shell. An order is shipped, NATS stops, another order waits in the outbox, and the relay publishes it when NATS is back.](demo/demo.gif)

[This example](main.go) places orders in SQLite and publishes each one through the transactional outbox, so an order placed while NATS is down still reaches NATS. Its [.env](.env) sets `NATS_OUTBOX=true`, the database, and `NATS_URL`, because the example runs its own NATS server, which you can stop while the app runs. From this directory, run NATS, the migrations, the web server, and the listener, each in its own terminal. If you ran an older version of this example, delete `database.sqlite` first:

```shell
go run github.com/nats-io/nats-server/v2 -a 127.0.0.1 -js -sd storage/nats
go run . migrate
go run . serve
go run . nats:listen
```

Place an order:

```shell
curl 'localhost:8000/order?ref=A1&sku=mug'
curl 'localhost:8000/outbox'
```

The app saves the order and its `OrderPlaced` message in one transaction. After commit, the web server publishes to `orders.placed` in the background. The row can still appear in `/outbox` until `LARAVEL_EVENTS` acknowledges it. The listener logs `shipping the order`. You only need the listener to see the consumer in action. The web server can deliver messages on its own.

Send the same request again, as a client does when it gets an error or no reply:

```shell
curl 'localhost:8000/order?ref=A1&sku=mug'
```

The app replies `already placed order 1`. It saves no second order and sends no second message, because `ref` is unique. [When the commit reply is lost](../../docs/outbox.md#when-the-commit-reply-is-lost) explains why this matters.

Now stop NATS and place another order:

```shell
curl 'localhost:8000/order?ref=A2&sku=pen'
curl 'localhost:8000/outbox'
```

The order succeeds without waiting for NATS. The web server reports the delivery error, and `/outbox` shows the pending message:

```text
messages in the outbox: 1
message 2 to orders.placed: durable publish, 0 failed attempts, next try at 12:36:13 UTC
```

Stop the web server, as if it crashed. The built-in relay in `nats:listen` checks for work about every 10 seconds. A disconnected server does not count as a failed attempt. Start NATS again. The listener publishes the pending message when it is due and logs `shipping the order` for the second order. If the web server stopped mid-publish, its reservation expires after one minute. The example keeps its database in `database.sqlite` and NATS in `storage/nats`.
