# Publish through the outbox

![NATS, the web server, nats:listen, and a shell. An order is shipped, NATS stops, another order waits in the outbox, and the relay publishes it when NATS is back.](demo/demo.gif)

[This example](main.go) places orders in SQLite and publishes each one through the transactional outbox, so an order placed while NATS is down still reaches NATS. Its [.env](.env) sets `NATS_OUTBOX=true`, the database, and `NATS_URL`, because the example runs its own NATS server, which you can stop while the app runs. From this directory, run NATS, the migrations, the web server, and the listener, each in its own terminal:

```shell
go run github.com/nats-io/nats-server/v2 -a 127.0.0.1 -js -sd storage/nats
go run . migrate
go run . serve
go run . nats:listen
```

Place an order:

```shell
curl 'localhost:8000/order?sku=mug'
curl 'localhost:8000/outbox'
```

The order and its `OrderPlaced` message are written in one transaction. `OrderPlaced` has `PublishDurableOn`, so its row is a durable publish. After the commit, the package publishes the message to `orders.placed`, waits until the `LARAVEL_EVENTS` stream stores it, and then deletes the row. So `nats:listen` logs `shipping the order`, and the outbox is empty. Now stop NATS and place another order:

```shell
curl 'localhost:8000/order?sku=pen'
curl 'localhost:8000/outbox'
```

The order still succeeds, after about 5 seconds, while the publish waits for NATS. The web server logs that the message wasn't published, and `/outbox` shows the row that waits:

```text
messages in the outbox: 1
message 2 to orders.placed: durable publish, 0 failed attempts, next try at 12:36:13 UTC
```

Stop the web server, as if it crashed. The outbox relay in `nats:listen` tries the row every 10 seconds and logs an error each time, but a try while NATS is down doesn't count as a failed attempt. Start NATS again. The relay publishes the row within about 10 seconds, and `nats:listen` logs `shipping the order` for the second order. The example keeps its database in `database.sqlite` and NATS in `storage/nats`.
