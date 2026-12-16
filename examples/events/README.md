# Send and receive messages

![The web server, nats:listen, service.py, and a shell. An order, a price change, and a quote go between the app and the service. Then nats:listen stops, misses the reply to another order, and gets its stored payment when it starts again.](demo/demo.gif)

[This example](main.go) is a shop that talks to a fulfilment service in Python, [service.py](service.py), over plain NATS. It uses a core publish, a durable publish from the service, `Event[T]`, a durable subscription, a fanout subscription, `Request`, and `Reply`. The app itself publishes only core messages. [stream](../stream) and [outbox](../outbox) show durable publishes from the app. From this directory, start the web server and change a price, so the web server connects first and runs the embedded server:

```shell
go run . serve
curl 'localhost:8000/price?sku=mug&cents=1200'
```

Run the listener and the service in two more terminals:

```shell
go run . nats:listen
uv run service.py
```

Then place an order, change the price again, and ask for a shipping quote:

```shell
curl 'localhost:8000/order?id=42'
curl 'localhost:8000/price?sku=mug&cents=1200'
curl 'localhost:8000/quote?items=3'
```

The order goes to `orders.created`. The service answers with `orders.processed`, which `nats:listen` dispatches as a Laravel event, and with `payments.received`, which the `LARAVEL_EVENTS` stream stores. The service then asks the app for a price, and the app's `Reply` answers. The price change clears the cache in every `nats:listen` process, and the quote is a `Request` that the service answers.

Stop `nats:listen` and place another order to see the difference between core and stored messages. The service still processes the order, but the app loses `orders.processed` and the service's price request gets no responders. When `nats:listen` starts again, it handles the stored payment. This works because `serve` runs the embedded server. If `nats:listen` ran it, stopping `nats:listen` would move the server to another process, and the service would also miss core messages while it reconnected.
