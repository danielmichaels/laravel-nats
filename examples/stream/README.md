# Keep messages in the events stream

![The web server, two nats:listen processes, and a shell. Each process caches the prices of the last minute, one records all three in the history, and both fall behind on catalog snapshots.](demo/demo.gif)

[This example](main.go) shows what the `LARAVEL_EVENTS` stream adds: a durable fanout subscription, replay, the stream's max age, and the warning a slow subscription logs. `PriceChanged` has `PublishDurableOn`, so each price change waits until the stream stores it. From this directory, start the web server and change a price:

```shell
go run . serve
curl 'localhost:8000/price?sku=mug&cents=1200'
```

Wait a minute, change two more prices, and then start `nats:listen` in two more terminals, one after the other:

```shell
curl 'localhost:8000/price?sku=mug&cents=1300'
curl 'localhost:8000/price?sku=pen&cents=250'
go run . nats:listen
```

The cache subscription is `Durable("prices").Fanout()`, and `Configure` starts its consumer a minute before the process started. So each process logs `cached the price` for the two newer prices, but not for the first one. The history subscription is `Durable("price-history")`, which starts with the first stored price, and one consumer serves both processes, so only the first process logs `recorded the price in the history`, for all three prices. Then change a price:

```shell
curl 'localhost:8000/price?sku=mug&cents=1400'
```

Both processes log `cached the price`, because each has its own consumer, and one of them logs `recorded the price in the history`. Stop one `nats:listen` and start it again. It warms its cache again with the prices of the last minute, but the history doesn't replay, because its consumer already exists.

Now send 100 catalog snapshots of about 1 MB each with a core `Publish`, which no stream stores, to a `Fanout` subscription that takes 100 ms for each:

```shell
curl 'localhost:8000/catalog?count=100'
```

Each `nats:listen` process falls behind, and the client drops the snapshots past its limit of 64 MB. Each process logs a warning with the number of snapshots it had dropped when it warned. The first warning comes as soon as dropping begins, so its count can be well below the final total, and later warnings may follow:

```text
WARN a NATS subscription fell behind and dropped messages: raise its Concurrency, run more nats:listen processes, or make it Durable subject=catalog.snapshot dropped=18
```

Last, see how long the stream keeps messages:

```shell
curl 'localhost:8000/stream'
```

It keeps them for `168h0m0s`, the 7 days that `cfg.EventsStream.MaxAge` sets in `main.go`. Without it, the stream has no age limit. Stop everything and change it to `time.Minute`. Restart the web server and change a price:

```shell
go run . serve
curl 'localhost:8000/price?sku=cup&cents=900'
curl 'localhost:8000/stream'
```

The web server applies the new max age the first time it publishes to the stream, which is the price change, and the stream deletes every price older than a minute at once. So `/stream` reports a max age of `1m0s`, and only the prices of the last minute and the new one. A minute later, it reports 0 messages. The app keeps the stream in `storage/nats`, so delete that directory to start again.
