# Deduplicate jobs

![The web server, a worker, and a shell. Order 42 is shipped three times and order 43 once, and the worker logs order shipped once for each.](demo/demo.gif)

[This example](main.go) ships an order once, however many times it is dispatched. From this directory, run the web server and a worker in two terminals:

```shell
go run . serve
go run . queue:work
```

Then ship order 42 three times and order 43 once:

```shell
curl 'localhost:8000/ship?order=42'
curl 'localhost:8000/ship?order=42'
curl 'localhost:8000/ship?order=42'
curl 'localhost:8000/ship?order=43'
```

Each request dispatches the job with `queue.DeduplicationID("ship-order-<order>")`, and each returns success. The worker logs `order shipped` once for order 42 and once for order 43.
