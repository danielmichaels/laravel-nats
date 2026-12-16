# Share a cache and locks

![Two web servers, two schedulers, and a shell. The servers share cached stats, a report lock, and a rate limit, and one scheduler sends the digest while the other skips it.](demo/demo.gif)

[This example](main.go) keeps its cache, locks, and rate limits in NATS with `CACHE_STORE=nats`, and has no NATS queue. From this directory, run two web servers, as two servers behind a load balancer would:

```shell
go run . serve
SERVER_PORT=8001 go run . serve
```

The first request for the stats takes 2 seconds, and the other server reads them from the cache. Of two reports at once, one runs and the other server says it is already running. The two servers share one limit of 5 pings a minute:

```shell
curl localhost:8000/stats
curl localhost:8001/stats
curl localhost:8000/report & curl localhost:8001/report
for i in 1 2 3 4 5 6; do curl localhost:800$((i % 2))/ping; done
```

Run `go run . schedule:work` in two more terminals. Each minute, one of them logs `digest sent` and the other logs `digest skipped`, because the task uses `OnOneRunner`.
