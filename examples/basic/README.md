# Queue jobs

![The web server, a worker, and a shell. Two requests queue a job now and one in 5 seconds, and the worker logs greet ran for each.](demo/demo.gif)

[This example](main.go) is a small app with one job and a route that queues it. It uses the embedded server, so it needs only Go. From this directory, run the web server and a worker in two terminals:

```shell
go run . serve
go run . queue:work
```

Then queue a job now, and one that runs in 5 seconds:

```shell
curl 'localhost:8000/dispatch?message=hello'
curl 'localhost:8000/dispatch?message=later&delay=5s'
```

The worker logs `greet ran` for each job. The app keeps its jobs in `storage/nats`.
