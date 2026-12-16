# Run workflows and scheduled jobs

![The web server, a worker, the scheduler, and a shell. One expense is rejected, and one is approved and paid after a sleep of 15 seconds. The scheduler sends a digest job every 30 seconds.](demo/demo.gif)

[This example](main.go) runs a [workflow](https://go.laravel.com/docs/workflows) and a [scheduled job](https://go.laravel.com/docs/scheduling) on the NATS queue. The workflow keeps its runs in SQLite, which its [.env](.env) sets. Each advance of a run is a job on NATS, and so is each sleep, as a delayed job. It uses the embedded server, so it needs only Go. From this directory, run the migrations, then the web server, a worker, and the scheduler, each in its own terminal:

```shell
go run . migrate
go run . serve
go run . queue:work nats --queue=workflows,default
go run . schedule:work
```

Submit two expenses:

```shell
curl 'localhost:8000/expenses?cents=4200'
curl 'localhost:8000/expenses?cents=900'
```

`workflow.OnConnection("nats")` starts an `ApproveExpense` run for each one. Its `WorkflowOptions` put its jobs on the `workflows` queue. The worker logs `asked the manager`, and the run waits for a decision. Reject one expense and approve the other:

```shell
curl 'localhost:8000/decide?expense=2&decision=rejected'
curl 'localhost:8000/decide?expense=1&decision=approved'
curl 'localhost:8000/expense?id=1'
```

`workflow.Resume` gives the decision to the run, and the worker logs `expense rejected` for the first one. The approved run sleeps for 15 seconds before it pays:

```text
expense 1: 4200 cents, pending
run 01a27cc7-0f1a-7156-9d0d-15717140a090: waiting
  step "ask the manager": completed
  wait "expenses.1.decision": completed
  sleep "cooling-off period": pending
```

The sleep is a delayed job on NATS, so no worker waits for it. Stop the worker while the run sleeps, and start it again after 15 seconds. The run continues, and the worker logs `expense paid`.

The scheduler dispatches `SendDigest` to the `nats` connection every 30 seconds, and the worker logs `digest sent` with the number of expenses that wait for a decision. The scheduler also runs `workflow:recover` every 5 minutes, which queues a run again if its wake-up job was lost. The example keeps its database in `database.sqlite` and NATS in `storage/nats`.
