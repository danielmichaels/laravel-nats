# Run workflows, queued listeners, queued email, and scheduled jobs

![The web server, a worker, the scheduler, and a shell. The worker emails the manager about each expense. One expense is rejected, and one is approved and paid after a sleep of 15 seconds, and the worker emails the employee about each decision. The scheduler sends a digest job every 30 seconds.](demo/demo.gif)

[This example](main.go) runs a [workflow](https://go.laravel.com/docs/workflows), a [queued notification](https://go.laravel.com/docs/notifications#queueing-notifications), a [queued event listener](https://go.laravel.com/docs/events#queued-listeners), and a [scheduled job](https://go.laravel.com/docs/scheduling) on the NATS queue. The workflow keeps its runs in SQLite, which its [.env](.env) sets. Each advance of a run is a job on NATS, and so is each sleep, as a delayed job. The `.env` also sets an `APP_KEY`, because Laravel encrypts each queued email. The key is for this example only. For your app, make your own with `go run . key:generate`. The example uses the `log` mailer, which writes each email to the log, and the embedded server, so it needs only Go. From this directory, run the migrations, then the web server, a worker, and the scheduler, each in its own terminal:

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

`workflow.OnConnection("nats")` starts an `ApproveExpense` run for each one. Its `WorkflowOptions` put its jobs on the `workflows` queue. The first step of the run queues the `DecisionNeeded` notification with `notification.OnConnection("nats")`, and the worker logs `asked the manager`. The notification's email is a `laravel.mail.deliver` job on the `default` queue of NATS, so the worker then logs the email to the manager:

```text
msg="mail logged" … to=manager@example.com … subject="Expense 1 needs a decision" … job=laravel.mail.deliver
```

The run then waits for a decision. Reject one expense and approve the other:

```shell
curl 'localhost:8000/decide?expense=2&decision=rejected'
curl 'localhost:8000/decide?expense=1&decision=approved'
curl 'localhost:8000/expense?id=1'
```

`workflow.Resume` gives the decision to the run, and the worker logs `expense rejected` for the first one. The step that sets the status dispatches an `ExpenseDecided` event. `laravel.ListenQueued(QueueEmailEmployee).Connection("nats")` turns the event into an `EmailEmployee` job on NATS, and the worker runs it and logs the email `Expense 2 is rejected`. The approved run sleeps for 15 seconds before it pays:

```text
expense 1: 4200 cents, pending
run 01a27cc7-0f1a-7156-9d0d-15717140a090: waiting
  step "ask the manager": completed
  wait "expenses.1.decision": completed
  sleep "cooling-off period": pending
```

The sleep is a delayed job on NATS, so no worker waits for it. Stop the worker while the run sleeps, and start it again after 15 seconds. The run continues, the worker logs `expense paid`, and the `EmailEmployee` job logs the email `Expense 1 is paid`.

The scheduler dispatches `SendDigest` to the `nats` connection every 30 seconds, and the worker logs `digest sent` with the number of expenses that wait for a decision. The scheduler also runs `workflow:recover` every 5 minutes, which queues a run again if its wake-up job was lost. It waits until the wake-up is 15 minutes overdue, because the job may still be in the queue. The example keeps its database in `database.sqlite` and NATS in `storage/nats`.
