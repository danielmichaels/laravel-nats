// Command workflow runs a workflow and a scheduled job on the NATS queue
// with laravelnats. The workflow keeps its runs in SQLite, and each advance
// of a run, its sleep included, is a job on NATS. It uses an embedded NATS
// server, so it needs only Go. From this directory, migrate, and run the
// web server, a worker, and the scheduler, each in its own terminal:
//
//	go run . migrate
//	go run . serve
//	go run . queue:work nats --queue=workflows,default
//	go run . schedule:work
//
// Submit an expense, approve it, and look at its run:
//
//	curl 'localhost:8000/expenses?cents=4200'
//	curl 'localhost:8000/decide?expense=1&decision=approved'
//	curl 'localhost:8000/expense?id=1'
package main

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/routing"
	"go.laravel.com/schedule"
	"go.laravel.com/schema"
	"go.laravel.com/web"
	"go.laravel.com/workflow"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

type Decision string

const (
	Approved Decision = "approved"
	Rejected Decision = "rejected"
)

func DecisionFor(expenseID int64) workflow.Token[Decision] {
	return workflow.Token[Decision](fmt.Sprintf("expenses.%d.decision", expenseID))
}

// ApproveExpense asks a manager, waits for the decision, and pays an
// approved expense after a cooling-off period.
type ApproveExpense struct {
	ExpenseID int64 `json:"expense_id"`
	Cents     int64 `json:"cents"`
}

func (ApproveExpense) WorkflowName() string { return "expenses.approve" }

func (ApproveExpense) WorkflowOptions() workflow.Options {
	return workflow.Options{Queue: "workflows"}
}

func (a ApproveExpense) Handle(run *workflow.Run) (Decision, error) {
	if err := run.Do("ask the manager", a.log("asked the manager")); err != nil {
		return "", err
	}
	decision, err := run.WaitFor(DecisionFor(a.ExpenseID))
	if err != nil {
		return "", err
	}
	if decision != Approved {
		return decision, run.Do("mark rejected", a.setStatus("rejected"))
	}
	if err := run.Sleep(15*time.Second, workflow.Named("cooling-off period")); err != nil {
		return "", err
	}

	return decision, run.Do("pay out", a.setStatus("paid"))
}

func (a ApproveExpense) log(msg string) func(context.Context) error {
	return func(ctx context.Context) error {
		slog.InfoContext(ctx, msg, "expense", a.ExpenseID, "cents", a.Cents)
		return nil
	}
}

func (a ApproveExpense) setStatus(status string) func(context.Context) error {
	return func(ctx context.Context) error {
		if _, err := db.Table("expenses").WhereEq("id", a.ExpenseID).Update(ctx, db.Values{"status": status}); err != nil {
			return err
		}
		slog.InfoContext(ctx, "expense "+status, "expense", a.ExpenseID, "cents", a.Cents)
		return nil
	}
}

// SendDigest is a scheduled job that reports the expenses that wait for a
// decision.
type SendDigest struct{}

func (SendDigest) Handle(ctx context.Context) error {
	waiting, err := db.Table("expenses").WhereEq("status", "pending").Count(ctx)
	if err != nil {
		return err
	}
	slog.InfoContext(ctx, "digest sent", "pending", waiting)

	return nil
}

var createExpenses = db.Migration{
	Name: "2026_12_16_000001_create_expenses_table",
	Run: func(ctx context.Context) error {
		return schema.Create(ctx, "expenses", func(table *schema.Blueprint) {
			table.ID()
			table.BigInteger("cents")
			table.String("status")
			table.String("run_id").Nullable()
		})
	},
}

var createWorkflowTables = db.Migration{
	Name: "2026_12_16_000002_create_workflow_tables",
	Run:  workflow.CreateTables,
}

func main() {
	laravel.Run(laravel.Options{
		Packages:   []laravel.Package{laravelnats.Install()},
		Drivers:    []db.Driver{sqlite.Driver},
		Migrations: []db.Migration{createExpenses, createWorkflowTables},
		Configure: func(cfg *config.Config, env *config.Env) {
			cfg.App.Env = config.Environment(env.String("APP_ENV", string(config.Local)))
		},
		Jobs:      []any{SendDigest{}},
		Workflows: []any{ApproveExpense{}},
		Schedule: func(ctx context.Context, s *schedule.Schedule) {
			s.Job(SendDigest{}).OnConnection("nats").EveryThirtySeconds()
			s.Command("workflow:recover").EveryFiveMinutes()
		},
		Routes: laravel.Routes{
			Bare: func(route *routing.Router, cfg *config.Config) {
				route.Get("/expenses", submit)
				route.Get("/decide", decide)
				route.Get("/expense", show)
			},
		},
	})
}

func submit(r *web.Request) *web.Response {
	cents, err := strconv.ParseInt(r.URL.Query().Get("cents"), 10, 64)
	if err != nil {
		return web.Text("cents must be a number, such as ?cents=4200\n").WithStatus(400)
	}
	id, err := db.Table("expenses").InsertGetID(r, db.Values{"cents": cents, "status": "pending"})
	if err != nil {
		return web.Text(err.Error() + "\n").WithStatus(500)
	}
	run, err := workflow.OnConnection("nats").Start(r, ApproveExpense{ExpenseID: id, Cents: cents})
	if err != nil {
		return web.Text(err.Error() + "\n").WithStatus(500)
	}
	if _, err := db.Table("expenses").WhereEq("id", id).Update(r, db.Values{"run_id": string(run)}); err != nil {
		return web.Text(err.Error() + "\n").WithStatus(500)
	}

	return web.Text(fmt.Sprintf("expense %d waits for a decision in run %s\n", id, run))
}

func decide(r *web.Request) *web.Response {
	id, err := strconv.ParseInt(r.URL.Query().Get("expense"), 10, 64)
	if err != nil {
		return web.Text("expense must be an ID, such as ?expense=1\n").WithStatus(400)
	}
	decision := Decision(r.URL.Query().Get("decision"))
	if decision != Approved && decision != Rejected {
		return web.Text("decision must be approved or rejected\n").WithStatus(400)
	}
	resumed, err := workflow.Resume(r, DecisionFor(id), decision)
	if err != nil {
		return web.Text(err.Error() + "\n").WithStatus(500)
	}
	if resumed == workflow.ResumeNotFound {
		return web.Text(fmt.Sprintf("no run waits for a decision on expense %d\n", id)).WithStatus(404)
	}

	return web.Text(fmt.Sprintf("expense %d: %s\n", id, decision))
}

type expense struct {
	Cents  int64  `db:"cents"`
	Status string `db:"status"`
	RunID  string `db:"run_id"`
}

func show(r *web.Request) *web.Response {
	id, err := strconv.ParseInt(r.URL.Query().Get("id"), 10, 64)
	if err != nil {
		return web.Text("id must be an expense ID, such as ?id=1\n").WithStatus(400)
	}
	e, err := db.Table("expenses").WhereEq("id", id).First[expense](r)
	if err != nil {
		return web.Text(err.Error() + "\n").WithStatus(404)
	}
	run, _, err := workflow.Find(r, workflow.RunID(e.RunID))
	if err != nil {
		return web.Text(err.Error() + "\n").WithStatus(500)
	}
	var text strings.Builder
	fmt.Fprintf(&text, "expense %d: %d cents, %s\nrun %s: %s\n", id, e.Cents, e.Status, run.ID, run.Status)
	for _, step := range run.Steps {
		fmt.Fprintf(&text, "  %s %q: %s\n", step.Kind, step.Name, step.Status)
	}

	return web.Text(text.String())
}
