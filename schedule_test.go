package laravelnats

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/laraveltest"
	"go.laravel.com/schedule"
)

// scheduleLog is the file where TestScheduleRunner records each task it
// runs, when another test runs it as a process of its own. scheduleRunners
// is how many every-runner tasks the log has once every process of a run
// has started its tasks.
const (
	scheduleLog     = "LARAVELNATS_SCHEDULE_LOG"
	scheduleRunners = "LARAVELNATS_SCHEDULE_RUNNERS"
)

// scheduleRuns counts the runs of each task that the log at path records.
func scheduleRuns(path string) map[string]int {
	data, _ := os.ReadFile(path)
	runs := map[string]int{}
	for _, name := range strings.Fields(string(data)) {
		runs[name]++
	}

	return runs
}

// TestScheduleRunner is one server's schedule:run. It runs only as a
// process that TestOnOneRunnerRunsATaskOnceAcrossProcesses starts.
func TestScheduleRunner(t *testing.T) {
	path := os.Getenv(scheduleLog)
	if path == "" {
		t.Skip("runs only as a process of TestOnOneRunnerRunsATaskOnceAcrossProcesses")
	}
	runners, _ := strconv.Atoi(os.Getenv(scheduleRunners))
	record := func(name string) func(context.Context) error {
		return func(context.Context) error {
			f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
			if err != nil {
				return err
			}
			defer f.Close()
			_, err = f.WriteString(name + "\n")

			return err
		}
	}
	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install()},
		Schedule: func(ctx context.Context, s *schedule.Schedule) {
			s.Call("one-runner", record("one-runner")).OnOneRunner()
			s.Call("every-runner", record("every-runner"))
			// The run holds its lock until every process has started its
			// tasks, so the other process finds the lock held.
			s.Call("no-overlap", func(ctx context.Context) error {
				for deadline := time.Now().Add(30 * time.Second); scheduleRuns(path)["every-runner"] < runners; time.Sleep(50 * time.Millisecond) {
					if time.Now().After(deadline) {
						return errors.New("the other process didn't start its tasks")
					}
				}
				time.Sleep(time.Second)
				return record("no-overlap")(ctx)
			}).WithoutOverlapping()
		},
	})
	client.Command("schedule:run").AssertSuccessful()
}

// Two servers that run schedule:run share one embedded server, as the
// processes of laravel dev do. Within one minute, an OnOneRunner task runs
// once, a task without it runs on each server, and a WithoutOverlapping
// task runs once while its first run lasts and again after it ends.
func TestOnOneRunnerRunsATaskOnceAcrossProcesses(t *testing.T) {
	if s := time.Now().Second(); s > 35 {
		time.Sleep(time.Duration(61-s) * time.Second)
	}
	minute := time.Now().Truncate(time.Minute)
	log := t.TempDir() + "/runs"
	env := append(os.Environ(),
		scheduleLog+"="+log,
		"CACHE_STORE=nats",
		"NATS_URL=",
		"NATS_EMBEDDED_DIR="+t.TempDir(),
		"NATS_EMBEDDED_PORT="+strconv.Itoa(freePort(t)),
	)
	runPair := func(runners int) {
		pairEnv := append(slices.Clip(env), scheduleRunners+"="+strconv.Itoa(runners))
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() {
				cmd := exec.Command(os.Args[0], "-test.run=^TestScheduleRunner$", "-test.count=1")
				cmd.Env = pairEnv
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Errorf("schedule:run failed: %v\n%s", err, out)
				}
			})
		}
		wg.Wait()
	}
	runPair(2)
	if got := scheduleRuns(log); got["one-runner"] != 1 || got["every-runner"] != 2 || got["no-overlap"] != 1 {
		t.Errorf("two servers at once ran %v, want one-runner 1, every-runner 2, no-overlap 1", got)
	}
	runPair(4)
	if !time.Now().Truncate(time.Minute).Equal(minute) {
		t.Skip("the runs crossed into the next minute, so OnOneRunner ran again")
	}
	if got := scheduleRuns(log); got["one-runner"] != 1 || got["every-runner"] != 4 || got["no-overlap"] != 2 {
		t.Errorf("two more servers in the same minute brought the runs to %v, want one-runner 1, every-runner 4, no-overlap 2", got)
	}
}
