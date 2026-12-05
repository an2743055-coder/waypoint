// Command crashtest proves that runs survive workers being killed.
//
// It starts several worker processes, starts many StepsWorkflow runs, and
// kills a random worker (with no warning, like a power cut) every few seconds,
// starting a fresh one in its place. When every run has ended, it checks the
// database:
//
//   - every run completed with the right result;
//   - every step appears exactly once in each history (no step lost or doubled);
//   - every step's side effect happened at least once.
//
// Some steps run twice when a worker dies mid-step. That is expected
// (activities run at least once) and the report counts them.
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/an2743055-coder/waypoint"
	"github.com/an2743055-coder/waypoint/demo"
)

const schema = "waypoint_crashtest"

func main() {
	dbURL := flag.String("db", envOr("DATABASE_URL", "postgres://waypoint:waypoint@localhost:5433/waypoint?sslmode=disable"), "PostgreSQL URL")
	bin := flag.String("bin", "", "path to the waypoint binary (required)")
	workers := flag.Int("workers", 4, "worker processes")
	concurrency := flag.Int("concurrency", 8, "tasks in parallel per worker")
	runs := flag.Int("runs", 1000, "workflow runs")
	steps := flag.Int("steps", 10, "steps per run")
	killEvery := flag.Duration("kill-every", 3*time.Second, "kill a random worker this often (0 = never)")
	timeout := flag.Duration("timeout", 15*time.Minute, "give up after this long")
	verbose := flag.Bool("v", false, "show worker logs")
	flag.Parse()
	if *bin == "" {
		fmt.Fprintln(os.Stderr, "crashtest: -bin is required (go build -o waypoint ./cmd/waypoint)")
		os.Exit(2)
	}
	if err := run(*dbURL, *bin, *workers, *concurrency, *runs, *steps, *killEvery, *timeout, *verbose); err != nil {
		fmt.Fprintln(os.Stderr, "crashtest:", err)
		os.Exit(1)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// withSchema adds search_path=schema to a PostgreSQL URL.
func withSchema(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func run(baseURL, bin string, nWorkers, concurrency, runs, steps int, killEvery, timeout time.Duration, verbose bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	// A fresh schema, so every test starts empty.
	admin, err := waypoint.Open(ctx, baseURL)
	if err != nil {
		return err
	}
	if _, err := admin.Pool().Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE; CREATE SCHEMA "+schema); err != nil {
		return err
	}
	admin.Close()

	dbURL, err := withSchema(baseURL)
	if err != nil {
		return err
	}
	db, err := waypoint.Open(ctx, dbURL)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.Migrate(ctx); err != nil {
		return err
	}
	if err := demo.Setup(ctx, db); err != nil {
		return err
	}

	startWorker := func() (*exec.Cmd, error) {
		cmd := exec.Command(bin, "worker", "-db", dbURL, "-concurrency", fmt.Sprint(concurrency), "-lease", "5s", "-poll", "50ms", "-quiet")
		if verbose {
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		}
		return cmd, cmd.Start()
	}
	workers := make([]*exec.Cmd, nWorkers)
	for i := range workers {
		if workers[i], err = startWorker(); err != nil {
			return err
		}
	}
	defer func() {
		for _, w := range workers {
			w.Process.Kill()
			w.Wait()
		}
	}()

	fmt.Printf("crashtest: %d runs x %d steps, %d workers x %d, killing one every %s\n", runs, steps, nWorkers, concurrency, killEvery)
	c := waypoint.NewClient(db)
	start := time.Now()
	for i := range runs {
		if _, err := c.StartWorkflow(ctx, fmt.Sprintf("run-%05d", i), demo.StepsWorkflow, steps); err != nil {
			return err
		}
	}

	kills := 0
	var killTick <-chan time.Time
	if killEvery > 0 {
		t := time.NewTicker(killEvery)
		defer t.Stop()
		killTick = t.C
	}
	progress := time.NewTicker(2 * time.Second)
	defer progress.Stop()

	for done := false; !done; {
		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out after %s", timeout)
		case <-killTick:
			i := rand.IntN(len(workers))
			workers[i].Process.Kill() // SIGKILL / TerminateProcess: no cleanup at all
			workers[i].Wait()
			kills++
			if workers[i], err = startWorker(); err != nil {
				return err
			}
		case <-progress.C:
			var finished int
			if err := db.Pool().QueryRow(ctx, `SELECT count(*) FROM workflows WHERE status <> 'running'`).Scan(&finished); err != nil {
				return err
			}
			fmt.Printf("  %6.1fs  %d/%d runs finished, %d kills\n", time.Since(start).Seconds(), finished, runs, kills)
			done = finished == runs
		}
	}
	elapsed := time.Since(start)
	return verify(ctx, db, runs, steps, kills, elapsed)
}

func verify(ctx context.Context, db *waypoint.DB, runs, steps, kills int, elapsed time.Duration) error {
	q := func(sql string, args ...any) int {
		var n int
		if err := db.Pool().QueryRow(ctx, sql, args...).Scan(&n); err != nil {
			panic(err)
		}
		return n
	}
	want := steps * (steps + 1) / 2

	var failures []string
	check := func(ok bool, format string, args ...any) {
		mark := "ok  "
		if !ok {
			mark = "FAIL"
			failures = append(failures, fmt.Sprintf(format, args...))
		}
		fmt.Printf("  [%s] %s\n", mark, fmt.Sprintf(format, args...))
	}

	completed := q(`SELECT count(*) FROM workflows WHERE status = 'completed'`)
	wrong := q(`SELECT count(*) FROM workflows WHERE result IS DISTINCT FROM to_jsonb($1::int)`, want)
	badHistories := q(`
		SELECT count(*) FROM (
		  SELECT workflow_id,
		         count(*) FILTER (WHERE type = 'ActivityScheduled') AS scheduled,
		         count(*) FILTER (WHERE type = 'ActivityCompleted') AS completed,
		         count(DISTINCT payload->>'scheduled_seq') FILTER (WHERE type = 'ActivityCompleted') AS distinct_completed,
		         max(seq) AS max_seq, count(*) AS n
		  FROM events GROUP BY workflow_id) h
		WHERE scheduled <> $1 OR completed <> $1 OR distinct_completed <> $1 OR max_seq <> n`, steps)
	effects := q(`SELECT count(*) FROM side_effects`)
	executions := q(`SELECT coalesce(sum(executions), 0) FROM side_effects`)
	leftover := q(`SELECT count(*) FROM tasks`)

	fmt.Println()
	check(completed == runs, "%d/%d runs completed", completed, runs)
	check(wrong == 0, "%d runs with a wrong result (want %d each)", wrong, want)
	check(badHistories == 0, "%d histories with a lost, doubled or out-of-order step", badHistories)
	check(effects == runs*steps, "%d/%d steps produced their side effect", effects, runs*steps)
	check(leftover == 0, "%d tasks left in the queue", leftover)

	total := runs * steps
	fmt.Printf("\n  workers killed:       %d\n", kills)
	fmt.Printf("  steps re-executed:    %d of %d (%.2f%%) - at-least-once, caught by the idempotency key\n",
		executions-effects, total, 100*float64(executions-effects)/float64(total))
	fmt.Printf("  time:                 %s\n", elapsed.Round(100*time.Millisecond))
	fmt.Printf("  throughput:           %.0f steps/s\n", float64(total)/elapsed.Seconds())

	if len(failures) > 0 {
		fmt.Println("\nFAIL")
		return fmt.Errorf("%s", strings.Join(failures, "; "))
	}
	fmt.Println("\nPASS")
	return nil
}
