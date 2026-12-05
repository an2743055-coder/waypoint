package waypoint

// Tests that need PostgreSQL run only when WAYPOINT_TEST_DATABASE_URL is set:
//
//	docker compose up -d postgres
//	WAYPOINT_TEST_DATABASE_URL=postgres://waypoint:waypoint@localhost:5433/waypoint?sslmode=disable go test ./...
//
// Each test gets its own schema, so tests can run in parallel without seeing
// each other's tasks.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------- helpers ----------

func testDB(t *testing.T) *DB {
	t.Helper()
	base := os.Getenv("WAYPOINT_TEST_DATABASE_URL")
	if base == "" {
		t.Skip("WAYPOINT_TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	schema := "wpt_" + strings.ToLower(regexp.MustCompile(`[^A-Za-z0-9]+`).ReplaceAllString(t.Name(), "_"))
	if len(schema) > 60 {
		schema = schema[:60]
	}
	admin, err := Open(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.pool.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE; CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	sep := "?"
	if strings.Contains(base, "?") {
		sep = "&"
	}
	db, err := Open(ctx, base+sep+"search_path="+schema)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.Close()
		admin.pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		admin.Close()
	})
	return db
}

var quietLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// startWorker runs a worker in the background and returns a function that
// stops it and waits for it to finish.
func startWorker(t *testing.T, db *DB, register func(*Worker)) (stop func()) {
	t.Helper()
	w := NewWorker(db, WorkerOptions{PollInterval: 10 * time.Millisecond, Logger: quietLogger})
	register(w)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		w.Run(ctx)
		close(done)
	}()
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(stop)
	return stop
}

func waitCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func eventTypes(events []Event) []string {
	var types []string
	for _, e := range events {
		types = append(types, e.Type)
	}
	return types
}

// waitForEvent polls until the run's history contains an event of the given type.
func waitForEvent(t *testing.T, c *Client, id, eventType string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if info, err := c.Describe(context.Background(), id); err == nil {
			for _, e := range info.Events {
				if e.Type == eventType {
					return
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("run %s never got a %s event", id, eventType)
}

// ---------- workflows and activities used by the tests ----------

func Greet(ctx context.Context, name string) (string, error) {
	return "hello " + name, nil
}

func GreetWorkflow(ctx Context, name string) (string, error) {
	var s string
	if err := ctx.ExecuteActivity(Greet, name).Get(&s); err != nil {
		return "", err
	}
	ctx.Sleep(50 * time.Millisecond)
	return s + "!", nil
}

// Flaky fails until its third attempt and returns the attempt number.
func Flaky(ctx context.Context) (int, error) {
	info, _ := GetActivityInfo(ctx)
	if info.Attempt < 3 {
		return 0, fmt.Errorf("flaky failure on attempt %d", info.Attempt)
	}
	return info.Attempt, nil
}

func FlakyWorkflow(ctx Context) (int, error) {
	var n int
	err := ctx.ExecuteActivity(Flaky).Get(&n)
	return n, err
}

func Declined(ctx context.Context) error {
	return NonRetryable(errors.New("card declined"))
}

func DeclinedWorkflow(ctx Context) error {
	return ctx.ExecuteActivity(Declined).Get(nil)
}

func AlwaysFails(ctx context.Context) error {
	return errors.New("service down")
}

func AlwaysFailsWorkflow(ctx Context) error {
	return ctx.ExecuteActivity(AlwaysFails).Get(nil)
}

func SleepyWorkflow(ctx Context, ms int) (string, error) {
	start := ctx.Now()
	ctx.Sleep(time.Duration(ms) * time.Millisecond)
	return fmt.Sprintf("slept %v", ctx.Now().Sub(start) >= time.Duration(ms)*time.Millisecond), nil
}

func StepA(ctx context.Context) error { return nil }
func StepB(ctx context.Context) error { return nil }

// useStepB simulates deploying changed workflow code in the middle of a run.
var useStepB atomic.Bool

func ChangingWorkflow(ctx Context) error {
	first := any(StepA)
	if useStepB.Load() {
		first = StepB
	}
	if err := ctx.ExecuteActivity(first).Get(nil); err != nil {
		return err
	}
	ctx.Sleep(300 * time.Millisecond)
	return ctx.ExecuteActivity(StepA).Get(nil)
}

func Double(ctx context.Context, n int) (int, error) { return n * 2, nil }

// FanOutWorkflow starts several activities before waiting on any of them.
func FanOutWorkflow(ctx Context, n int) (int, error) {
	futures := make([]Future, n)
	for i := range n {
		futures[i] = ctx.ExecuteActivity(Double, i+1)
	}
	sum := 0
	for _, f := range futures {
		var v int
		if err := f.Get(&v); err != nil {
			return 0, err
		}
		sum += v
	}
	return sum, nil
}

// ---------- unit tests (no database) ----------

func TestRetryDelayBounds(t *testing.T) {
	p := RetryPolicy{InitialInterval: 100 * time.Millisecond, BackoffCoefficient: 2, MaxInterval: time.Second, MaxAttempts: 10}
	wantCaps := []time.Duration{100, 200, 400, 800, 1000, 1000}
	for i, want := range wantCaps {
		attempt := i + 1
		if got := p.DelayCap(attempt); got != want*time.Millisecond {
			t.Errorf("DelayCap(%d) = %v, want %v", attempt, got, want*time.Millisecond)
		}
		for range 200 {
			if d := p.Delay(attempt); d < 0 || d > p.DelayCap(attempt) {
				t.Fatalf("Delay(%d) = %v, outside [0, %v]", attempt, d, p.DelayCap(attempt))
			}
		}
	}
	if got := p.DelayCap(1000); got != time.Second {
		t.Errorf("DelayCap(1000) = %v, want the 1s maximum", got)
	}
}

func TestZeroRetryPolicyMeansDefault(t *testing.T) {
	if got := (RetryPolicy{}).normalized(); got != DefaultRetryPolicy {
		t.Errorf("empty policy = %+v, want default %+v", got, DefaultRetryPolicy)
	}
	p := RetryPolicy{MaxAttempts: 3}.normalized()
	if p.InitialInterval != time.Second || p.BackoffCoefficient != 2 || p.MaxAttempts != 3 {
		t.Errorf("partial policy not filled in: %+v", p)
	}
}

func TestBadSignaturesPanic(t *testing.T) {
	cases := map[string]func(w *Worker){
		"workflow with std context": func(w *Worker) { w.RegisterWorkflow(func(ctx context.Context) error { return nil }) },
		"activity with wf context":  func(w *Worker) { w.RegisterActivity(func(ctx Context) error { return nil }) },
		"no error result":           func(w *Worker) { w.RegisterActivity(func(ctx context.Context) int { return 1 }) },
		"variadic":                  func(w *Worker) { w.RegisterActivity(func(ctx context.Context, x ...int) error { return nil }) },
		"not a function":            func(w *Worker) { w.RegisterActivity(42) },
	}
	for name, register := range cases {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("expected a panic")
				}
			}()
			register(NewWorker(nil, WorkerOptions{Logger: quietLogger}))
		})
	}
}

func TestNameOf(t *testing.T) {
	if got := nameOf(Greet); got != "waypoint.Greet" {
		t.Errorf("nameOf(Greet) = %q", got)
	}
	if got := nameOf("custom.Name"); got != "custom.Name" {
		t.Errorf("nameOf(string) = %q", got)
	}
}

// history builds an event list by hand for the replay tests.
func history(events ...Event) []Event {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range events {
		events[i].Seq = i + 1
		events[i].CreatedAt = base.Add(time.Duration(i) * time.Second)
	}
	return events
}

func ev(typ string, payload any) Event { return Event{Type: typ, Payload: mustJSON(payload)} }

func greetHistory() []Event {
	return history(
		ev(EventWorkflowStarted, workflowStartedPayload{WorkflowType: "waypoint.GreetWorkflow", Input: json.RawMessage(`["Vinod"]`)}),
		ev(EventActivityScheduled, activityScheduledPayload{Name: "waypoint.Greet", Args: json.RawMessage(`["Vinod"]`)}),
		ev(EventActivityCompleted, activityResultPayload{ScheduledSeq: 2, Result: json.RawMessage(`"hello Vinod"`), Attempts: 1}),
		ev(EventTimerStarted, timerStartedPayload{DurationMs: 50}),
		ev(EventTimerFired, timerFiredPayload{ScheduledSeq: 4}),
		ev(EventWorkflowCompleted, workflowCompletedPayload{Result: json.RawMessage(`"hello Vinod!"`)}),
	)
}

func TestReplayHandBuiltHistory(t *testing.T) {
	if err := Replay(GreetWorkflow, greetHistory()); err != nil {
		t.Fatalf("matching code: %v", err)
	}
	// Different code against the same history must be caught: here the first
	// step calls another activity.
	other := func(ctx Context, name string) (string, error) {
		var n int
		err := ctx.ExecuteActivity(Flaky).Get(&n)
		return "", err
	}
	if err := Replay(other, greetHistory()); !errors.Is(err, ErrNonDeterministic) {
		t.Fatalf("changed code: got %v, want ErrNonDeterministic", err)
	}
	// Code that stops early also no longer matches.
	short := func(ctx Context, name string) (string, error) { return "hi", nil }
	if err := Replay(short, greetHistory()); !errors.Is(err, ErrNonDeterministic) {
		t.Fatalf("shorter code: got %v, want ErrNonDeterministic", err)
	}
}

func TestReplayStopsAtFirstMissingResult(t *testing.T) {
	h := greetHistory()[:2] // started, activity scheduled, no result yet
	fn, _ := checkSignature(GreetWorkflow, wfContextType, "workflow")
	out := executeWorkflow(fn, "x", h, func(string) ActivityOptions { return ActivityOptions{} })
	if out.done || out.nondet != "" || out.panicked != "" || len(out.newEvents) != 0 {
		t.Fatalf("want a waiting workflow with nothing new, got %+v", out)
	}
	// With the result in history, the next new step is the timer.
	h = greetHistory()[:3]
	out = executeWorkflow(fn, "x", h, func(string) ActivityOptions { return ActivityOptions{} })
	if len(out.newEvents) != 1 || out.newEvents[0].Type != EventTimerStarted {
		t.Fatalf("want one new TimerStarted, got %+v", out.newEvents)
	}
}

// ---------- tests against PostgreSQL ----------

func TestWorkflowCompletes(t *testing.T) {
	db := testDB(t)
	startWorker(t, db, func(w *Worker) { w.RegisterWorkflow(GreetWorkflow); w.RegisterActivity(Greet) })
	c := NewClient(db)
	ctx := waitCtx(t)

	run, err := c.StartWorkflow(ctx, "greet-1", GreetWorkflow, "Vinod")
	if err != nil {
		t.Fatal(err)
	}
	var got string
	if err := run.Get(ctx, &got); err != nil {
		t.Fatal(err)
	}
	if got != "hello Vinod!" {
		t.Fatalf("result = %q", got)
	}

	info, err := c.Describe(ctx, "greet-1")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{EventWorkflowStarted, EventActivityScheduled, EventActivityCompleted,
		EventTimerStarted, EventTimerFired, EventWorkflowCompleted}
	if got := eventTypes(info.Events); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("history = %v\nwant      %v", got, want)
	}
	if len(info.Tasks) != 0 {
		t.Fatalf("tasks left over: %+v", info.Tasks)
	}

	// The recorded history replays cleanly against the same code.
	if err := Replay(GreetWorkflow, info.Events); err != nil {
		t.Fatalf("replay of recorded history: %v", err)
	}

	// Starting again with the same ID does not create a second run.
	if _, err := c.StartWorkflow(ctx, "greet-1", GreetWorkflow, "someone else"); err != nil {
		t.Fatal(err)
	}
	info2, _ := c.Describe(ctx, "greet-1")
	if len(info2.Events) != len(info.Events) {
		t.Fatal("second StartWorkflow with the same ID changed the run")
	}
}

func TestActivityRetriesThenSucceeds(t *testing.T) {
	db := testDB(t)
	startWorker(t, db, func(w *Worker) {
		w.RegisterWorkflow(FlakyWorkflow)
		w.RegisterActivity(Flaky, RetryPolicy{InitialInterval: 10 * time.Millisecond, BackoffCoefficient: 2, MaxInterval: 50 * time.Millisecond, MaxAttempts: 5})
	})
	ctx := waitCtx(t)
	run, err := NewClient(db).StartWorkflow(ctx, "flaky-1", FlakyWorkflow)
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := run.Get(ctx, &n); err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("succeeded on attempt %d, want 3", n)
	}
}

// WhoRan returns the identity of the worker that ran it.
func WhoRan(ctx context.Context) (string, error) {
	info, _ := GetActivityInfo(ctx)
	return info.Worker, nil
}

func WhoRanWorkflow(ctx Context) (string, error) {
	var s string
	err := ctx.ExecuteActivity(WhoRan).Get(&s)
	return s, err
}

func TestActivityInfoNamesWorker(t *testing.T) {
	db := testDB(t)
	w := NewWorker(db, WorkerOptions{PollInterval: 10 * time.Millisecond, Logger: quietLogger, Identity: "worker-test"})
	w.RegisterWorkflow(WhoRanWorkflow)
	w.RegisterActivity(WhoRan)
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(runCtx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })

	ctx := waitCtx(t)
	run, err := NewClient(db).StartWorkflow(ctx, "who-1", WhoRanWorkflow)
	if err != nil {
		t.Fatal(err)
	}
	var got string
	if err := run.Get(ctx, &got); err != nil {
		t.Fatal(err)
	}
	if got != "worker-test" {
		t.Fatalf("ActivityInfo.Worker = %q, want worker-test", got)
	}
}

func TestNonRetryableErrorFailsAtOnce(t *testing.T) {
	db := testDB(t)
	startWorker(t, db, func(w *Worker) { w.RegisterWorkflow(DeclinedWorkflow); w.RegisterActivity(Declined) })
	c := NewClient(db)
	ctx := waitCtx(t)
	run, _ := c.StartWorkflow(ctx, "declined-1", DeclinedWorkflow)
	err := run.Get(ctx, nil)
	var wfErr *WorkflowError
	if !errors.As(err, &wfErr) || !strings.Contains(wfErr.Message, "card declined") || !strings.Contains(wfErr.Message, "1 attempt") {
		t.Fatalf("got %v, want a workflow error with 'card declined' after 1 attempt", err)
	}
}

func TestMaxAttemptsExhausted(t *testing.T) {
	db := testDB(t)
	startWorker(t, db, func(w *Worker) {
		w.RegisterWorkflow(AlwaysFailsWorkflow)
		w.RegisterActivity(AlwaysFails, RetryPolicy{InitialInterval: 5 * time.Millisecond, MaxAttempts: 3})
	})
	c := NewClient(db)
	ctx := waitCtx(t)
	run, _ := c.StartWorkflow(ctx, "fails-1", AlwaysFailsWorkflow)
	err := run.Get(ctx, nil)
	var wfErr *WorkflowError
	if !errors.As(err, &wfErr) || !strings.Contains(wfErr.Message, "3 attempt") {
		t.Fatalf("got %v, want failure after 3 attempts", err)
	}
}

func TestTimerSurvivesWorkerRestart(t *testing.T) {
	db := testDB(t)
	register := func(w *Worker) { w.RegisterWorkflow(SleepyWorkflow) }
	c := NewClient(db)
	ctx := waitCtx(t)

	stop := startWorker(t, db, register)
	run, _ := c.StartWorkflow(ctx, "sleepy-1", SleepyWorkflow, 1000)
	waitForEvent(t, c, "sleepy-1", EventTimerStarted)
	stop() // every worker is gone while the timer is pending

	time.Sleep(1200 * time.Millisecond) // the timer comes due with nobody running
	startWorker(t, db, register)        // a brand-new worker picks it up

	var got string
	if err := run.Get(ctx, &got); err != nil {
		t.Fatal(err)
	}
	if got != "slept true" {
		t.Fatalf("result = %q", got)
	}
}

func TestParallelActivities(t *testing.T) {
	db := testDB(t)
	startWorker(t, db, func(w *Worker) { w.RegisterWorkflow(FanOutWorkflow); w.RegisterActivity(Double) })
	ctx := waitCtx(t)
	run, _ := NewClient(db).StartWorkflow(ctx, "fan-1", FanOutWorkflow, 5)
	var sum int
	if err := run.Get(ctx, &sum); err != nil {
		t.Fatal(err)
	}
	if sum != 30 { // 2+4+6+8+10
		t.Fatalf("sum = %d, want 30", sum)
	}
	info, _ := NewClient(db).Describe(ctx, "fan-1")
	if err := Replay(FanOutWorkflow, info.Events); err != nil {
		t.Fatalf("replay: %v", err)
	}
}

func TestNonDeterminismDetected(t *testing.T) {
	db := testDB(t)
	useStepB.Store(false)
	t.Cleanup(func() { useStepB.Store(false) })
	startWorker(t, db, func(w *Worker) {
		w.RegisterWorkflow(ChangingWorkflow)
		w.RegisterActivity(StepA)
		w.RegisterActivity(StepB)
	})
	c := NewClient(db)
	ctx := waitCtx(t)
	run, _ := c.StartWorkflow(ctx, "changing-1", ChangingWorkflow)
	waitForEvent(t, c, "changing-1", EventTimerStarted)

	useStepB.Store(true) // "deploy" code whose first step is different

	err := run.Get(ctx, nil)
	var wfErr *WorkflowError
	if !errors.As(err, &wfErr) || !strings.Contains(wfErr.Message, "non-deterministic") {
		t.Fatalf("got %v, want a non-determinism failure", err)
	}
}

// insertWorkflowRow creates a bare run so tasks can reference it.
func insertWorkflowRow(t *testing.T, db *DB, id string) {
	t.Helper()
	if _, err := db.pool.Exec(context.Background(),
		`INSERT INTO workflows (id, type, status) VALUES ($1, 'test', 'running')`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(context.Background(),
		`INSERT INTO events (workflow_id, seq, type) VALUES ($1, 1, 'WorkflowStarted')`, id); err != nil {
		t.Fatal(err)
	}
}

func TestZombieCommitRejected(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	insertWorkflowRow(t, db, "zombie-1")
	if _, err := db.pool.Exec(ctx, `INSERT INTO tasks (workflow_id, kind, activity_name, event_seq, payload)
		VALUES ('zombie-1', 'activity', 'x', 1, '{"lease_ms": 300}')`); err != nil {
		t.Fatal(err)
	}

	a, err := db.claimTask(ctx, "worker-A", time.Minute)
	if err != nil || a == nil {
		t.Fatalf("A claim: %v %v", a, err)
	}
	if b, _ := db.claimTask(ctx, "worker-B", time.Minute); b != nil {
		t.Fatal("B claimed a task A still holds")
	}

	time.Sleep(400 * time.Millisecond) // A stalls past its 300ms lease

	b, err := db.claimTask(ctx, "worker-B", time.Minute)
	if err != nil || b == nil {
		t.Fatalf("B reclaim: %v %v", b, err)
	}
	if b.id != a.id || b.attempt != 2 {
		t.Fatalf("B got task %d attempt %d, want task %d attempt 2", b.id, b.attempt, a.id)
	}

	payload := mustJSON(activityResultPayload{ScheduledSeq: 1, Attempts: 1})
	if err := db.appendResult(ctx, a, EventActivityCompleted, payload); !errors.Is(err, errLostLease) {
		t.Fatalf("zombie A commit: got %v, want errLostLease", err)
	}
	if err := db.retryActivity(ctx, a, 0, "late"); !errors.Is(err, errLostLease) {
		t.Fatalf("zombie A retry: got %v, want errLostLease", err)
	}
	if err := db.appendResult(ctx, b, EventActivityCompleted, payload); err != nil {
		t.Fatalf("B commit: %v", err)
	}
	var n int
	db.pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE workflow_id = 'zombie-1' AND type = 'ActivityCompleted'`).Scan(&n)
	if n != 1 {
		t.Fatalf("%d ActivityCompleted events, want exactly 1", n)
	}
}

func TestConcurrentClaimsNeverShareATask(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	insertWorkflowRow(t, db, "claims-1")
	const tasks = 200
	if _, err := db.pool.Exec(ctx, `INSERT INTO tasks (workflow_id, kind, activity_name, event_seq, payload)
		SELECT 'claims-1', 'activity', 'x', g, '{"lease_ms": 60000}' FROM generate_series(1, $1) g`, tasks); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	owners := map[int64]string{}
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			owner := fmt.Sprintf("claimer-%d", i)
			for {
				task, err := db.claimTask(ctx, owner, time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if task == nil {
					return
				}
				mu.Lock()
				if prev, dup := owners[task.id]; dup {
					t.Errorf("task %d claimed by both %s and %s", task.id, prev, owner)
				}
				owners[task.id] = owner
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(owners) != tasks {
		t.Fatalf("%d tasks claimed, want %d", len(owners), tasks)
	}
}
