package waypoint

// worker.go is the loop that claims tasks from the database and runs them.
// Any number of worker processes can share one database; they coordinate only
// through the tasks table.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"sync"
	"time"
)

// WorkerOptions configure a Worker. Zero values mean the defaults.
type WorkerOptions struct {
	Concurrency       int           // tasks run in parallel; default 4
	PollInterval      time.Duration // wait when no task is ready; default 200ms
	WorkflowTaskLease time.Duration // time to replay and commit one workflow task; default 30s
	Identity          string        // shown as the lease owner; default host:pid
	Logger            *slog.Logger
}

// Worker runs the workflows and activities registered on it.
type Worker struct {
	db   *DB
	opts WorkerOptions
	reg  *registry
	log  *slog.Logger
}

// NewWorker creates a worker. Register functions on it, then call Run.
func NewWorker(db *DB, opts WorkerOptions) *Worker {
	if opts.Concurrency <= 0 {
		opts.Concurrency = 4
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 200 * time.Millisecond
	}
	if opts.WorkflowTaskLease <= 0 {
		opts.WorkflowTaskLease = 30 * time.Second
	}
	if opts.Identity == "" {
		host, _ := os.Hostname()
		opts.Identity = fmt.Sprintf("%s:%d", host, os.Getpid())
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Worker{db: db, opts: opts, reg: newRegistry(), log: opts.Logger}
}

// RegisterWorkflow registers a workflow function:
// func(waypoint.Context, args...) (T, error) or func(waypoint.Context, args...) error.
// It panics if the signature is wrong.
func (w *Worker) RegisterWorkflow(fn any) { w.reg.addWorkflow(fn) }

// RegisterActivity registers an activity function:
// func(context.Context, args...) (T, error) or func(context.Context, args...) error.
// An optional RetryPolicy replaces DefaultRetryPolicy.
func (w *Worker) RegisterActivity(fn any, policy ...RetryPolicy) {
	var opts ActivityOptions
	if len(policy) > 0 {
		opts.RetryPolicy = policy[0]
	}
	w.reg.addActivity(fn, opts)
}

// RegisterActivityWithOptions registers an activity with timeouts and a retry policy.
func (w *Worker) RegisterActivityWithOptions(fn any, opts ActivityOptions) {
	w.reg.addActivity(fn, opts)
}

// Run processes tasks until ctx is cancelled. On cancel it stops claiming new
// tasks, lets the ones already running finish, and then returns.
func (w *Worker) Run(ctx context.Context) error {
	w.log.Info("worker started", "identity", w.opts.Identity, "concurrency", w.opts.Concurrency)
	var wg sync.WaitGroup
	for range w.opts.Concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.loop(ctx)
		}()
	}
	wg.Wait()
	w.log.Info("worker stopped", "identity", w.opts.Identity)
	return nil
}

func (w *Worker) loop(ctx context.Context) {
	// Work that has started is finished even after shutdown begins, so the
	// task's own operations use a context that is not cancelled with ctx.
	bg := context.WithoutCancel(ctx)
	for ctx.Err() == nil {
		claimCtx, cancel := context.WithTimeout(bg, 10*time.Second)
		t, err := w.db.claimTask(claimCtx, w.newOwner(), w.opts.WorkflowTaskLease)
		cancel()
		if err != nil {
			w.log.Error("claim failed", "err", err)
			sleepCtx(ctx, w.opts.PollInterval)
			continue
		}
		if t == nil {
			sleepCtx(ctx, w.opts.PollInterval)
			continue
		}
		w.process(bg, t)
	}
}

// newOwner makes a fresh lease token for each claim, so that even this same
// worker cannot finish a task with an old, expired lease.
func (w *Worker) newOwner() string {
	return fmt.Sprintf("%s/%016x", w.opts.Identity, rand.Uint64())
}

func sleepCtx(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (w *Worker) process(ctx context.Context, t *task) {
	var err error
	switch t.kind {
	case kindWorkflow:
		err = w.runWorkflowTask(ctx, t)
	case kindActivity:
		err = w.runActivityTask(ctx, t)
	case kindTimer:
		err = w.db.appendResult(ctx, t, EventTimerFired, mustJSON(timerFiredPayload{ScheduledSeq: t.eventSeq}))
	default:
		err = fmt.Errorf("unknown task kind %q", t.kind)
	}
	switch {
	case err == nil:
	case errors.Is(err, errStale):
		w.log.Debug("workflow task re-queued: new events arrived", "workflow", t.workflowID)
	case errors.Is(err, errLostLease):
		w.log.Warn("lease lost; result discarded", "workflow", t.workflowID, "task", t.id, "kind", t.kind)
	default:
		// The task stays leased; when the lease expires another worker retries it.
		w.log.Error("task failed", "workflow", t.workflowID, "task", t.id, "kind", t.kind, "err", err)
	}
}

// runWorkflowTask replays the run's history through the workflow code and
// saves whatever the code decided to do next.
func (w *Worker) runWorkflowTask(ctx context.Context, t *task) error {
	wfType, status, history, err := w.db.loadRun(ctx, t.workflowID)
	if err != nil {
		return err
	}
	if status != StatusRunning || len(history) == 0 {
		return w.db.deleteTask(ctx, t)
	}
	fn, ok := w.reg.workflow(wfType)
	if !ok {
		w.log.Warn("workflow type not registered on this worker", "type", wfType, "workflow", t.workflowID)
		return w.db.releaseTask(ctx, t, 5*time.Second)
	}
	lastSeq := history[len(history)-1].Seq

	out := executeWorkflow(fn, t.workflowID, history, w.reg.activityOptions)
	if out.nondet != "" {
		w.log.Error("non-deterministic workflow", "workflow", t.workflowID, "detail", out.nondet)
	}
	if out.panicked != "" {
		w.log.Error("workflow panicked", "workflow", t.workflowID, "panic", out.panicked, "stack", out.stack)
	}
	events, final := out.toCommit()
	return w.db.commitWorkflowTask(ctx, t, lastSeq, events, final)
}

// runActivityTask runs one attempt of an activity and records the outcome:
// a result, a retry later, or a final failure.
func (w *Worker) runActivityTask(ctx context.Context, t *task) error {
	var p activityTaskPayload
	if err := json.Unmarshal(t.payload, &p); err != nil {
		return err
	}
	opts := p.Options.normalized()
	policy := opts.RetryPolicy

	fail := func(msg string, attempts int) error {
		return w.db.appendResult(ctx, t, EventActivityFailed, mustJSON(activityResultPayload{
			ScheduledSeq: t.eventSeq, Error: msg, Attempts: attempts}))
	}

	// The claim raised the attempt because an earlier attempt's lease ran out
	// (its worker died or hung). Stop if that used up the last attempt.
	if policy.MaxAttempts > 0 && t.attempt > policy.MaxAttempts {
		return fail("activity timed out: its worker stopped responding and no attempts remain", t.attempt-1)
	}

	def, ok := w.reg.activity(t.activityName)
	if !ok {
		w.log.Warn("activity not registered on this worker", "activity", t.activityName)
		return w.db.releaseTask(ctx, t, 5*time.Second)
	}

	result, err := w.callActivity(ctx, t, def, p.Args, opts)
	switch {
	case err == nil:
		return w.db.appendResult(ctx, t, EventActivityCompleted, mustJSON(activityResultPayload{
			ScheduledSeq: t.eventSeq, Result: result, Attempts: t.attempt}))
	case IsNonRetryable(err):
		return fail(err.Error(), t.attempt)
	case policy.MaxAttempts > 0 && t.attempt >= policy.MaxAttempts:
		return fail(err.Error(), t.attempt)
	default:
		delay := policy.Delay(t.attempt)
		w.log.Info("activity failed; will retry", "workflow", t.workflowID, "activity", t.activityName,
			"attempt", t.attempt, "retry_in", delay.Round(time.Millisecond), "err", err)
		return w.db.retryActivity(ctx, t, delay, err.Error())
	}
}

func (w *Worker) callActivity(ctx context.Context, t *task, def activityDef, rawArgs json.RawMessage, opts ActivityOptions) (result json.RawMessage, err error) {
	args, err := decodeArgs(def.fn.Type(), rawArgs)
	if err != nil {
		return nil, NonRetryable(fmt.Errorf("decode arguments: %w", err))
	}

	actCtx, cancel := context.WithTimeout(ctx, opts.StartToCloseTimeout)
	defer cancel()

	lease := opts.lease()
	var mu sync.Mutex
	lastBeat := time.Now()
	heartbeat := func() error {
		mu.Lock()
		defer mu.Unlock()
		if time.Since(lastBeat) < lease/3 {
			return nil // recent enough; skip the database write
		}
		ok, err := w.db.extendLease(ctx, t, lease)
		if err != nil {
			return err
		}
		if !ok {
			cancel()
			return errLostLease
		}
		lastBeat = time.Now()
		return nil
	}
	env := &activityEnv{
		info: ActivityInfo{
			WorkflowID:   t.workflowID,
			ActivityName: t.activityName,
			ScheduledSeq: t.eventSeq,
			Attempt:      t.attempt,
			Worker:       w.opts.Identity,
		},
		heartbeat: heartbeat,
	}
	actCtx = context.WithValue(actCtx, activityEnvKey{}, env)

	defer func() {
		if r := recover(); r != nil {
			result, err = nil, fmt.Errorf("activity panicked: %v", r)
		}
	}()
	return callFunc(def.fn, actCtx, args)
}
