# Waypoint code walkthrough

This is a study guide. Read the files in this order. Each section says what
the file does, the lines that matter most, and questions to check you
understood. Run things as you go: understanding comes faster when you break
the code on purpose and watch a test fail.

Before starting, run one order and look at its history:

```sh
docker compose up -d postgres  # only the database: your own worker should run the steps
go build -o bin/waypoint ./cmd/waypoint
bin/waypoint worker            # terminal 1
bin/waypoint start -workflow order -wait   # terminal 2
bin/waypoint show <run-id>
```

Keep that history next to you. Everything below explains how those 8 events
got written.

---

## 1. `schema.sql`: the whole state is three tables

- `workflows`: one row per run.
- `events`: the history. Never updated, only appended. The primary key
  `(workflow_id, seq)` means a run cannot have two event #5s: if two workers
  ever tried, one insert would fail.
- `tasks`: the to-do list. A task can be claimed when `visible_at <= now()`
  and nobody holds a live lease.

The last index, `tasks_one_workflow_task`, allows at most one *workflow* task
per run. When two activities finish at nearly the same time, both ask for "run
the workflow again", and they share one task instead of making two.

**Check yourself**
- Why is a timer just a task with a future `visible_at`, and not a Go `time.Timer`?
  (A Go timer lives in memory and dies with the process. A row in the database
  survives a restart.)
- What would go wrong if `events` had no primary key on `(workflow_id, seq)`?

## 2. `types.go`, `errors.go`, `retry.go`: the vocabulary

- `types.go` names the 8 event types and the JSON payload of each.
  `activityResultPayload.ScheduledSeq` links a result to the event that
  scheduled it. That link is how replay finds results.
- `errors.go`: `NonRetryable` wraps an error so the worker stops retrying.
  `errLostLease` and `errStale` are internal: they come out of `store.go`.
- `retry.go`: `DelayCap` is the exponential curve. `Delay` picks a random
  number below it ("full jitter"). Without jitter, 1,000 tasks that fail
  together would all retry in the same millisecond and fail together again.

**Try it:** change `Delay` to return `limit` (no jitter) and run
`go test -run TestRetryDelayBounds -v`. It still passes. Why? What would you
need to measure to see the difference?

## 3. `registry.go`: turning Go functions into names and JSON

The database stores strings, not Go functions. Two ideas:

- `nameOf` uses `runtime.FuncForPC` to get a function's name, such as
  `demo.ChargeCard`. That name is what is stored in events.
- Arguments are saved as a JSON array (`encodeArgs`) and decoded back into the
  right Go types with reflection (`decodeArgs`): `reflect.New(fnType.In(i+1))`
  creates a value of the parameter's type, and JSON fills it.

`checkSignature` runs at registration, so a bad function panics at startup,
not at 3 a.m. in the middle of a run.

**Check yourself**
- What happens to stored runs if you rename `ChargeCard` to `Charge`? (Their
  history names `demo.ChargeCard`; the new code asks for `demo.Charge`. Replay
  reports non-determinism. Renaming is a breaking change.)

## 4. `replay.go`: the heart of the engine

Read this one slowly. It is the idea everything else serves.

**The core trick.** Every time a workflow must move forward, the worker runs
the *whole workflow function again from the top*. Each step it asks for is
matched with the history, in order:

| Code asks for | History has | What happens |
|---|---|---|
| activity / sleep | the step and its result | return the saved result at once |
| activity / sleep | the step, no result yet | stop here: the run is waiting |
| activity / sleep | nothing (we are past the end) | record a new step, then stop when the code waits on it |

Follow it in the code:

- `executeWorkflow` splits the history into `commands` (steps the code asked
  for earlier: `ActivityScheduled`, `TimerStarted`) and `results` (keyed by
  `ScheduledSeq`).
- `command()` is the matcher. If there is a command left in history, it must
  have the same type and activity name, or we `panic(nonDeterminismPanic{...})`.
  If not, the step is new and goes into `newEvents`.
- `future.Get` and `Sleep` call `runtime.Goexit()` when there is no result.
  `Goexit` stops the goroutine and still runs its deferred functions. That is
  why `run()` starts the workflow in its own goroutine: the `defer` sees "no
  panic, did not return" and knows the workflow is waiting.
- After the function stops, if history still has commands the code never
  asked for, that is also non-determinism. The code took a different path.
- `toCommit` turns the outcome into events: new steps, plus
  `WorkflowCompleted` or `WorkflowFailed` if the function returned.

**Why workflow code must be deterministic.** Replay works only if the same
history makes the code ask for the same steps. `time.Now()` would give a new
value on every replay. That is why `ctx.Now()` exists: it returns the time of
the newest history event consumed so far, which is the same on every replay.

**Try it**
1. Run `go test -run TestReplay -v`. Read `greetHistory()` in the test file: it
   builds a history by hand and replays it with no database at all.
2. In `TestReplayStopsAtFirstMissingResult`, change `[:3]` to `[:4]`. What new
   event does replay produce now? (None. Why?)
3. Remove the `s.cmdIndex < len(s.commands)` check in `executeWorkflow`. Which
   test fails?

**Check yourself**
- A workflow calls `ExecuteActivity(A)` and `ExecuteActivity(B)` before calling
  `Get` on either. What does history look like? (`TestParallelActivities` does this.)
- Why is `runtime.Goexit` used instead of returning an error? (The workflow
  code is the user's code. It cannot be asked to pass "please stop" errors up
  through every call.)

## 5. `store.go`: every SQL statement, and why it is safe

Each function is one short transaction. Read the comment at the top first.

**`claimSQL`.** The inner `SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1` picks
one ready row and locks it; other workers running the same query at the same
moment *skip* that row instead of waiting. The outer `UPDATE` writes our lease.
The `attempt` `CASE` counts an attempt that died with its worker: if an
activity task still has an owner when we claim it, the previous owner's lease
ran out.

**Fencing.** Look for `AND lease_owner = $2` in every write. The owner token is
new for every claim (`Worker.newOwner`). Picture this:

1. Worker A claims an activity, then freezes for 40 seconds (a long GC pause,
   a laptop going to sleep).
2. A's lease expires. Worker B claims the same task and finishes it.
3. A wakes up and tries to save its result.

Step 3 runs `DELETE FROM tasks WHERE id = 7 AND lease_owner = 'A/…'`. The row
is gone, or it now belongs to B, so 0 rows are deleted. A gets `errLostLease`
and its transaction rolls back. `TestZombieCommitRejected` plays this exact
story with a 300 ms lease.

**`commitWorkflowTask`.** It does the following in order:
1. Lock the run's row. Every writer of events does this first, so they queue up.
2. Check `max(seq)` against the last event the replay saw. If a result
   arrived in the meantime, the replay was based on old history: release the
   task, save nothing, return `errStale`. The next replay will see the new result.
3. Delete the task, fenced.
4. Insert the new events and the activity and timer tasks they ask for.
5. If the run ended, update its status.

All of it commits together or not at all. There is no moment where the event
exists but the task to run it does not.

**`appendResult`.** It is used for activity results and fired timers: it locks
the run, deletes the task (fenced), appends one event at `max(seq)+1`, and
asks for the workflow to run again (`enqueueWorkflowTaskSQL`, an upsert).

**Check yourself**
- Why does `commitWorkflowTask` lock the workflow row before reading `max(seq)`?
  What could happen between the read and the insert without the lock?
- `appendResult` skips adding the event when the run is no longer running.
  When can an activity finish after its run has ended?

## 6. `worker.go`: the loop

- `Run` starts `Concurrency` goroutines; each one calls `loop`.
- `loop`: claim, run the task, repeat; when nothing is ready, sleep for
  `PollInterval`. Tasks run with `context.WithoutCancel`, so Ctrl+C lets running
  work finish instead of cutting it off halfway.
- `runWorkflowTask`: load the history, replay, then `commitWorkflowTask`.
- `runActivityTask` decides between three outcomes: **completed** (save the
  result), **retry** (`retryActivity` sets `visible_at = now() + delay`), and
  **failed for good** (non-retryable, or out of attempts).
- `callActivity` gives the activity a context with a timeout, the
  `ActivityInfo` and a heartbeat function. `recover` turns a panic in an
  activity into a normal error that can be retried.

**Check yourself**
- Where does a retry wait? (Not in Go: the task row's `visible_at` is in the
  future. A worker can restart during the wait and nothing is lost.)
- An activity is registered with `StartToCloseTimeout: 5s`. Its worker is
  killed. When does another worker try it again, and what attempt number does
  it see?

## 7. `client.go` and `activity.go`

- `StartWorkflow` inserts the run, its `WorkflowStarted` event and the first
  workflow task in one transaction. `ON CONFLICT (id) DO NOTHING` makes it
  idempotent: starting `order-42` twice gives one run.
- `Run.Get` polls the run's status with growing waits (20 ms up to 500 ms).
- `IdempotencyKey` is `workflowID/seq`, the same on every retry of that one
  call. That is how "at-least-once" becomes "the card is charged once": the
  payment API sees the same key and ignores the repeat.

## 8. The tests and the crash test

Read `waypoint_test.go` from the bottom up. The lower tests are about safety:

| Test | Proves |
|---|---|
| `TestConcurrentClaimsNeverShareATask` | 20 goroutines claim 200 tasks and none is claimed twice (SKIP LOCKED) |
| `TestZombieCommitRejected` | a worker past its lease cannot save a result (fencing) |
| `TestNonDeterminismDetected` | changed code fails the run instead of misbehaving |
| `TestTimerSurvivesWorkerRestart` | a sleep fires with every worker stopped and later restarted |
| `TestMaxAttemptsExhausted`, `TestNonRetryableErrorFailsAtOnce`, `TestActivityRetriesThenSucceeds` | the retry rules |
| `TestWorkflowCompletes` | the exact event sequence, recorded-history replay, idempotent start |

`cmd/crashtest/main.go` is the end-to-end proof. Read `verify`: each SQL check
there is one promise from the README, written as a query.

## 9. Exercises (in rising difficulty)

1. Add a status filter (running / completed / failed) to the runs page in `cmd/waypoint/server.go`.
2. Add `ctx.GetLogger()` to `Context`, returning a logger that stays quiet
   during replay so log lines are not repeated.
3. Add **signals**: `client.Signal(id, name, payload)` writes a
   `SignalReceived` event and wakes the workflow; `ctx.WaitSignal(name)` in the
   workflow works like `Get`. (Hint: it is a new kind of command/result pair.)
4. Add **cancellation**: `client.Cancel(id)`.
5. Cache workflow state in memory between steps so long workflows do not
   replay their whole history every time. Keep replay as the fallback after a
   crash.

## 10. Questions an interviewer may ask

- *Why PostgreSQL and not Kafka or Redis?* One transaction can write the event,
  the next task and the status together. With a queue next to a database, you
  need an outbox or two-phase tricks to keep them in step.
- *What is exactly-once here?* The workflow's view: each step's result is
  recorded once and used once. Activities run at least once; idempotency keys
  make repeats harmless. True exactly-once side effects need the other system's help.
- *What does SKIP LOCKED cost you?* Ordering is only roughly by `visible_at`,
  and every worker polls the database. That is fine for thousands of tasks per
  second, not millions.
- *What is fencing, in one sentence?* A token that changes on every claim, so
  that a writer whose lease expired can no longer write.
- *Why is deterministic replay needed at all? Why not save a snapshot of the
  goroutine?* Go cannot serialize a running goroutine's stack. Replaying the
  code against saved results rebuilds the same state from the code itself.
