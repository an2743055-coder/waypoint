# Waypoint

[![ci](https://github.com/an2743055-coder/waypoint/actions/workflows/ci.yml/badge.svg)](https://github.com/an2743055-coder/waypoint/actions/workflows/ci.yml)

A small durable workflow engine in Go, backed by PostgreSQL.

You write a workflow as plain Go code. Waypoint saves every finished step as an
event. If a worker crashes halfway, another worker replays the saved history
and carries on from the last finished step: work already done is not lost and
not repeated in the workflow.

```go
func OrderWorkflow(ctx waypoint.Context, o Order) (string, error) {
    var receipt string
    if err := ctx.ExecuteActivity(ChargeCard, o.ID, o.Amount).Get(&receipt); err != nil {
        return "", err
    }
    ctx.Sleep(10 * time.Second) // a durable timer: survives restarts
    err := ctx.ExecuteActivity(SendEmail, o.Email, "Receipt: "+receipt).Get(nil)
    return receipt, err
}
```

Kill the worker during the 10-second sleep, start a new one, and the run
finishes without charging the card again.

It is built to learn how engines like Temporal work inside: event sourcing,
deterministic replay, leases and fencing. The engine is about 1,600 lines of Go
(with comments) and has no dependencies besides pgx. It is a learning-scale
engine, not a replacement for Temporal: see [Limits](#limits).

## Live demo

![The live demo after a run: worker-2 was killed during step 2, worker-1 finished the run, and every check passed](docs/demo.png)

`waypoint demo` serves a page where you start a run of 8 steps, kill the worker
process that is running it, and watch another worker take the run over once the
dead worker's lease runs out. When the run ends, the page checks the database:
every step recorded exactly once, every side effect done, and nothing written by
the killed process after it died. To run it on your machine you only need Docker:

```sh
git clone https://github.com/an2743055-coder/waypoint.git
cd waypoint
docker compose up --build        # then open http://localhost:8080
```

`waypoint demo -selftest` does the same without a browser (CI runs it on every
push), and `waypoint demo -check <url>` runs it against a demo that is already
deployed. [deploy/RUNBOOK.md](deploy/RUNBOOK.md) explains how to host it for free.

## Proof: the crash test

`cmd/crashtest` starts 4 worker processes and 1,000 workflows of 10 steps each,
then kills a random worker with no warning every 3 seconds and starts a fresh
one. When everything is done it checks the database:

```
crashtest: 1000 runs x 10 steps, 4 workers x 8, killing one every 3s
  [ok  ] 1000/1000 runs completed
  [ok  ] 0 runs with a wrong result (want 55 each)
  [ok  ] 0 histories with a lost, doubled or out-of-order step
  [ok  ] 10000/10000 steps produced their side effect
  [ok  ] 0 tasks left in the queue

  workers killed:       8
  steps re-executed:    3 of 10000 (0.03%) - at-least-once, caught by the idempotency key
  time:                 28.6s
  throughput:           350 steps/s
PASS
```

Measured on a Windows laptop with PostgreSQL 17 in Docker; each step sleeps
20–80 ms to act like a real call. Every run so far has passed. Across four runs
with kills, throughput was 344–350 steps/s and 0–6 steps of 10,000 ran a second
time. Across four runs without kills it was 307–450 steps/s: on a laptop that is
busy with other work, the background load moves this number more than the kills
do. The test is about correctness, not speed. CI runs a 500-run version of it on
every push.

## Quick start

### With Docker only

From a fresh clone:

```sh
docker compose up --build -d --wait                       # PostgreSQL + the live demo on :8080
docker compose exec demo waypoint start -workflow order -wait
docker compose exec demo waypoint show <run-id>           # the run's full history
docker compose down -v                                    # stop and delete everything
```

The order workflow charges a pretend card (it fails 30% of the time, so you
will often see retries in the history), sleeps 10 seconds on a durable timer,
and sends a pretend receipt. The demo's two workers run it. If port 8080 or
5433 is taken, set `DEMO_PORT` or `POSTGRES_PORT` before `docker compose up`.

### With Go

You need Go 1.25 or newer and Docker. Here you run the worker yourself, so you
can kill it.

```sh
docker compose up -d postgres          # only PostgreSQL, on localhost:5433
go build -o bin/waypoint ./cmd/waypoint

bin/waypoint worker                    # terminal 1
bin/waypoint start -workflow order -wait   # terminal 2
bin/waypoint show <run-id>             # the run's full history
bin/waypoint server                    # history page on http://localhost:8080
```

Try it: start an order, kill the worker (Ctrl+C or close the terminal) during
the 10-second sleep, start the worker again, and watch the run finish.

A real job to try the same way: check every link on a website or in a local
HTML file, one link every 2 seconds, with a Markdown report at the end. Kill the
worker halfway; the new one continues from the next unchecked link.

```sh
bin/waypoint start -workflow links -sources "https://yeager.in,resume.html"
```

```sh
# Tests (each test uses its own schema)
WAYPOINT_TEST_DATABASE_URL="postgres://waypoint:waypoint@localhost:5433/waypoint?sslmode=disable" go test ./...

# Crash test
go build -o bin/crashtest ./cmd/crashtest
bin/crashtest -bin bin/waypoint
```

## How it works

Everything lives in three tables:

| Table | Holds |
|---|---|
| `workflows` | one row per run: type, status, input, result |
| `events` | each run's history, append-only, key `(workflow_id, seq)` |
| `tasks` | the queue: work that is ready, or will be ready at `visible_at` |

A task is one of three kinds:

- **workflow**: replay the run's history through the workflow code and save the new steps it asks for;
- **activity**: run one activity attempt;
- **timer**: fire a durable sleep. It is a task whose `visible_at` is in the future.

Workers poll the tasks table. The life of a run:

```
StartWorkflow ──> WorkflowStarted + workflow task
workflow task ──> replay: code asks for ChargeCard ──> ActivityScheduled + activity task
activity task ──> run ChargeCard ──> ActivityCompleted + workflow task
workflow task ──> replay: ChargeCard result is in history; code asks for Sleep ──> TimerStarted + timer task (visible in 10s)
timer task    ──> TimerFired + workflow task
...           ──> WorkflowCompleted
```

### The safety rules

1. **Claiming with `FOR UPDATE SKIP LOCKED`.** Many workers poll at the same
   time; each skips rows that another is claiming, so no task goes to two
   workers and nobody waits on a lock.
2. **Leases.** A claim sets `lease_expires_at`. If the worker dies, the lease
   runs out and another worker claims the task again. Long activities can
   extend their lease with `waypoint.Heartbeat`.
3. **Fencing.** Every claim gets a new owner token. Finishing a task is
   `DELETE ... WHERE id = $1 AND lease_owner = $2` in the same transaction that
   writes the result. A worker that stalled past its lease (a "zombie") deletes
   0 rows, and its result is thrown away.
4. **One writer per run.** Every transaction that adds events locks the run's
   row first, and `(workflow_id, seq)` is the primary key, so two writers can
   never both add event #5.
5. **Stale replays are retried.** If a result arrives while a worker is
   replaying, the commit sees that the history grew, saves nothing, and puts
   the workflow task back.
6. **Deterministic replay.** Workflow code is re-run from the top on every
   step, and each step it asks for is matched against history. If deployed code
   asks for different steps than the history recorded, the run fails with
   `ErrNonDeterministic` instead of doing something wrong.

### What you get

- **Workflows:** each step's result is used exactly once. A finished step is
  never repeated in the workflow's logic.
- **Activities:** run at least once. A worker can die after charging a card but
  before saving the result. `waypoint.IdempotencyKey(ctx)` gives a key that is
  the same on every retry of that call; pass it to the outside system so it can
  ignore the repeat.
- **Retries** with exponential backoff and full jitter, per activity:
  `RetryPolicy{InitialInterval, BackoffCoefficient, MaxInterval, MaxAttempts}`.
  `waypoint.NonRetryable(err)` fails at once (for example "card declined").
- **Replay tests:** `waypoint.Replay(workflowFn, history)` checks new code
  against recorded histories (`waypoint show <id> -json`) without a database.

### Rules for workflow code

Workflow code must make the same choices every time it is replayed:

- use `ctx.Now()`, not `time.Now()`; use `ctx.Sleep`, not `time.Sleep`;
- no random numbers, network calls, or file I/O: put those in activities;
- do not start goroutines inside a workflow; start several activities and
  then `Get` them to run steps in parallel.

## Limits

Waypoint is a learning-scale engine. It shows how durable execution works and
proves its core guarantees under crashes, but it is not a Temporal
replacement and has not been run in production. What it does not do:

- **No workflow cache.** Every step replays the whole history from the start,
  so a run with thousands of steps gets slower with each one. Temporal keeps
  workflows in memory between steps and replays only after a crash.
- **No signals, queries, cancellation, child workflows, `continue-as-new`,
  schedules or versioning API.** Changing a workflow's code under running
  runs is only detected (`ErrNonDeterministic`), not supported.
- **No task queues.** Any worker that registered a function may run it;
  you cannot route work to particular machines.
- **One PostgreSQL database is the queue and the history.** Workers poll it
  (every 200 ms when idle, by default), so it does not scale past what one
  database can take, and an idle worker reacts to new work after up to one
  poll interval. Timers fire with the same granularity.
- **Activities run at least once.** Exactly-once effects need the outside
  system to honour `waypoint.IdempotencyKey`.
- **No retention or archiving.** Histories stay until you delete them (the
  live demo deletes its own runs after an hour).
- **No authentication, encryption of payloads, or multi-tenancy.** The
  history page (`waypoint server`) is for your own machine. The live demo is
  built to be public, but it has no accounts, only rate limits.
- **Determinism is checked at replay time, not at compile time.** Nothing
  stops workflow code from calling `time.Now()`; the rules below are on you.
- **Tested on PostgreSQL 17 only**, on Linux (CI) and Windows.

## Layout

```
schema.sql      the three tables
db.go           connect and migrate
store.go        every SQL statement: claim, commit, append, retry, fencing
replay.go       running workflow code against history
worker.go       the polling loop, activity attempts, retries
client.go       StartWorkflow, Run.Get, Describe, ListRuns
registry.go     function names, argument and result encoding
retry.go        RetryPolicy and ActivityOptions
demo/           example workflows, including the live demo's
cmd/waypoint    CLI, history web page and live demo (livedemo.go, livedemo.html)
cmd/crashtest   the crash test
deploy/         hosting the live demo: a VM with Caddy, or Render (RUNBOOK.md)
docs/WALKTHROUGH.md   a guided tour of the code
```

## Releases

Binaries of `waypoint` and `crashtest` for Linux, macOS and Windows are on the
[releases page](https://github.com/an2743055-coder/waypoint/releases). Pushing
a `v*` tag builds them in CI (`.github/workflows/release.yml`), with the notes
from `docs/releases/`.
