package waypoint

// store.go holds every SQL statement the engine runs. Each function is one
// short transaction. Two ideas keep it safe when workers crash or stall:
//
//   - Fencing: a worker may only finish a task it still owns. Every write ends
//     with "WHERE id = $1 AND lease_owner = $2", and the owner token is new for
//     every claim. A worker whose lease ran out (a "zombie") touches 0 rows and
//     its result is thrown away.
//   - Locking the workflow row first: every transaction that adds events to a
//     run starts with SELECT ... FOR NO KEY UPDATE on that run, so two of them
//     never interleave.

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// task is one claimed row of the tasks table.
type task struct {
	id           int64
	workflowID   string
	kind         string
	activityName string
	eventSeq     int
	attempt      int
	payload      json.RawMessage
	owner        string // lease token used for fencing
}

// finalState is set when a workflow task ends the run.
type finalState struct {
	status string
	result json.RawMessage
	errMsg string
}

// claimSQL leases the oldest ready task. FOR UPDATE SKIP LOCKED lets many
// workers poll at once: each one skips rows another is busy claiming, so no
// two workers get the same task and nobody waits on a lock.
//
// A task is ready when its visible_at has passed (timers and retry delays set
// it in the future) and nobody holds a live lease on it. An activity task that
// still has an owner was claimed before and its lease ran out: that attempt
// died with its worker, so it counts as used.
const claimSQL = `
UPDATE tasks SET
  lease_owner = $1,
  lease_expires_at = now() + make_interval(secs => CASE WHEN kind = 'activity'
                                                   THEN (payload->>'lease_ms')::float8 / 1000
                                                   ELSE $2::float8 END),
  attempt = CASE WHEN kind = 'activity' AND lease_owner IS NOT NULL THEN attempt + 1 ELSE attempt END
WHERE id = (
  SELECT id FROM tasks
  WHERE visible_at <= now() AND (lease_expires_at IS NULL OR lease_expires_at < now())
  ORDER BY visible_at
  FOR UPDATE SKIP LOCKED
  LIMIT 1)
RETURNING id, workflow_id, kind, coalesce(activity_name, ''), coalesce(event_seq, 0), attempt, payload::text`

// claimTask returns the next ready task, or nil when there is none.
func (db *DB) claimTask(ctx context.Context, owner string, workflowLease time.Duration) (*task, error) {
	t := &task{owner: owner}
	var payload string
	err := db.pool.QueryRow(ctx, claimSQL, owner, workflowLease.Seconds()).Scan(
		&t.id, &t.workflowID, &t.kind, &t.activityName, &t.eventSeq, &t.attempt, &payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	t.payload = json.RawMessage(payload)
	return t, nil
}

// enqueueWorkflowTaskSQL asks for the workflow to be advanced. There is at
// most one workflow task per run, so a second request just makes the existing
// one ready now.
const enqueueWorkflowTaskSQL = `
INSERT INTO tasks (workflow_id, kind) VALUES ($1, 'workflow')
ON CONFLICT (workflow_id) WHERE kind = 'workflow'
DO UPDATE SET visible_at = LEAST(tasks.visible_at, now())`

// loadRun reads a run's type, status and full history.
func (db *DB) loadRun(ctx context.Context, id string) (wfType, status string, history []Event, err error) {
	err = db.pool.QueryRow(ctx, `SELECT type, status FROM workflows WHERE id = $1`, id).Scan(&wfType, &status)
	if err != nil {
		return "", "", nil, err
	}
	history, err = db.loadEvents(ctx, id)
	return wfType, status, history, err
}

func (db *DB) loadEvents(ctx context.Context, id string) ([]Event, error) {
	rows, err := db.pool.Query(ctx,
		`SELECT seq, type, payload::text, created_at FROM events WHERE workflow_id = $1 ORDER BY seq`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var events []Event
	for rows.Next() {
		var ev Event
		var payload string
		if err := rows.Scan(&ev.Seq, &ev.Type, &payload, &ev.CreatedAt); err != nil {
			return nil, err
		}
		ev.Payload = json.RawMessage(payload)
		events = append(events, ev)
	}
	return events, rows.Err()
}

// lockRun locks the run's row for the rest of the transaction and returns its status.
func lockRun(ctx context.Context, tx pgx.Tx, id string) (string, error) {
	var status string
	err := tx.QueryRow(ctx, `SELECT status FROM workflows WHERE id = $1 FOR NO KEY UPDATE`, id).Scan(&status)
	return status, err
}

// commitWorkflowTask saves what one replay of the workflow decided, all at once:
// the new events, the activity and timer tasks they ask for, and the final
// status if the run ended. lastSeq is the last event the replay saw.
func (db *DB) commitWorkflowTask(ctx context.Context, t *task, lastSeq int, events []newEvent, final *finalState) error {
	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if _, err := lockRun(ctx, tx, t.workflowID); err != nil {
		return err
	}

	// A result may have arrived while we were replaying. Our decisions are
	// based on old history, so release the task and let it run again.
	var maxSeq int
	if err := tx.QueryRow(ctx, `SELECT coalesce(max(seq), 0) FROM events WHERE workflow_id = $1`, t.workflowID).Scan(&maxSeq); err != nil {
		return err
	}
	if maxSeq != lastSeq {
		tag, err := tx.Exec(ctx, `UPDATE tasks SET lease_owner = NULL, lease_expires_at = NULL, visible_at = now()
		                          WHERE id = $1 AND lease_owner = $2`, t.id, t.owner)
		if err != nil {
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return errLostLease
		}
		return errStale
	}

	// Fence: finish the task only if we still own it.
	tag, err := tx.Exec(ctx, `DELETE FROM tasks WHERE id = $1 AND lease_owner = $2`, t.id, t.owner)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errLostLease
	}

	for i, ev := range events {
		seq := lastSeq + 1 + i
		if _, err := tx.Exec(ctx, `INSERT INTO events (workflow_id, seq, type, payload) VALUES ($1, $2, $3, $4::jsonb)`,
			t.workflowID, seq, ev.Type, string(ev.Payload)); err != nil {
			return err
		}
		if final != nil {
			continue // the run is over: work it started but did not wait for is not run
		}
		switch ev.Type {
		case EventActivityScheduled:
			a := ev.activity
			p := activityTaskPayload{Args: a.Args, LeaseMs: a.Options.lease().Milliseconds(), Options: a.Options}
			if _, err := tx.Exec(ctx, `INSERT INTO tasks (workflow_id, kind, activity_name, event_seq, payload)
			                           VALUES ($1, 'activity', $2, $3, $4::jsonb)`,
				t.workflowID, a.Name, seq, string(mustJSON(p))); err != nil {
				return err
			}
		case EventTimerStarted:
			if _, err := tx.Exec(ctx, `INSERT INTO tasks (workflow_id, kind, event_seq, visible_at)
			                           VALUES ($1, 'timer', $2, now() + make_interval(secs => $3::float8 / 1000))`,
				t.workflowID, seq, float64(ev.timerMs)); err != nil {
				return err
			}
		}
	}

	if final != nil {
		var result any
		if final.result != nil {
			result = string(final.result)
		}
		if _, err := tx.Exec(ctx, `UPDATE workflows SET status = $2, result = $3::jsonb, error = NULLIF($4, ''), updated_at = now()
		                           WHERE id = $1`, t.workflowID, final.status, result, final.errMsg); err != nil {
			return err
		}
	} else if _, err := tx.Exec(ctx, `UPDATE workflows SET updated_at = now() WHERE id = $1`, t.workflowID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// appendResult finishes an activity or timer task: it deletes the task (if we
// still own it), adds one result event to the history and asks for the
// workflow to be advanced.
func (db *DB) appendResult(ctx context.Context, t *task, eventType string, payload []byte) error {
	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	status, err := lockRun(ctx, tx, t.workflowID)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `DELETE FROM tasks WHERE id = $1 AND lease_owner = $2`, t.id, t.owner)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errLostLease
	}
	if status == StatusRunning {
		if _, err := tx.Exec(ctx, `INSERT INTO events (workflow_id, seq, type, payload)
		                           SELECT $1, coalesce(max(seq), 0) + 1, $2, $3::jsonb FROM events WHERE workflow_id = $1`,
			t.workflowID, eventType, string(payload)); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, enqueueWorkflowTaskSQL, t.workflowID); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// retryActivity puts a failed activity back in the queue for a later attempt.
func (db *DB) retryActivity(ctx context.Context, t *task, delay time.Duration, lastErr string) error {
	tag, err := db.pool.Exec(ctx, `
		UPDATE tasks SET attempt = attempt + 1, visible_at = now() + make_interval(secs => $3::float8),
		                 lease_owner = NULL, lease_expires_at = NULL, last_error = $4
		WHERE id = $1 AND lease_owner = $2`, t.id, t.owner, delay.Seconds(), lastErr)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errLostLease
	}
	return nil
}

// releaseTask gives a task back without finishing it, ready again after the given delay.
func (db *DB) releaseTask(ctx context.Context, t *task, after time.Duration) error {
	_, err := db.pool.Exec(ctx, `
		UPDATE tasks SET lease_owner = NULL, lease_expires_at = NULL, visible_at = now() + make_interval(secs => $3::float8)
		WHERE id = $1 AND lease_owner = $2`, t.id, t.owner, after.Seconds())
	return err
}

// extendLease pushes the lease forward. It reports false if the lease was already lost.
func (db *DB) extendLease(ctx context.Context, t *task, d time.Duration) (bool, error) {
	tag, err := db.pool.Exec(ctx, `
		UPDATE tasks SET lease_expires_at = now() + make_interval(secs => $3::float8)
		WHERE id = $1 AND lease_owner = $2`, t.id, t.owner, d.Seconds())
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// deleteTask drops a task that has nothing left to do (its run already ended).
func (db *DB) deleteTask(ctx context.Context, t *task) error {
	_, err := db.pool.Exec(ctx, `DELETE FROM tasks WHERE id = $1 AND lease_owner = $2`, t.id, t.owner)
	return err
}
