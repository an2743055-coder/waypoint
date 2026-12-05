package waypoint

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Client starts workflows and reads their state.
type Client struct {
	db *DB
}

// NewClient creates a client on the given database.
func NewClient(db *DB) *Client { return &Client{db: db} }

// Run is a handle to one workflow run.
type Run struct {
	ID string
	c  *Client
}

// ErrNotFound is returned when no run has the given ID.
var ErrNotFound = errors.New("waypoint: run not found")

// StartWorkflow starts a run with the given ID. workflow is the workflow
// function (or its registered name) and args are its arguments after the context.
//
// The ID makes starting idempotent: if a run with this ID already exists,
// StartWorkflow returns a handle to it and starts nothing new. Use an ID that
// comes from your own data, such as "order-42".
func (c *Client) StartWorkflow(ctx context.Context, id string, workflow any, args ...any) (*Run, error) {
	if id == "" {
		return nil, errors.New("waypoint: workflow id is required")
	}
	if _, isName := workflow.(string); !isName {
		fn, err := checkSignature(workflow, wfContextType, "workflow")
		if err != nil {
			return nil, err
		}
		if want := fn.Type().NumIn() - 1; len(args) != want {
			return nil, fmt.Errorf("waypoint: %s takes %d argument(s), got %d", nameOf(workflow), want, len(args))
		}
	}
	name := nameOf(workflow)
	input, err := encodeArgs(args)
	if err != nil {
		return nil, fmt.Errorf("waypoint: encode input: %w", err)
	}

	tx, err := c.db.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `INSERT INTO workflows (id, type, status, input) VALUES ($1, $2, $3, $4::jsonb)
	                          ON CONFLICT (id) DO NOTHING`, id, name, StatusRunning, string(input))
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		return &Run{ID: id, c: c}, nil // already started earlier
	}
	started := workflowStartedPayload{WorkflowType: name, Input: input}
	if _, err := tx.Exec(ctx, `INSERT INTO events (workflow_id, seq, type, payload) VALUES ($1, 1, $2, $3::jsonb)`,
		id, EventWorkflowStarted, string(mustJSON(started))); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, enqueueWorkflowTaskSQL, id); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &Run{ID: id, c: c}, nil
}

// GetRun returns a handle to an existing run.
func (c *Client) GetRun(id string) *Run { return &Run{ID: id, c: c} }

// Get waits until the run ends. On success it stores the result in valuePtr
// (which may be nil); if the run failed it returns a *WorkflowError.
func (r *Run) Get(ctx context.Context, valuePtr any) error {
	wait := 20 * time.Millisecond
	for {
		var status string
		var result *string
		var errMsg *string
		err := r.c.db.pool.QueryRow(ctx, `SELECT status, result::text, error FROM workflows WHERE id = $1`, r.ID).
			Scan(&status, &result, &errMsg)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		switch status {
		case StatusCompleted:
			if valuePtr != nil && result != nil {
				return json.Unmarshal([]byte(*result), valuePtr)
			}
			return nil
		case StatusFailed:
			msg := ""
			if errMsg != nil {
				msg = *errMsg
			}
			return &WorkflowError{WorkflowID: r.ID, Message: msg}
		}
		sleepCtx(ctx, wait)
		if err := ctx.Err(); err != nil {
			return err
		}
		wait = min(wait*2, 500*time.Millisecond)
	}
}

// RunInfo is a run's state, as shown by Describe and ListRuns.
type RunInfo struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	Status    string          `json:"status"`
	Input     json.RawMessage `json:"input,omitempty"`
	Result    json.RawMessage `json:"result,omitempty"`
	Error     string          `json:"error,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
	UpdatedAt time.Time       `json:"updated_at"`
	Events    []Event         `json:"events,omitempty"`
	Tasks     []TaskInfo      `json:"tasks,omitempty"`
}

// TaskInfo is a task that is still waiting or running for a run.
type TaskInfo struct {
	ID             int64      `json:"id"`
	Kind           string     `json:"kind"`
	ActivityName   string     `json:"activity_name,omitempty"`
	EventSeq       int        `json:"event_seq,omitempty"`
	Attempt        int        `json:"attempt"`
	VisibleAt      time.Time  `json:"visible_at"`
	LeaseOwner     string     `json:"lease_owner,omitempty"`
	LeaseExpiresAt *time.Time `json:"lease_expires_at,omitempty"`
	LastError      string     `json:"last_error,omitempty"`
}

const runColumns = `id, type, status, coalesce(input::text, ''), coalesce(result::text, ''), coalesce(error, ''), created_at, updated_at`

func scanRun(row pgx.Row) (RunInfo, error) {
	var ri RunInfo
	var input, result string
	err := row.Scan(&ri.ID, &ri.Type, &ri.Status, &input, &result, &ri.Error, &ri.CreatedAt, &ri.UpdatedAt)
	if input != "" {
		ri.Input = json.RawMessage(input)
	}
	if result != "" {
		ri.Result = json.RawMessage(result)
	}
	return ri, err
}

// Describe returns a run with its full event history and its pending tasks.
func (c *Client) Describe(ctx context.Context, id string) (*RunInfo, error) {
	ri, err := scanRun(c.db.pool.QueryRow(ctx, `SELECT `+runColumns+` FROM workflows WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if ri.Events, err = c.db.loadEvents(ctx, id); err != nil {
		return nil, err
	}
	rows, err := c.db.pool.Query(ctx, `
		SELECT id, kind, coalesce(activity_name, ''), coalesce(event_seq, 0), attempt, visible_at,
		       coalesce(lease_owner, ''), lease_expires_at, coalesce(last_error, '')
		FROM tasks WHERE workflow_id = $1 ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var ti TaskInfo
		if err := rows.Scan(&ti.ID, &ti.Kind, &ti.ActivityName, &ti.EventSeq, &ti.Attempt, &ti.VisibleAt,
			&ti.LeaseOwner, &ti.LeaseExpiresAt, &ti.LastError); err != nil {
			return nil, err
		}
		ri.Tasks = append(ri.Tasks, ti)
	}
	return &ri, rows.Err()
}

// ListRuns returns the most recently updated runs, newest first.
func (c *Client) ListRuns(ctx context.Context, limit int) ([]RunInfo, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := c.db.pool.Query(ctx, `SELECT `+runColumns+` FROM workflows ORDER BY updated_at DESC, id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var runs []RunInfo
	for rows.Next() {
		ri, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		runs = append(runs, ri)
	}
	return runs, rows.Err()
}
