package waypoint

import (
	"encoding/json"
	"time"
)

// Event types. Events are never changed or deleted once written.
const (
	EventWorkflowStarted   = "WorkflowStarted"
	EventActivityScheduled = "ActivityScheduled"
	EventActivityCompleted = "ActivityCompleted"
	EventActivityFailed    = "ActivityFailed"
	EventTimerStarted      = "TimerStarted"
	EventTimerFired        = "TimerFired"
	EventWorkflowCompleted = "WorkflowCompleted"
	EventWorkflowFailed    = "WorkflowFailed"
)

// Run statuses.
const (
	StatusRunning   = "running"
	StatusCompleted = "completed"
	StatusFailed    = "failed"
)

// Task kinds.
const (
	kindWorkflow = "workflow"
	kindActivity = "activity"
	kindTimer    = "timer"
)

// Event is one saved fact about a run. A run's history is its events in seq order.
type Event struct {
	Seq       int             `json:"seq"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

// Event payloads, stored as JSON in events.payload.

type workflowStartedPayload struct {
	WorkflowType string          `json:"workflow_type"`
	Input        json.RawMessage `json:"input"`
}

type activityScheduledPayload struct {
	Name    string          `json:"name"`
	Args    json.RawMessage `json:"args"`
	Options ActivityOptions `json:"options"`
}

// activityResultPayload is used by both ActivityCompleted and ActivityFailed.
type activityResultPayload struct {
	ScheduledSeq int             `json:"scheduled_seq"`
	Result       json.RawMessage `json:"result,omitempty"`
	Error        string          `json:"error,omitempty"`
	Attempts     int             `json:"attempts"`
}

type timerStartedPayload struct {
	DurationMs int64 `json:"duration_ms"`
}

type timerFiredPayload struct {
	ScheduledSeq int `json:"scheduled_seq"`
}

type workflowCompletedPayload struct {
	Result json.RawMessage `json:"result"`
}

type workflowFailedPayload struct {
	Error string `json:"error"`
}

// activityTaskPayload is stored in tasks.payload for activity tasks.
type activityTaskPayload struct {
	Args    json.RawMessage `json:"args"`
	LeaseMs int64           `json:"lease_ms"`
	Options ActivityOptions `json:"options"`
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
