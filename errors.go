package waypoint

import (
	"errors"
	"fmt"
)

// ErrNonDeterministic means the workflow code no longer matches its saved
// history: it asked for different steps, in a different order, than last time.
var ErrNonDeterministic = errors.New("waypoint: non-deterministic workflow code")

// Internal outcomes of a commit attempt.
var (
	errLostLease = errors.New("waypoint: lease lost; result discarded")
	errStale     = errors.New("waypoint: new events arrived; task released for a fresh run")
)

type nonRetryableError struct{ err error }

func (e *nonRetryableError) Error() string { return e.err.Error() }
func (e *nonRetryableError) Unwrap() error { return e.err }

// NonRetryable marks an activity error as final: the activity is not tried
// again, and the workflow receives the error at once (for example "card declined").
func NonRetryable(err error) error {
	if err == nil {
		return nil
	}
	return &nonRetryableError{err: err}
}

// IsNonRetryable reports whether err was wrapped with NonRetryable.
func IsNonRetryable(err error) bool {
	var n *nonRetryableError
	return errors.As(err, &n)
}

// ActivityError is what workflow code receives when an activity has failed
// for good: after its last allowed attempt, or with a non-retryable error.
type ActivityError struct {
	Activity string
	Message  string
	Attempts int
}

func (e *ActivityError) Error() string {
	return fmt.Sprintf("activity %s failed after %d attempt(s): %s", e.Activity, e.Attempts, e.Message)
}

// WorkflowError is returned by Run.Get when the run failed.
type WorkflowError struct {
	WorkflowID string
	Message    string
}

func (e *WorkflowError) Error() string {
	return fmt.Sprintf("workflow %s failed: %s", e.WorkflowID, e.Message)
}
