package demo

import (
	"context"
	"os"
	"time"

	"github.com/an2743055-coder/waypoint"
)

// LiveInput is the input of LiveDemoWorkflow.
type LiveInput struct {
	Steps  int `json:"steps"`
	StepMs int `json:"step_ms"` // how long each step takes
}

// StepReport says which worker process ran a step.
type StepReport struct {
	Step   int    `json:"step"`
	Worker string `json:"worker"`
	PID    int    `json:"pid"`
}

// LiveDemoWorkflow runs in.Steps slow steps one after another and returns
// who ran each one. The live demo page (waypoint demo) starts it and lets a
// visitor kill the worker process in the middle.
func LiveDemoWorkflow(ctx waypoint.Context, in LiveInput) ([]StepReport, error) {
	reports := make([]StepReport, 0, in.Steps)
	for i := 1; i <= in.Steps; i++ {
		var r StepReport
		if err := ctx.ExecuteActivity(LiveStep, i, in.StepMs).Get(&r); err != nil {
			return reports, err
		}
		reports = append(reports, r)
	}
	return reports, nil
}

// LiveStep stands in for a real call that takes stepMs. It waits, records its
// side effect under its idempotency key (side_effects.executions counts how
// often that really happened), and reports which worker ran it.
func LiveStep(ctx context.Context, step, stepMs int) (StepReport, error) {
	select {
	case <-time.After(time.Duration(stepMs) * time.Millisecond):
	case <-ctx.Done():
		return StepReport{}, ctx.Err()
	}
	if pool != nil {
		_, err := pool.Exec(ctx, `INSERT INTO side_effects (key, executions) VALUES ($1, 1)
		                          ON CONFLICT (key) DO UPDATE SET executions = side_effects.executions + 1`,
			waypoint.IdempotencyKey(ctx))
		if err != nil {
			return StepReport{}, err
		}
	}
	info, _ := waypoint.GetActivityInfo(ctx)
	return StepReport{Step: step, Worker: info.Worker, PID: os.Getpid()}, nil
}

// LiveStepTimeout is LiveStep's StartToCloseTimeout, and so its lease: when
// the worker running a step is killed, another worker takes the step over at
// most this long after the step started.
const LiveStepTimeout = 4 * time.Second

func registerLive(w *waypoint.Worker) {
	w.RegisterWorkflow(LiveDemoWorkflow)
	w.RegisterActivityWithOptions(LiveStep, waypoint.ActivityOptions{
		StartToCloseTimeout: LiveStepTimeout,
		RetryPolicy:         waypoint.RetryPolicy{InitialInterval: 200 * time.Millisecond, BackoffCoefficient: 2, MaxInterval: 2 * time.Second},
	})
}
