// Package demo holds example workflows used by the CLI and the crash test.
package demo

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/an2743055-coder/waypoint"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Order is the input of OrderWorkflow.
type Order struct {
	ID     string `json:"id"`
	Amount int    `json:"amount"` // in the smallest currency unit, e.g. paise or yen
	Email  string `json:"email"`
}

// OrderWorkflow charges a card, waits, and sends a receipt. If the worker
// dies during the 10-second wait, another worker picks the run up and the
// card is not charged twice.
func OrderWorkflow(ctx waypoint.Context, o Order) (string, error) {
	var receipt string
	if err := ctx.ExecuteActivity(ChargeCard, o.ID, o.Amount).Get(&receipt); err != nil {
		return "", err
	}
	ctx.Sleep(10 * time.Second)
	if err := ctx.ExecuteActivity(SendEmail, o.Email, "Thanks for your order. Receipt: "+receipt).Get(nil); err != nil {
		return "", err
	}
	return receipt, nil
}

// ChargeCard pretends to call a payment API that fails 30% of the time.
func ChargeCard(ctx context.Context, orderID string, amount int) (string, error) {
	if amount <= 0 {
		return "", waypoint.NonRetryable(fmt.Errorf("invalid amount %d", amount))
	}
	// A real payment API would get this key, so a repeated call is not charged twice.
	key := waypoint.IdempotencyKey(ctx)
	if rand.Float64() < 0.3 {
		return "", errors.New("payment gateway timeout (simulated)")
	}
	return "rcpt-" + key, nil
}

// SendEmail pretends to send an email.
func SendEmail(ctx context.Context, to, body string) error {
	time.Sleep(50 * time.Millisecond)
	return nil
}

// StepsWorkflow runs Step 1..steps one after another and returns their sum.
// The crash test uses it to count how often each step really ran.
func StepsWorkflow(ctx waypoint.Context, steps int) (int, error) {
	sum := 0
	for i := 1; i <= steps; i++ {
		var n int
		if err := ctx.ExecuteActivity(Step, i).Get(&n); err != nil {
			return 0, err
		}
		sum += n
	}
	return sum, nil
}

var pool *pgxpool.Pool

// Step simulates a little work, then records that it ran, keyed by its
// idempotency key. executions > 1 for a key means the step ran again after a crash.
func Step(ctx context.Context, i int) (int, error) {
	time.Sleep(time.Duration(20+rand.IntN(60)) * time.Millisecond)
	if pool == nil {
		return i, nil
	}
	_, err := pool.Exec(ctx, `INSERT INTO side_effects (key, executions) VALUES ($1, 1)
	                          ON CONFLICT (key) DO UPDATE SET executions = side_effects.executions + 1`,
		waypoint.IdempotencyKey(ctx))
	if err != nil {
		return 0, err
	}
	return i, nil
}

// Setup creates the side_effects table used by Step.
func Setup(ctx context.Context, db *waypoint.DB) error {
	pool = db.Pool()
	return db.WithMigrationLock(ctx, func() error {
		_, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS side_effects (key TEXT PRIMARY KEY, executions INT NOT NULL)`)
		return err
	})
}

// Register registers every demo workflow and activity on a worker.
func Register(w *waypoint.Worker) {
	w.RegisterWorkflow(OrderWorkflow)
	w.RegisterWorkflow(StepsWorkflow)
	w.RegisterActivity(ChargeCard, waypoint.RetryPolicy{
		InitialInterval: 500 * time.Millisecond, BackoffCoefficient: 2, MaxInterval: 10 * time.Second, MaxAttempts: 10,
	})
	w.RegisterActivity(SendEmail)
	w.RegisterWorkflow(LinkCheckWorkflow)
	w.RegisterActivity(CollectLinks, waypoint.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaxInterval: 5 * time.Second, MaxAttempts: 3})
	w.RegisterActivity(CheckLink, waypoint.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaxInterval: 5 * time.Second, MaxAttempts: 3})
	w.RegisterActivity(WriteLinkReport)
	// Short timeout, so a step lost in a crash is retried after 5 seconds.
	w.RegisterActivityWithOptions(Step, waypoint.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         waypoint.RetryPolicy{InitialInterval: 100 * time.Millisecond, BackoffCoefficient: 2, MaxInterval: 2 * time.Second},
	})
	registerLive(w)
}
