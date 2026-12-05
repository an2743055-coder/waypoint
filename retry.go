package waypoint

import (
	"math"
	"math/rand/v2"
	"time"
)

// RetryPolicy says how often and how fast a failed activity is tried again.
//
// A completely empty RetryPolicy means DefaultRetryPolicy. Once any field is
// set, MaxAttempts = 0 means "no limit".
type RetryPolicy struct {
	InitialInterval    time.Duration `json:"initial_interval"`    // delay cap before the 2nd attempt
	BackoffCoefficient float64       `json:"backoff_coefficient"` // how fast the cap grows
	MaxInterval        time.Duration `json:"max_interval"`        // largest cap
	MaxAttempts        int           `json:"max_attempts"`        // attempts before giving up; 0 = no limit
}

// DefaultRetryPolicy is used when an activity is registered without a policy.
var DefaultRetryPolicy = RetryPolicy{
	InitialInterval:    time.Second,
	BackoffCoefficient: 2,
	MaxInterval:        time.Minute,
	MaxAttempts:        5,
}

func (p RetryPolicy) normalized() RetryPolicy {
	if p == (RetryPolicy{}) {
		return DefaultRetryPolicy
	}
	if p.InitialInterval <= 0 {
		p.InitialInterval = DefaultRetryPolicy.InitialInterval
	}
	if p.BackoffCoefficient < 1 {
		p.BackoffCoefficient = DefaultRetryPolicy.BackoffCoefficient
	}
	if p.MaxInterval <= 0 {
		p.MaxInterval = DefaultRetryPolicy.MaxInterval
	}
	if p.MaxInterval < p.InitialInterval {
		p.MaxInterval = p.InitialInterval
	}
	return p
}

// DelayCap is the largest delay after the given failed attempt (1 = the first):
// min(MaxInterval, InitialInterval * BackoffCoefficient^(attempt-1)).
func (p RetryPolicy) DelayCap(attempt int) time.Duration {
	p = p.normalized()
	if attempt < 1 {
		attempt = 1
	}
	d := float64(p.InitialInterval) * math.Pow(p.BackoffCoefficient, float64(attempt-1))
	if math.IsInf(d, 0) || d > float64(p.MaxInterval) {
		return p.MaxInterval
	}
	return time.Duration(d)
}

// Delay picks a random delay between 0 and DelayCap(attempt) ("full jitter"),
// so that many tasks failing together do not all retry in the same instant.
func (p RetryPolicy) Delay(attempt int) time.Duration {
	limit := p.DelayCap(attempt)
	return time.Duration(rand.Int64N(int64(limit) + 1))
}

// ActivityOptions are the per-activity settings, chosen at registration.
type ActivityOptions struct {
	// StartToCloseTimeout is the longest one attempt may run. It is also the
	// lease length, unless HeartbeatTimeout is set. Default 30 seconds.
	StartToCloseTimeout time.Duration `json:"start_to_close_timeout"`
	// HeartbeatTimeout, when set, makes the lease this short: a long activity
	// must call Heartbeat at least this often to keep it.
	HeartbeatTimeout time.Duration `json:"heartbeat_timeout,omitempty"`
	RetryPolicy      RetryPolicy   `json:"retry_policy"`
}

func (o ActivityOptions) normalized() ActivityOptions {
	if o.StartToCloseTimeout <= 0 {
		o.StartToCloseTimeout = 30 * time.Second
	}
	o.RetryPolicy = o.RetryPolicy.normalized()
	return o
}

func (o ActivityOptions) lease() time.Duration {
	if o.HeartbeatTimeout > 0 {
		return o.HeartbeatTimeout
	}
	return o.StartToCloseTimeout
}
