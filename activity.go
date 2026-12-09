package waypoint

import (
	"context"
	"fmt"
)

// ActivityInfo describes the activity attempt that is running.
type ActivityInfo struct {
	WorkflowID   string
	ActivityName string
	ScheduledSeq int    // seq of the ActivityScheduled event; stays the same across retries
	Attempt      int    // 1 for the first try
	Worker       string // identity of the worker running this attempt
}

type activityEnvKey struct{}

type activityEnv struct {
	info      ActivityInfo
	heartbeat func() error
}

func activityEnvFrom(ctx context.Context) (*activityEnv, bool) {
	env, ok := ctx.Value(activityEnvKey{}).(*activityEnv)
	return env, ok
}

// GetActivityInfo returns information about the current activity attempt.
// ok is false when ctx does not belong to an activity.
func GetActivityInfo(ctx context.Context) (info ActivityInfo, ok bool) {
	env, ok := activityEnvFrom(ctx)
	if !ok {
		return ActivityInfo{}, false
	}
	return env.info, true
}

// IdempotencyKey is a key that is the same for every attempt of this activity
// call and different for every other call, such as "order-42/5".
//
// Activities run at least once: a worker can crash after doing the work but
// before saving the result, and then the activity runs again. Send this key
// to the outside system (most payment APIs accept one) so that it can ignore
// the repeat.
func IdempotencyKey(ctx context.Context) string {
	env, ok := activityEnvFrom(ctx)
	if !ok {
		return ""
	}
	return fmt.Sprintf("%s/%d", env.info.WorkflowID, env.info.ScheduledSeq)
}

// Heartbeat tells the engine that a long activity is still alive and extends
// its lease. Activities registered with a HeartbeatTimeout must call it more
// often than that timeout. If the lease was already lost, the activity's
// context is cancelled and Heartbeat returns an error.
func Heartbeat(ctx context.Context) error {
	env, ok := activityEnvFrom(ctx)
	if !ok {
		return nil
	}
	return env.heartbeat()
}
