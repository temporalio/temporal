// Package workfltask provides helpers for WorkflowTask scheduling metadata.
//
// Root cause of #778: WorkflowTaskScheduledEvent history carries no
// ScheduleToStart timeout, so operators cannot tell whether a task was delayed
// by scheduling/backlog or by the worker. This helper computes the observable
// schedule-to-start gap and validates a configured timeout without changing
// the persisted event schema.
package workfltask

import (
	"errors"
	"fmt"
	"time"
)

// ErrInvalidTimeout is returned when a non-positive timeout is configured.
var ErrInvalidTimeout = errors.New("schedule-to-start timeout must be positive")

// ValidateScheduleToStartTimeout rejects zero/negative values early, at the
// point where the timeout would be attached to an event.
func ValidateScheduleToStartTimeout(d time.Duration) error {
	if d <= 0 {
		return fmt.Errorf("%w: got %s", ErrInvalidTimeout, d)
	}
	return nil
}

// ScheduleToStartGap returns the wall-clock gap between when a workflow task
// was scheduled and when it was started. A negative gap means the clocks are
// out of order and the value must not be compared against a timeout.
func ScheduleToStartGap(scheduledAt, startedAt time.Time) time.Duration {
	return startedAt.Sub(scheduledAt)
}

// ExceededScheduleToStart reports whether the observed gap exceeded the
// configured timeout. It is deliberately tolerant of a missing timeout (0):
// in that case the signal is not available and no timeout can be enforced.
func ExceededScheduleToStart(scheduledAt, startedAt time.Time, timeout time.Duration) (bool, error) {
	if timeout == 0 {
		return false, nil
	}
	if err := ValidateScheduleToStartTimeout(timeout); err != nil {
		return false, err
	}
	gap := ScheduleToStartGap(scheduledAt, startedAt)
	if gap < 0 {
		return false, fmt.Errorf("started_at precedes scheduled_at by %s", -gap)
	}
	return gap > timeout, nil
}
