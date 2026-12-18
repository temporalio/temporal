package backoff

import (
	"context"
	"errors"
	"time"
)

// StageDeadline computes the latest permitted deadline for one external
// operation while reserving time for later stages. It never extends the
// parent deadline. The caller supplies now so arithmetic is testable.
func StageDeadline(now, parent time.Time, cap, reserve time.Duration) (time.Time, error) {
	if now.IsZero() || parent.IsZero() || cap <= 0 || reserve < 0 {
		return time.Time{}, errors.New("invalid stage deadline inputs")
	}
	latest := parent.Add(-reserve)
	if !latest.After(now) {
		return time.Time{}, context.DeadlineExceeded
	}
	capped := now.Add(cap)
	if capped.Before(latest) { return capped, nil }
	return latest, nil
}

// WithStageDeadline derives a context for activity/server-side I/O. The
// caller must cancel it promptly and the operation must honor cancellation.
func WithStageDeadline(parent context.Context, cap, reserve time.Duration) (context.Context, context.CancelFunc, error) {
	if err := parent.Err(); err != nil { return nil,nil,err }
	deadline, ok := parent.Deadline()
	if !ok { return nil,nil,errors.New("stage requires a parent deadline") }
	d, err := StageDeadline(time.Now(),deadline,cap,reserve)
	if err != nil { return nil,nil,err }
	ctx,cancel := context.WithDeadline(parent,d)
	return ctx,cancel,nil
}
