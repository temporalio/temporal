package queues

import (
	"errors"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/persistence"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/service/history/tasks"
)

var _ Executable = (*chasmMemoryTimerExecutable)(nil)

// chasmMemoryTimerRetryPolicy retries a CHASM memory timer for about a second and a half.
var chasmMemoryTimerRetryPolicy = backoff.NewExponentialRetryPolicy(100 * time.Millisecond).
	WithMaximumInterval(time.Second).
	WithMaximumAttempts(5)

type (
	chasmMemoryTimerExecutable struct {
		Executable
		timerTask *tasks.ChasmMemoryTimerTask
	}

	// ChasmMemoryTimerPreLockError marks an error a CHASM memory timer hit before it locked the
	// execution.
	ChasmMemoryTimerPreLockError struct {
		Err error
	}
)

// NewChasmMemoryTimerPreLockError wraps err in a [ChasmMemoryTimerPreLockError]. It returns nil for
// a nil err.
func NewChasmMemoryTimerPreLockError(err error) error {
	if err == nil {
		return nil
	}
	return &ChasmMemoryTimerPreLockError{Err: err}
}

func (e *ChasmMemoryTimerPreLockError) Error() string {
	return e.Err.Error()
}

func (e *ChasmMemoryTimerPreLockError) Unwrap() error {
	return e.Err
}

func newChasmMemoryTimerExecutable(
	executable Executable,
	timerTask *tasks.ChasmMemoryTimerTask,
) *chasmMemoryTimerExecutable {
	return &chasmMemoryTimerExecutable{
		Executable: executable,
		timerTask:  timerTask,
	}
}

// IsRetryableError retries a [ChasmMemoryTimerPreLockError], since the in-memory work is still
// pending, unless the namespace is gone or the shard moved. An error after the execution lock is
// taken usually reloads mutable state, which drops the in-memory work, so it isn't retried. When the
// retries run out, the work stays pending without a timer; the next transition on the execution
// picks it up.
func (e *chasmMemoryTimerExecutable) IsRetryableError(err error) bool {
	if !errors.As(err, new(*ChasmMemoryTimerPreLockError)) {
		return false
	}
	return !errors.As(err, new(*serviceerror.NamespaceNotFound)) &&
		!errors.As(err, new(*persistence.ShardOwnershipLostError)) &&
		!errors.As(err, new(*serviceerrors.ShardOwnershipLost))
}

// HandleErr returns a retryable error as is, so the retry sees it.
func (e *chasmMemoryTimerExecutable) HandleErr(err error) error {
	if e.IsRetryableError(err) {
		return err
	}
	return e.Executable.HandleErr(err)
}

func (e *chasmMemoryTimerExecutable) RetryPolicy() backoff.RetryPolicy {
	return chasmMemoryTimerRetryPolicy
}

func (e *chasmMemoryTimerExecutable) Abort() {
}

func (e *chasmMemoryTimerExecutable) Cancel() {
	e.timerTask.Cancel()
}

func (e *chasmMemoryTimerExecutable) Ack() {
}

func (e *chasmMemoryTimerExecutable) Nack(_ error) {
}

func (e *chasmMemoryTimerExecutable) Reschedule() {
}

func (e *chasmMemoryTimerExecutable) State() ctasks.State {
	return e.timerTask.State()
}
