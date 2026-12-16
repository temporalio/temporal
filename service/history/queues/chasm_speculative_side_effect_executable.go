package queues

import (
	"errors"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/persistence"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/service/history/consts"
)

var _ Executable = (*chasmSpeculativeSideEffectExecutable)(nil)

// chasmSpeculativeSideEffectRetryPolicy retries a failed speculative CHASM side-effect task once. The task is best
// effort: the durable task created when its transition is persisted covers anything it misses.
var chasmSpeculativeSideEffectRetryPolicy = backoff.NewExponentialRetryPolicy(time.Second).
	WithMaximumAttempts(2)

// chasmSpeculativeSideEffectExecutable runs the physical task of a side-effect task added by a speculative CHASM
// transition. The task lives only in the shard's in-memory queue, so it is never acked, rescheduled or sent to the
// DLQ: a failure after its one retry drops it.
type chasmSpeculativeSideEffectExecutable struct {
	Executable
}

func newChasmSpeculativeSideEffectExecutable(executable Executable) *chasmSpeculativeSideEffectExecutable {
	return &chasmSpeculativeSideEffectExecutable{Executable: executable}
}

// IsRetryableError retries unless the target is gone, stale, or the shard moved.
func (e *chasmSpeculativeSideEffectExecutable) IsRetryableError(err error) bool {
	return !errors.Is(err, consts.ErrStaleReference) &&
		!errors.As(err, new(*serviceerror.NotFound)) &&
		!errors.As(err, new(*serviceerror.NamespaceNotFound)) &&
		!errors.As(err, new(*persistence.ShardOwnershipLostError)) &&
		!errors.As(err, new(*serviceerrors.ShardOwnershipLost))
}

// HandleErr returns a retryable error as is, so the retry sees it.
func (e *chasmSpeculativeSideEffectExecutable) HandleErr(err error) error {
	if e.IsRetryableError(err) {
		return err
	}
	return e.Executable.HandleErr(err)
}

func (e *chasmSpeculativeSideEffectExecutable) RetryPolicy() backoff.RetryPolicy {
	return chasmSpeculativeSideEffectRetryPolicy
}

func (e *chasmSpeculativeSideEffectExecutable) Abort() {
}

func (e *chasmSpeculativeSideEffectExecutable) Cancel() {
}

func (e *chasmSpeculativeSideEffectExecutable) Ack() {
}

func (e *chasmSpeculativeSideEffectExecutable) Nack(_ error) {
}

func (e *chasmSpeculativeSideEffectExecutable) Reschedule() {
}
