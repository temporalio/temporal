package queues

import (
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/service/history/tasks"
)

var _ Executable = (*chasmMemoryTimerExecutable)(nil)

type (
	chasmMemoryTimerExecutable struct {
		Executable
		timerTask *tasks.ChasmMemoryTimerTask
	}
)

func newChasmMemoryTimerExecutable(
	executable Executable,
	timerTask *tasks.ChasmMemoryTimerTask,
) *chasmMemoryTimerExecutable {
	return &chasmMemoryTimerExecutable{
		Executable: executable,
		timerTask:  timerTask,
	}
}

// IsRetryableError returns false. An error after the execution lock is taken usually reloads mutable
// state, which drops the in-memory work, so a retry has nothing to do. An error before the lock
// leaves the work pending without a timer; the next transition on the execution picks it up.
func (e *chasmMemoryTimerExecutable) IsRetryableError(_ error) bool {
	return false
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
