package tasks

import (
	"fmt"
	"sync/atomic"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/definition"
	ctasks "go.temporal.io/server/common/tasks"
)

var (
	_ Task           = (*ChasmMemoryTimerTask)(nil)
	_ HasArchetypeID = (*ChasmMemoryTimerTask)(nil)
)

type (
	// ChasmMemoryTimerTask is an in-memory timer that wakes up a cached CHASM execution.
	ChasmMemoryTimerTask struct {
		definition.WorkflowKey
		VisibilityTimestamp time.Time
		TaskID              int64
		Version             int64
		ArchetypeID         uint32

		state atomic.Uint32 // of type ctasks.State
	}
)

func (t *ChasmMemoryTimerTask) GetKey() Key {
	return NewKey(t.VisibilityTimestamp, t.TaskID)
}

func (t *ChasmMemoryTimerTask) GetVersion() int64 {
	return t.Version
}

func (t *ChasmMemoryTimerTask) SetVersion(version int64) {
	t.Version = version
}

func (t *ChasmMemoryTimerTask) GetTaskID() int64 {
	return t.TaskID
}

func (t *ChasmMemoryTimerTask) SetTaskID(id int64) {
	t.TaskID = id
}

func (t *ChasmMemoryTimerTask) GetVisibilityTime() time.Time {
	return t.VisibilityTimestamp
}

func (t *ChasmMemoryTimerTask) SetVisibilityTime(timestamp time.Time) {
	t.VisibilityTimestamp = timestamp
}

func (t *ChasmMemoryTimerTask) GetArchetypeID() uint32 {
	return t.ArchetypeID
}

func (t *ChasmMemoryTimerTask) GetCategory() Category {
	return CategoryMemoryTimer
}

func (t *ChasmMemoryTimerTask) GetType() enumsspb.TaskType {
	return enumsspb.TASK_TYPE_CHASM_MEMORY_TIMER
}

// Cancel marks the task cancelled so the in-memory queue drops it.
func (t *ChasmMemoryTimerTask) Cancel() {
	t.state.Store(uint32(ctasks.TaskStateCancelled))
}

func (t *ChasmMemoryTimerTask) State() ctasks.State {
	return ctasks.State(t.state.Load())
}

func (t *ChasmMemoryTimerTask) String() string {
	return fmt.Sprintf("ChasmMemoryTimerTask{WorkflowKey: %s, VisibilityTimestamp: %v, TaskID: %v}",
		t.WorkflowKey.String(),
		t.VisibilityTimestamp,
		t.TaskID,
	)
}
