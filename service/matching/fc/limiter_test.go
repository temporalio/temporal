package fc

import (
	"time"

	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
)

type testTask struct {
	limiters []Limiter
	owner    *taskqueuespb.SlotOwner
}

func (t *testTask) Limiters() []Limiter { return t.limiters }

func (*testTask) PriorityAndAge() (int32, time.Time) { return 1, time.Time{} }

func (t *testTask) SlotOwner() *taskqueuespb.SlotOwner { return t.owner }
