package fc

import (
	"time"

	flowcontrolspb "go.temporal.io/server/api/flowcontrol/v1"
)

type testTask struct {
	limiters []Limiter
	owner    *flowcontrolspb.SlotOwner
}

func (t *testTask) Limiters() []Limiter { return t.limiters }

func (*testTask) PriorityAndAge() (int32, time.Time) { return 1, time.Time{} }

func (t *testTask) SlotOwner() *flowcontrolspb.SlotOwner { return t.owner }
