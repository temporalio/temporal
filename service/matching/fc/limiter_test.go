package fc

import (
	"time"

	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
)

type testTask struct {
	limiters []Limiter
	owner    *fcpb.SlotOwner
}

func (t *testTask) Limiters() []Limiter { return t.limiters }

func (*testTask) PriorityAndAge() (int32, time.Time) { return 1, time.Time{} }

func (t *testTask) SlotOwner() *fcpb.SlotOwner { return t.owner }
