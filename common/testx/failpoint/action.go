package failpoint

import "fmt"

// Action is what a failpoint does when it executes.
type Action int32

const (
	// ActionNone means that no action is configured: the failpoint is disabled or was never
	// configured, so its executions don't fire.
	ActionNone Action = iota
	ActionReturn
)

func (a Action) String() string {
	switch a {
	case ActionNone:
		return "None"
	case ActionReturn:
		return "Return"
	default:
		return fmt.Sprintf("Action(%d)", int32(a))
	}
}

type actionConfig[T any] struct {
	action Action
	value  T
}
