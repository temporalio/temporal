package failpoint

import "fmt"

// Action is what a failpoint does when it executes.
type Action int32

const (
	// ActionNone means that no action is configured: the failpoint is disabled or was never
	// configured, so its executions don't fire.
	ActionNone Action = iota
	// ActionReturn fires and returns a configured value of a value key. Call sites retrieve it
	// with Key.Execute.
	ActionReturn
	// ActionBlock holds executions until the failpoint is disabled or reconfigured.
	ActionBlock
	// ActionPause delays the executions by a configured duration.
	ActionPause
	// ActionCall runs a configured function at the failpoint and, for a value key, returns its
	// value.
	ActionCall
	// ActionOn activates a switch failpoint (e.g. "skip cache" or "use smaller batch"). Call sites
	// check it with Switch.Trip.
	ActionOn
)

func (a Action) String() string {
	switch a {
	case ActionNone:
		return "None"
	case ActionReturn:
		return "Return"
	case ActionBlock:
		return "Block"
	case ActionPause:
		return "Pause"
	case ActionCall:
		return "Call"
	case ActionOn:
		return "On"
	default:
		return fmt.Sprintf("Action(%d)", int32(a))
	}
}
