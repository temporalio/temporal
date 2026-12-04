package failpoint

import "fmt"

// Action is what a failpoint does when it executes.
type Action int32

const (
	// ActionNone means that no action is configured: the failpoint is disabled or was never
	// configured, so its executions don't fire.
	ActionNone Action = iota
	// ActionReturn supplies a configured value to Key.Execute.
	ActionReturn
	// ActionBlock holds executions until the failpoint is disabled or reconfigured.
	ActionBlock
	// ActionPause delays the executions by a configured duration.
	ActionPause
	// ActionCall runs a callback and supplies its result for value keys.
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
