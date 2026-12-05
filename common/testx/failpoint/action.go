package failpoint

import "fmt"

// Action is what a failpoint does when it executes.
type Action int32

const (
	// ActionNone means that no action is configured: the failpoint is disabled or was never
	// configured, so its executions don't fire.
	ActionNone Action = iota
	// ActionReturn supplies a configured value to HookKey.Execute or FaultKey.Fail.
	ActionReturn
	// ActionBlock holds executions until the failpoint is disabled or reconfigured, or until a
	// FaultKey execution's context ends.
	ActionBlock
	// ActionCall runs a callback. Hook and fault keys use its result.
	ActionCall
	// ActionOn activates a switch failpoint (e.g. "skip cache" or "use smaller batch"). Call sites
	// check it with Switch.Trip.
	ActionOn
	// ActionPause delays executions until the duration elapses, the failpoint is released,
	// or a FaultKey execution's context ends.
	ActionPause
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
