package failpoint

import (
	"fmt"
	"io"
)

// TraceTo writes stable CHAOS records from an observer. New fields are appended and existing event and field
// meanings stay fixed. Drop counts include every event type. Write errors are ignored.
func TraceTo(w io.Writer) func(Event) {
	return func(e Event) {
		switch e.Kind {
		case EventActivation:
			scopeMatch := scopeMatchField(e)
			_, _ = fmt.Fprintf(w, "CHAOS event=activation key=%q rule=%q active=%t%s\n", e.Name, e.Pattern, e.Active, scopeMatch)
		case EventFire:
			rule := ""
			if e.Rule {
				rule = fmt.Sprintf(" rule=%q%s", e.Pattern, scopeMatchField(e))
			}
			_, _ = fmt.Fprintf(w, "CHAOS event=fire key=%q scope=%q execution=%d action=%s%s\n",
				e.Name, e.Scope, e.Execution, e.Action, rule)
		case EventDropped:
			_, _ = fmt.Fprintf(w, "CHAOS event=dropped count=%d\n", e.Dropped)
		default:
		}
	}
}

func scopeMatchField(e Event) string {
	if e.ScopeMatch == "" {
		return ""
	}
	return fmt.Sprintf(" scopematch=%q", e.ScopeMatch)
}
