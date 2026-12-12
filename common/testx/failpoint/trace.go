package failpoint

import (
	"fmt"
	"io"
)

// TraceTo writes stable CHAOS records from an observer, ignoring write errors.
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
			var fault string
			if e.Err != nil {
				fault = fmt.Sprintf(" error=%q", e.Err.Error())
			}
			if e.Delay != 0 {
				fault += fmt.Sprintf(" delay=%s", e.Delay)
			}
			_, _ = fmt.Fprintf(w, "CHAOS event=fire key=%q scope=%q execution=%d action=%s%s%s\n",
				e.Name, e.Scope, e.Execution, e.Action, rule, fault)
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
