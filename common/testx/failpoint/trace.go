package failpoint

import (
	"fmt"
	"io"
)

// TraceTo returns an observer function for Registry.Observe that writes one line per chaos
// decision to w, in a stable format that a harness can parse: the prefix "CHAOS ", then
// space-separated key=value fields in this order, with the string values quoted like Go strings
// (strconv.Quote) and the others bare:
//
//	CHAOS event=activation key="<key name>" rule="<rule key>" active=<true|false> [scopematch="<dimension>=<value>"]
//	CHAOS event=fire key="<key name>" scope="<dimension>=<value>,..." execution=<n> action=<action> rule="<rule key>" [scopematch="<dimension>=<value>"]
//	CHAOS event=dropped count=<n>
//
// An activation line is the decision whether a rule activates the key name. A fire line
// is an execution of an activated name that fires, with its number in its scope and the rule that
// decided. Each rule numbers executions on its own, so the numbers order the fires of one rule and
// scope. A dropped line
// says that the observer's queue was full, see Registry.Observe, and that n events are missing; the
// count includes fires of registered failpoints, which are not chaos decisions and have no line. Fields are only added at
// the end of a line, and the name of an event or field never changes meaning. Write errors are
// ignored.
func TraceTo(w io.Writer) func(Event) {
	return func(e Event) {
		switch {
		case e.Kind == EventActivation:
			scopeMatch := scopeMatchField(e)
			_, _ = fmt.Fprintf(w, "CHAOS event=activation key=%q rule=%q active=%t%s\n", e.Name, e.Pattern, e.Active, scopeMatch)
		case e.Kind == EventFire && e.Rule:
			_, _ = fmt.Fprintf(w, "CHAOS event=fire key=%q scope=%q execution=%d action=%s rule=%q%s\n",
				e.Name, e.Scope, e.Execution, e.Action, e.Pattern, scopeMatchField(e))
		case e.Kind == EventDropped:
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
