package failpointrules

import (
	"context"

	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/testx/failpoint"
)

// LogEvents logs when a rule activates or deactivates a failpoint key and when a rule or a
// failpoint fires.
func LogEvents(logger log.Logger) func(context.Context, failpoint.Event) {
	return func(_ context.Context, e failpoint.Event) {
		switch e := e.(type) {
		case failpoint.Activation:
			logger.Info("Failpoint rule activation",
				tag.FailpointKey(e.Name),
				tag.FailpointRule(e.Pattern),
				tag.NewBoolTag("active", e.Active),
			)
		case failpoint.Fire:
			tags := []tag.Tag{
				tag.FailpointKey(e.Name),
				tag.FailpointAction(e.Action.String()),
				tag.FailpointExecution(e.Execution),
				tag.FailpointRule(e.Pattern),
			}
			if e.Err != nil {
				tags = append(tags, tag.FailpointError(e.Err))
			}
			if e.Delay != 0 {
				tags = append(tags, tag.FailpointDelay(e.Delay))
			}
			logger.Info("Failpoint fired", tags...)
		default:
		}
	}
}

// CountEvents counts the fires of rules and registered failpoints and the activation
// decisions of rules. The key names are declared, so the tags have a bounded set of values.
func CountEvents(handler metrics.Handler) func(context.Context, failpoint.Event) {
	return func(_ context.Context, e failpoint.Event) {
		switch e := e.(type) {
		case failpoint.Activation:
			metrics.FailpointActivations.With(handler).Record(1,
				metrics.FailpointKeyTag(e.Name), metrics.FailpointActiveTag(e.Active))
		case failpoint.Fire:
			metrics.FailpointFires.With(handler).Record(1,
				metrics.FailpointKeyTag(e.Name), metrics.FailpointActionTag(e.Action.String()))
		default:
		}
	}
}
