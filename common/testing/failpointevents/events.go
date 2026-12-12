package failpointevents

import (
	"context"

	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
)

// Module observes the events of the failpoint registry until the server stops. It decorates the
// registry, so nothing can use the registry before the observer is in place.
var Module = fx.Decorate(func(
	registry *failpoint.Registry,
	logger log.Logger,
	lc fx.Lifecycle,
) *failpoint.Registry {
	if registry != nil {
		lc.Append(fx.StopHook(registry.OnEvent(logEvents(logger))))
	}
	return registry
})

// logEvents logs rule activations and every fire, by a rule or by a registered failpoint.
func logEvents(logger log.Logger) func(context.Context, failpoint.Event) {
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
