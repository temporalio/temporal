package failpointevents

import (
	"context"

	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
)

// Module observes the events of the failpoint registry until the server stops. It decorates the
// registry, so nothing can use the registry before the observer is in place.
var Module = fx.Decorate(func(
	registry *failpoint.Registry,
	logger log.Logger,
	handler metrics.Handler,
	lc fx.Lifecycle,
) *failpoint.Registry {
	if registry != nil {
		lc.Append(fx.StopHook(ObserveEvents(registry, logger, handler)))
	}
	return registry
})

// ObserveEvents logs and counts the events of registry. It returns a function that stops it.
func ObserveEvents(registry *failpoint.Registry, logger log.Logger, handler metrics.Handler) (stop func()) {
	logEvent := logEvents(logger)
	countEvent := countEvents(handler)
	return registry.OnEvent(func(ctx context.Context, e failpoint.Event) {
		logEvent(ctx, e)
		countEvent(ctx, e)
	})
}

// logEvents logs rule activations and every fire, by a rule or by a registered failpoint.
func logEvents(logger log.Logger) func(context.Context, failpoint.Event) {
	return func(_ context.Context, e failpoint.Event) {
		switch e := e.(type) {
		case failpoint.Activation:
			logger.Info("Failpoint rule activation",
				tag.FailpointKey(e.KeyName),
				tag.FailpointRule(e.RulePattern),
				tag.NewBoolTag("active", e.Active),
			)
		case failpoint.Fire:
			tags := []tag.Tag{
				tag.FailpointKey(e.KeyName),
				tag.FailpointAction(e.Action.String()),
				tag.FailpointExecution(e.ExecutionNumber),
				tag.FailpointRule(e.RulePattern),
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

// countEvents counts the fires of rules and registered failpoints and the keys that rules
// activated. The tags leave out the key, because the keys are many and would multiply the series.
// TODO: tag the key.
func countEvents(handler metrics.Handler) func(context.Context, failpoint.Event) {
	return func(_ context.Context, e failpoint.Event) {
		switch e := e.(type) {
		case failpoint.Activation:
			if e.Active {
				metrics.FailpointActivations.With(handler).Record(1)
			}
		case failpoint.Fire:
			metrics.FailpointFires.With(handler).Record(1, metrics.FailpointActionTag(e.Action.String()))
		default:
		}
	}
}
