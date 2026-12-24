package failpointevents

import (
	"context"
	"sync"

	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
)

// Detacher removes the observers of Module when the construction of the graph fails, before any stop
// hook can run. Supply one to the graph, and call Detach if the graph cannot be built.
type Detacher struct {
	mu      sync.Mutex
	removes []func()
}

// Detach removes the observers added so far. It can be called repeatedly.
func (d *Detacher) Detach() {
	d.mu.Lock()
	removes := d.removes
	d.removes = nil
	d.mu.Unlock()
	for _, remove := range removes {
		remove()
	}
}

func (d *Detacher) add(remove func()) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.removes = append(d.removes, remove)
}

type observerParams struct {
	fx.In
	Registry  *failpoint.Registry
	Logger    log.Logger
	Metrics   metrics.Handler `optional:"true"`
	Lifecycle fx.Lifecycle
	Detacher  *Detacher `optional:"true"`
}

// Module observes the events of the failpoint registry until the server stops. It decorates the
// registry, so nothing can use the registry before the observer is in place.
// The metrics handler is optional.
var Module = fx.Decorate(func(p observerParams) *failpoint.Registry {
	if p.Registry != nil {
		remove := ObserveEvents(p.Registry, p.Logger, p.Metrics)
		p.Lifecycle.Append(fx.StopHook(remove))
		if p.Detacher != nil {
			p.Detacher.add(remove)
		}
	}
	return p.Registry
})

// ObserveEvents logs and counts the events of registry. It returns a function that stops it.
func ObserveEvents(registry *failpoint.Registry, logger log.Logger, handler metrics.Handler) (stop func()) {
	logEvent := logEvents(logger)
	if handler == nil {
		return registry.OnEvent(logEvent)
	}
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
			tags := make([]tag.Tag, 0, 6)
			tags = append(tags, tag.FailpointKey(e.KeyName), tag.FailpointAction(e.Action.String()),
				tag.FailpointExecution(e.ExecutionNumber), tag.FailpointRule(e.RulePattern))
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
	activations := metrics.FailpointActivations.With(handler)
	fires := metrics.FailpointFires.With(handler)
	return func(_ context.Context, e failpoint.Event) {
		switch e := e.(type) {
		case failpoint.Activation:
			if e.Active {
				activations.Record(1)
			}
		case failpoint.Fire:
			fires.Record(1, metrics.FailpointActionTag(e.Action.String()))
		default:
		}
	}
}
