package failpointevents

import (
	"context"
	"sync"

	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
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

type moduleParams struct {
	fx.In

	Registry  *failpoint.Registry
	Logger    log.Logger
	Lifecycle fx.Lifecycle
	Detacher  *Detacher `optional:"true"`
}

// Module observes the events of the failpoint registry until the server stops. It decorates the
// registry, so nothing can use the registry before the observer is in place.
var Module = fx.Decorate(func(p moduleParams) *failpoint.Registry {
	if p.Registry != nil {
		remove := p.Registry.OnEvent(logEvents(p.Logger))
		p.Lifecycle.Append(fx.StopHook(remove))
		if p.Detacher != nil {
			p.Detacher.add(remove)
		}
	}
	return p.Registry
})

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
