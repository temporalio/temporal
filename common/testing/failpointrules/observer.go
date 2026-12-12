package failpointrules

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/testx/failpoint"
)

// NewObserver reports failpoint events through the logger and any recording span in the call context.
func NewObserver(logger log.Logger) func(context.Context, failpoint.Event) {
	return func(ctx context.Context, e failpoint.Event) {
		action := e.Action.String()
		tags := []tag.Tag{
			tag.FailpointKey(e.Name),
			tag.FailpointAction(action),
			tag.FailpointExecution(e.Execution),
			tag.FailpointRule(e.Pattern),
		}
		var message, spanEvent string
		switch e.Kind {
		case failpoint.EventActivation:
			message, spanEvent = "Failpoint rule activation", "failpoint.activation"
			tags = append(tags, tag.NewBoolTag("active", e.Active))
		case failpoint.EventFire:
			message, spanEvent = "Failpoint fired", "failpoint.fire"
		case failpoint.EventDropped:
			logger.Warn("Failpoint events dropped", tag.Counter(e.Dropped))
			return
		default:
			return
		}
		if e.Err != nil {
			tags = append(tags, tag.FailpointError(e.Err))
		}
		if e.Delay != 0 {
			tags = append(tags, tag.FailpointDelay(e.Delay))
		}

		if span := trace.SpanFromContext(ctx); span.IsRecording() {
			attrs := []attribute.KeyValue{
				attribute.String("failpoint-key", e.Name),
				attribute.String("failpoint-action", action),
				attribute.Int64("failpoint-execution", int64(e.Execution)),
				attribute.String("failpoint-rule", e.Pattern),
			}
			if e.Kind == failpoint.EventActivation {
				attrs = append(attrs, attribute.Bool("active", e.Active))
			}
			if e.Err != nil {
				attrs = append(attrs, attribute.String("failpoint-error", e.Err.Error()))
			}
			if e.Delay != 0 {
				attrs = append(attrs, attribute.String("failpoint-delay", e.Delay.String()))
			}
			span.AddEvent(spanEvent, trace.WithAttributes(attrs...))
		}
		logger.Info(message, tags...)
	}
}
