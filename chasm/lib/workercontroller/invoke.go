package workercontroller

import (
	"context"
	"slices"
	"strings"

	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/chasm"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// taskDestination keys a group's compute tasks for the outbound queue's limiter and circuit breaker: per provider
// (per endpoint for nexus), and per region set for region-scoped groups, so one region's failing provider doesn't hold up another's. The
// prefix keeps a same-named Nexus endpoint out of the group.
func taskDestination(spec *workercontrollerpb.ScalingGroupSpec) string {
	dest := "wci/" + spec.GetCompute().GetProviderType()
	if spec.GetCompute().GetProviderType() == string(iface.ComputeProviderTypeNexus) {
		dest += "/" + spec.GetCompute().GetNexusEndpoint()
	}
	if len(spec.GetRegionIds()) == 0 {
		return dest
	}
	regions := slices.Clone(spec.GetRegionIds())
	slices.Sort(regions)
	return dest + "/" + strings.Join(regions, "+")
}

// requestInvoke starts an invoke, or queues it behind the one in flight (at most one per group).
// Queued invokes share the oldest known origin, so their latency is worst case.
func (w *WorkerControllerInstance) requestInvoke(ctx chasm.MutableContext, g *ScalingGroup, destination string, origin *workercontrollerpb.ScalingOrigin) {
	if g.InflightInvokeId != 0 {
		g.PendingInvokes++
		if g.PendingInvokeOrigin == nil {
			g.PendingInvokeOrigin = origin
		}
		return
	}
	g.InvokeOrigin = origin
	g.startInvoke(ctx, destination)
}

// startInvoke keys the invoke by this transaction (+1 so it is never 0, which means none in flight).
func (g *ScalingGroup) startInvoke(ctx chasm.MutableContext, destination string) {
	g.InflightInvokeId = ctx.ExecutionInfo().StateTransitionCount + 1
	g.InflightInvokeAttempt = 1
	g.scheduleInvoke(ctx, destination)
}

func (g *ScalingGroup) scheduleInvoke(ctx chasm.MutableContext, destination string) {
	g.InvokeScheduledTime = timestamppb.New(ctx.Now(g))
	ctx.AddTask(g, chasm.TaskAttributes{Destination: destination}, &workercontrollerpb.InvokeTask{
		RequestId: g.InflightInvokeId,
		Attempt:   g.InflightInvokeAttempt,
	})
}

// finishInvoke records an invoke result. Every outcome changes (inflight_invoke_id, inflight_invoke_attempt),
// so the running task is invalid at close and singleton Ignore never drops its successor.
func (w *WorkerControllerInstance) finishInvoke(ctx chasm.MutableContext, g *ScalingGroup, providerType, computePath, destination string, err error) {
	h := withComputePath(metricsFor(ctx, w, providerType), computePath)
	// One emission per invoke outcome; retried attempts are not counted, as with the workflow's activity.
	if err == nil || !retryable(err) || g.InflightInvokeAttempt >= maxInvokeAttempts {
		recordOperation(h, wcimetrics.OperationTypeInvokeWorker, computeErrorType(err))
	}
	switch {
	case err == nil:
		recordScalingLatency(h, g.InvokeOrigin, wcimetrics.OperationTypeInvokeWorker, ctx.Now(g))
		if g.PendingInvokes > 0 {
			g.PendingInvokes--
			g.InvokeOrigin = g.PendingInvokeOrigin
			if g.PendingInvokes == 0 {
				g.PendingInvokeOrigin = nil
			}
			g.startInvoke(ctx, destination)
			return
		}
		g.InvokeOrigin = nil
		g.InflightInvokeId = 0
		g.InflightInvokeAttempt = 0
	case retryable(err) && g.InflightInvokeAttempt < maxInvokeAttempts:
		// Back off before the next attempt, so it doesn't land in the same short outage.
		delay := resizeBackoff.ComputeNextDelay(0, int(g.InflightInvokeAttempt), err)
		g.InflightInvokeAttempt++
		g.InvokeScheduledTime = timestamppb.New(ctx.Now(g).Add(delay))
		ctx.AddTask(g, chasm.TaskAttributes{ScheduledTime: ctx.Now(g).Add(delay)}, &workercontrollerpb.InvokeBackoffTask{
			RequestId: g.InflightInvokeId,
			Attempt:   g.InflightInvokeAttempt,
		})
	default:
		g.PendingInvokes = 0
		g.InvokeOrigin = nil
		g.PendingInvokeOrigin = nil
		g.InflightInvokeId = 0
		g.InflightInvokeAttempt = 0
		// As the workflow: only the provider's answer fails the WCI; our outage drops the invoke.
		if providerOutcome(err) {
			w.recordValidation(ctx, err)
		}
	}
}

// InvokeBackoffTaskHandler schedules an invoke's next attempt once its backoff ends.
type InvokeBackoffTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*workercontrollerpb.InvokeBackoffTask]
}

func (h *InvokeBackoffTaskHandler) Validate(ctx chasm.Context, g *ScalingGroup, _ chasm.TaskInvocation, task *workercontrollerpb.InvokeBackoffTask) (bool, error) {
	return g.invokeBackoffCurrent(ctx, task), nil
}

func (h *InvokeBackoffTaskHandler) Execute(ctx context.Context, ref chasm.ComponentRef, _ chasm.TaskAttributes, task *workercontrollerpb.InvokeBackoffTask) error {
	_, _, err := chasm.UpdateComponent(ctx, ref, func(g *ScalingGroup, mctx chasm.MutableContext, _ any) (struct{}, error) {
		if g.invokeBackoffCurrent(mctx, task) {
			g.scheduleInvoke(mctx, destinationOf(mctx, g))
		}
		return struct{}{}, nil
	}, nil)
	return err
}

func (g *ScalingGroup) invokeBackoffCurrent(ctx chasm.Context, task *workercontrollerpb.InvokeBackoffTask) bool {
	return g.InflightInvokeId == task.GetRequestId() && g.InflightInvokeAttempt == task.GetAttempt() && g.rootRunning(ctx)
}
