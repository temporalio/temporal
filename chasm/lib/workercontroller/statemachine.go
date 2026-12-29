package workercontroller

import (
	"time"

	failurepb "go.temporal.io/api/failure/v1"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/server/chasm"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/metrics"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ---- Root ----

// EventDelete covers the Delete RPC and an Update that leaves zero groups.
type EventDelete struct {
	Identity string
}

var TransitionDelete = chasm.NewTransition(
	[]workercontrollerpb.WciStatus{workercontrollerpb.WCI_STATUS_RUNNING},
	workercontrollerpb.WCI_STATUS_DELETED,
	func(w *WorkerControllerInstance, _ chasm.MutableContext, event EventDelete) error {
		w.LastModifierIdentity = event.Identity
		return nil
	},
)

// ---- ScalingGroup (UpdateWorkerSetSize only) ----

type EventScaleDecided struct {
	DesiredSize int32
	Destination string
	Origin      *workercontrollerpb.ScalingOrigin
}

var TransitionScaleDecided = chasm.NewTransition(
	[]workercontrollerpb.ScalingGroupStatus{workercontrollerpb.SCALING_GROUP_STATUS_IDLE},
	workercontrollerpb.SCALING_GROUP_STATUS_SCALING,
	func(g *ScalingGroup, ctx chasm.MutableContext, event EventScaleDecided) error {
		g.DesiredSize = event.DesiredSize
		g.Attempt = 1
		g.ResizeFailures = 0
		g.ResizeOrigin = event.Origin
		g.scheduleResize(ctx, event.Destination)
		return nil
	},
)

type EventResizeSucceeded struct {
	AppliedSize int32
}

var TransitionResizeSucceeded = chasm.NewTransition(
	[]workercontrollerpb.ScalingGroupStatus{workercontrollerpb.SCALING_GROUP_STATUS_SCALING},
	workercontrollerpb.SCALING_GROUP_STATUS_IDLE,
	func(g *ScalingGroup, _ chasm.MutableContext, event EventResizeSucceeded) error {
		g.AppliedSize = event.AppliedSize
		g.Attempt = 0
		g.ResizeFailures = 0
		g.LastFailure = nil
		g.ResizeOrigin = nil
		g.PendingResizeOrigin = nil
		return nil
	},
)

// EventResizeSucceededStale means the resize landed but desired_size moved meanwhile.
type EventResizeSucceededStale struct {
	AppliedSize int32
	Destination string
}

var TransitionResizeSucceededStale = chasm.NewTransition(
	[]workercontrollerpb.ScalingGroupStatus{workercontrollerpb.SCALING_GROUP_STATUS_SCALING},
	workercontrollerpb.SCALING_GROUP_STATUS_SCALING,
	func(g *ScalingGroup, ctx chasm.MutableContext, event EventResizeSucceededStale) error {
		g.AppliedSize = event.AppliedSize
		// A new token for the next resize, but the call succeeded, so it isn't a failure.
		g.Attempt++
		g.ResizeFailures = 0
		g.ResizeOrigin = g.PendingResizeOrigin
		g.PendingResizeOrigin = nil
		g.scheduleResize(ctx, event.Destination)
		return nil
	},
)

type EventResizeRetryable struct {
	Failure         *failurepb.Failure
	NextAttemptTime time.Time
}

var TransitionResizeRetryable = chasm.NewTransition(
	[]workercontrollerpb.ScalingGroupStatus{workercontrollerpb.SCALING_GROUP_STATUS_SCALING},
	workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF,
	func(g *ScalingGroup, ctx chasm.MutableContext, event EventResizeRetryable) error {
		g.LastFailure = event.Failure
		g.ResizeFailures++
		g.NextAttemptTime = timestamppb.New(event.NextAttemptTime)
		ctx.AddTask(g, chasm.TaskAttributes{ScheduledTime: event.NextAttemptTime}, &workercontrollerpb.ScalingGroupBackoffTask{Attempt: g.Attempt})
		return nil
	},
)

type EventBackoffElapsed struct {
	Destination string
}

var TransitionBackoffElapsed = chasm.NewTransition(
	[]workercontrollerpb.ScalingGroupStatus{workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF},
	workercontrollerpb.SCALING_GROUP_STATUS_SCALING,
	func(g *ScalingGroup, ctx chasm.MutableContext, event EventBackoffElapsed) error {
		g.NextAttemptTime = nil
		g.Attempt++
		g.scheduleResize(ctx, event.Destination)
		return nil
	},
)

// EventResizeFailed is non-retryable; the caller also marks validation failed on the root.
type EventResizeFailed struct {
	Failure *failurepb.Failure
}

var TransitionResizeFailed = chasm.NewTransition(
	[]workercontrollerpb.ScalingGroupStatus{workercontrollerpb.SCALING_GROUP_STATUS_SCALING},
	workercontrollerpb.SCALING_GROUP_STATUS_IDLE,
	func(g *ScalingGroup, _ chasm.MutableContext, event EventResizeFailed) error {
		g.LastFailure = event.Failure
		g.Attempt = 0
		g.ResizeFailures = 0
		g.ResizeOrigin = nil
		g.PendingResizeOrigin = nil
		return nil
	},
)

// CompleteResize picks Succeeded or SucceededStale by comparing desired with applied, and records the
// latency of each decision the resize satisfied: on Stale only the in-flight one, the pending one resizes next.
func (g *ScalingGroup) CompleteResize(ctx chasm.MutableContext, appliedSize int32, destination string, h metrics.Handler) error {
	now := ctx.Now(g)
	recordScalingLatency(h, g.ResizeOrigin, wcimetrics.OperationTypeUpdateWorkerSetSize, now)
	if g.DesiredSize == appliedSize {
		recordScalingLatency(h, g.PendingResizeOrigin, wcimetrics.OperationTypeUpdateWorkerSetSize, now)
		return TransitionResizeSucceeded.Apply(g, ctx, EventResizeSucceeded{AppliedSize: appliedSize})
	}
	return TransitionResizeSucceededStale.Apply(g, ctx, EventResizeSucceededStale{AppliedSize: appliedSize, Destination: destination})
}

func (g *ScalingGroup) scheduleResize(ctx chasm.MutableContext, destination string) {
	g.ResizeScheduledTime = timestamppb.New(ctx.Now(g))
	ctx.AddTask(g, chasm.TaskAttributes{Destination: destination}, &workercontrollerpb.ResizeTask{Attempt: g.Attempt})
}
