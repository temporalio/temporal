package workercontroller

import (
	"context"
	"fmt"
	"slices"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/auto-scaled-workers/wci/compute"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	scalingalgorithm "go.temporal.io/auto-scaled-workers/wci/workflow/scaling_algorithm"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/workercontroller/convert"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Same cadence as the workflow (ASW wci/workflow).
const (
	minPollInterval = 30 * time.Second
)

// spec returns the root spec as the iface type the scaling algorithms use.
func (w *WorkerControllerInstance) spec() *iface.WorkerControllerInstanceSpec {
	spec := &iface.WorkerControllerInstanceSpec{ScalingGroupSpecs: make(map[string]iface.ScalingGroupSpec, len(w.ScalingGroupSpecs))}
	for id, s := range w.ScalingGroupSpecs {
		spec.ScalingGroupSpecs[id] = convert.SpecToWorkflow(s)
	}
	return spec
}

// algorithmContext gives the algorithms the CHASM logger and clock.
func (w *WorkerControllerInstance) algorithmContext(ctx chasm.Context) context.Context {
	algoCtx := scalingalgorithm.WithLogger(context.Background(), log.NewSdkLogger(ctx.Logger()))
	return scalingalgorithm.WithClock(algoCtx, func() time.Time { return ctx.Now(w) })
}

func algorithmFor(ctx context.Context, spec iface.ScalingGroupSpec) (scalingalgorithm.ScalingAlgorithm, iface.ScalingAlgorithmConfig, error) {
	var algo scalingalgorithm.ScalingAlgorithm
	var err error
	if spec.Scaling == nil {
		algo, err = scalingalgorithm.GetDefaultScalingAlgorithmForComputeProvider(ctx, spec.Compute.ProviderType)
	} else {
		algo, err = scalingalgorithm.GetScalingAlgorithmWithoutValidation(ctx, spec.Scaling.ScalingAlgorithm)
	}
	if err != nil {
		return nil, nil, err
	}
	if algo == nil {
		return nil, nil, fmt.Errorf("no scaling algorithm for group (algorithm %v, provider %q)", spec.Scaling, spec.Compute.ProviderType)
	}
	var config iface.ScalingAlgorithmConfig
	if spec.Scaling != nil {
		config = map[string]any{}
		if err := sdk.PreferProtoDataConverter.FromPayload(spec.Scaling.Config, &config); err != nil {
			return nil, nil, fmt.Errorf("invalid scaling config: %w", err)
		}
	}
	return algo, config, nil
}

func (g *ScalingGroup) algorithmStatus() (iface.ScalingAlgorithmStatus, error) {
	if g.AlgorithmStatus == nil {
		return nil, nil
	}
	var status iface.ScalingAlgorithmStatus
	if err := sdk.PreferProtoDataConverter.FromPayload(g.AlgorithmStatus, &status); err != nil {
		return nil, err
	}
	return status, nil
}

func (g *ScalingGroup) setAlgorithmStatus(status iface.ScalingAlgorithmStatus) error {
	payload, err := sdk.PreferProtoDataConverter.ToPayload(status)
	if err != nil {
		return err
	}
	g.AlgorithmStatus = payload
	return nil
}

// ProcessTaskAdd runs the algorithm of the group serving the task's type in the host region, inline in the
// RecordTaskAdd transaction. origin is nil for replayed task-adds, whose receipt time is gone.
// hostRegion is the region of the history running this transaction; it resolves region-scoped groups.
func (w *WorkerControllerInstance) ProcessTaskAdd(ctx chasm.MutableContext, event *workercontrollerpb.TaskAddEvent, origin *workercontrollerpb.ScalingOrigin, hostRegion string) error {
	spec := w.spec()
	request := *convert.TaskAddToWorkflow(event)
	id := spec.ScalingGroupKeyForTaskQueueType(request.TaskQueueType, hostRegion)
	groupSpec, ok := spec.ScalingGroupSpecs[id]
	if id == "" || !ok {
		recordTaskAddSignal(metricsFor(ctx, w, ""), wcimetrics.SkippedReasonNoMatchingScalingGroup)
		return nil
	}
	group, ok := w.ScalingGroups[id].TryGet(ctx)
	if !ok {
		recordTaskAddSignal(metricsFor(ctx, w, ""), wcimetrics.SkippedReasonSpecMissing)
		return nil
	}
	h := metricsFor(ctx, w, string(groupSpec.Compute.ProviderType))
	algoCtx := w.algorithmContext(ctx)
	algo, config, err := algorithmFor(algoCtx, groupSpec)
	if err != nil {
		ctx.Logger().Warn("Scaling algorithm unavailable for task add", tag.Error(err))
		recordTaskAddSignal(h, wcimetrics.SkippedReasonAlgorithmUnavailable)
		return nil
	}
	status, err := group.algorithmStatus()
	if err != nil {
		return err
	}
	resp, err := algo.ProcessTaskAdd(algoCtx, config, status, request)
	if err != nil || resp == nil {
		ctx.Logger().Warn("Scaling algorithm failed on task add", tag.Error(err))
		recordTaskAddSignal(h, wcimetrics.SkippedReasonAlgorithmFailed)
		return nil
	}
	if resp.ThrottledCount > 0 {
		wcimetrics.ScaleUpThrottledCount.With(h).Record(int64(resp.ThrottledCount))
	}
	recordTaskAddSignal(h, wcimetrics.SkippedReasonNone)
	// Status is written with the actions it emits: it is intent, not confirmation.
	if err := group.setAlgorithmStatus(resp.Status); err != nil {
		return err
	}
	return w.applyActions(ctx, id, groupSpec, group, resp.Actions, event, origin, hostRegion)
}

// ProcessMetricsPoll runs every group's algorithm on a snapshot and re-arms the poll timer at
// the earliest requested time. A nil snapshot (fetch failed) re-arms with backoff (pollRetryDelay).
// pollStart is when the fetch began.
//
//nolint:revive // cognitive complexity 32 (> max enabled 25)
func (w *WorkerControllerInstance) ProcessMetricsPoll(
	ctx chasm.MutableContext,
	snapshot *scalingalgorithm.ScalingMetricsSnapshot,
	pollStart time.Time,
	hostRegion string,
) error {
	w.healStuck(ctx)
	nextPoll := maxPollInterval
	if snapshot == nil {
		w.PollFailures++
		nextPoll = pollRetryDelay(w.PollFailures)
	} else {
		w.PollFailures = 0
		origin := newOrigin(pollStart, wcimetrics.PathPullStats)
		spec := w.spec()
		algoCtx := w.algorithmContext(ctx)
		for id, groupSpec := range spec.ScalingGroupSpecs {
			group, ok := w.ScalingGroups[id].TryGet(ctx)
			if !ok {
				continue
			}
			taskTypes := spec.EffectiveTaskTypesForGroup(id, hostRegion)
			if len(taskTypes) == 0 {
				if err := w.processInactiveGroup(algoCtx, ctx, id, groupSpec, group, origin); err != nil {
					return err
				}
				continue
			}
			algo, config, err := algorithmFor(algoCtx, groupSpec)
			if err != nil {
				ctx.Logger().Warn("Scaling algorithm unavailable for metrics poll", tag.Error(err))
				continue
			}
			status, err := group.algorithmStatus()
			if err != nil {
				return err
			}
			resp, err := algo.ProcessMetricsPoll(algoCtx, config, status, *filterSnapshot(snapshot, taskTypes))
			if err != nil || resp == nil {
				ctx.Logger().Warn("Scaling algorithm failed on metrics poll", tag.Error(err))
				continue
			}
			if err := group.setAlgorithmStatus(resp.Status); err != nil {
				return err
			}
			if err := w.applyActions(ctx, id, groupSpec, group, withoutDeferred(ctx, resp.Actions), nil, origin, hostRegion); err != nil {
				return err
			}
			if resp.NextPoll != nil {
				nextPoll = max(minPollInterval, min(nextPoll, *resp.NextPoll))
			}
		}
	}
	w.armPollTimer(ctx, ctx.Now(w).Add(nextPoll))
	return nil
}

// processInactiveGroup lets the algorithm of a group that serves nothing in the host region release what it
// left behind, e.g. scale its worker set to 0 after a failover. A nil status starts it fresh if it serves again.
func (w *WorkerControllerInstance) processInactiveGroup(
	algoCtx context.Context,
	ctx chasm.MutableContext,
	id string,
	groupSpec iface.ScalingGroupSpec,
	group *ScalingGroup,
	origin *workercontrollerpb.ScalingOrigin,
) error {
	algo, config, err := algorithmFor(algoCtx, groupSpec)
	if err != nil {
		ctx.Logger().Warn("Scaling algorithm unavailable for inactive group", tag.Error(err))
		return nil
	}
	status, err := group.algorithmStatus()
	if err != nil {
		return err
	}
	resp, err := algo.InactiveGroupActions(algoCtx, config, status)
	if err != nil || resp == nil {
		ctx.Logger().Warn("Scaling algorithm failed on inactive group", tag.Error(err))
		return nil
	}
	if resp.Status == nil {
		group.AlgorithmStatus = nil
	} else if err := group.setAlgorithmStatus(resp.Status); err != nil {
		return err
	}
	if err := w.applyActions(ctx, id, groupSpec, group, withoutDeferred(ctx, resp.Actions), nil, origin, ""); err != nil {
		return err
	}
	// The algorithm scales an inactive worker set down once; if that resize gave up, or its status was reset, the
	// persisted applied size still shows workers up. Unknown (-1) counts as up.
	if group.Status == workercontrollerpb.SCALING_GROUP_STATUS_IDLE && group.AppliedSize != 0 && sizesWorkerSets(algo) {
		return group.Decide(ctx, 0, taskDestination(w.ScalingGroupSpecs[id]), origin)
	}
	return nil
}

// sizesWorkerSets: the algorithm drives worker sets only; spec validation keeps its provider compatible.
func sizesWorkerSets(algo scalingalgorithm.ScalingAlgorithm) bool {
	strategies := algo.CompatibleLaunchStrategies()
	return slices.Contains(strategies, compute.LaunchStrategyWorkerSet) && !slices.Contains(strategies, compute.LaunchStrategyInvoke)
}

// ProcessDeferredScalingDecision completes a deferred task-add decision with a pre-fetched snapshot, for the
// task types the group served when the decision was deferred. origin is the deferring task-add's trigger.
func (w *WorkerControllerInstance) ProcessDeferredScalingDecision(
	ctx chasm.MutableContext,
	groupID string,
	event *workercontrollerpb.TaskAddEvent,
	effectiveTaskTypes []enumspb.TaskQueueType,
	snapshot *scalingalgorithm.ScalingMetricsSnapshot,
	origin *workercontrollerpb.ScalingOrigin,
) error {
	spec := w.spec()
	groupSpec, ok := spec.ScalingGroupSpecs[groupID]
	if !ok {
		return nil
	}
	group, ok := w.ScalingGroups[groupID].TryGet(ctx)
	if !ok {
		return nil
	}
	taskTypes := effectiveTaskTypes
	if len(taskTypes) == 0 {
		// Deferred before the types were carried; resolve them region-agnostically, as the workflow does.
		taskTypes = spec.EffectiveTaskTypesForGroup(groupID, "")
	}
	request := *convert.TaskAddToWorkflow(event)
	if !slices.Contains(taskTypes, request.TaskQueueType) {
		return nil
	}
	algoCtx := w.algorithmContext(ctx)
	algo, config, err := algorithmFor(algoCtx, groupSpec)
	if err != nil {
		ctx.Logger().Warn("Scaling algorithm unavailable for deferred decision", tag.Error(err))
		return nil
	}
	status, err := group.algorithmStatus()
	if err != nil {
		return err
	}
	// The snapshot was fetched before taking the lock; the getter never does I/O here.
	getSnapshot := func() (*scalingalgorithm.ScalingMetricsSnapshot, error) {
		return filterSnapshot(snapshot, taskTypes), nil
	}
	resp, err := algo.ProcessDeferredScalingDecision(algoCtx, config, status, request, getSnapshot)
	if err != nil || resp == nil {
		ctx.Logger().Warn("Scaling algorithm failed on deferred decision", tag.Error(err))
		return nil
	}
	if err := group.setAlgorithmStatus(resp.Status); err != nil {
		return err
	}
	return w.applyActions(ctx, groupID, groupSpec, group, withoutDeferred(ctx, resp.Actions), nil, origin, "")
}

// applyActions turns algorithm actions into scaling-group transitions and tasks. Deferral needs the
// originating task-add (event); only ProcessTaskAdd supplies one. origin (nil: unknown) times the actions.
func (w *WorkerControllerInstance) applyActions(
	ctx chasm.MutableContext,
	groupID string,
	groupSpec iface.ScalingGroupSpec,
	group *ScalingGroup,
	actions []scalingalgorithm.ScalingAction,
	event *workercontrollerpb.TaskAddEvent,
	origin *workercontrollerpb.ScalingOrigin,
	// Only a deferral reads it; callers that drop deferrals pass "".
	hostRegion string,
) error {
	providerType := string(groupSpec.Compute.ProviderType)
	for _, action := range actions {
		switch action.Action {
		case scalingalgorithm.ActionTypeUpdateWorkerSetSize:
			// As the workflow: no count means 1, a negative one is skipped.
			count := int32(1)
			if action.Count != nil {
				count = *action.Count
			}
			if count < 0 {
				ctx.Logger().Warn("Scaling action has invalid count value", tag.NewInt32("count", count))
				recordSkippedOperation(metricsFor(ctx, w, providerType), wcimetrics.OperationTypeUpdateWorkerSetSize, wcimetrics.SkippedReasonInvalidRequest)
				continue
			}
			if err := group.Decide(ctx, count, taskDestination(w.ScalingGroupSpecs[groupID]), origin); err != nil {
				return err
			}
		case scalingalgorithm.ActionTypeDeferredScalingDecision:
			if event == nil {
				ctx.Logger().Warn("Deferred decision without a source task-add; dropping")
				continue
			}
			// One pending decision re-fetches metrics for the whole burst; one older than the poll interval was lost.
			now := ctx.Now(w)
			if t := group.DeferredDecisionTime; t != nil && now.Sub(t.AsTime()) <= maxPollInterval {
				continue
			}
			wcimetrics.DeferredScalingDecisionCount.With(metricsFor(ctx, w, providerType)).Record(1)
			group.DeferredDecisionTime = timestamppb.New(now)
			ctx.AddTask(group, chasm.TaskAttributes{}, &workercontrollerpb.DeferredDecisionTask{
				ScalingGroupId:     groupID,
				TaskAdd:            event,
				EffectiveTaskTypes: w.spec().EffectiveTaskTypesForGroup(groupID, hostRegion),
				Origin:             origin,
				DeferredTime:       common.CloneProto(group.DeferredDecisionTime),
			})
		case scalingalgorithm.ActionTypeInvokeWorker:
			wcimetrics.ScaleUpCount.With(metricsFor(ctx, w, providerType)).Record(1)
			w.requestInvoke(ctx, group, taskDestination(w.ScalingGroupSpecs[groupID]), origin)
		default:
			ctx.Logger().Warn("Unknown scaling action; dropping", tag.NewStringTag("action", string(action.Action)))
		}
	}
	return nil
}

// withoutDeferred drops deferrals from paths that cannot chain into more deferred work.
func withoutDeferred(ctx chasm.Context, actions []scalingalgorithm.ScalingAction) []scalingalgorithm.ScalingAction {
	return slices.DeleteFunc(slices.Clone(actions), func(a scalingalgorithm.ScalingAction) bool {
		if a.Action == scalingalgorithm.ActionTypeDeferredScalingDecision {
			ctx.Logger().Warn("Nested deferred scaling decision; dropping")
			return true
		}
		return false
	})
}

// armPollTimer replaces the poll timer; the new next_poll_time invalidates any older one, even mid-fetch.
// pollRetryJitter spreads the retries of WCIs whose fetch failed together, e.g. while the frontend was down.
const pollRetryJitter = 0.2

// pollRetryDelay doubles from minPollInterval per consecutive failed fetch, capped at maxPollInterval, so one
// transient error doesn't stall scaling for the whole max interval.
func pollRetryDelay(failures int32) time.Duration {
	d := minPollInterval
	for i := int32(1); i < failures && d < maxPollInterval; i++ {
		d *= 2
	}
	return min(backoff.Jitter(d, pollRetryJitter), maxPollInterval)
}

// healStuck re-drives what a lost task left stuck: a standby discards a task it can't run past its discard delay,
// or one is DLQ'd. Each step is overdue only well past what its own task could take, so a slow call isn't cut short.
func (w *WorkerControllerInstance) healStuck(ctx chasm.MutableContext) {
	w.redriveGroups(ctx, false)
	if now := ctx.Now(w); w.NextValidationTime != nil && now.Sub(w.NextValidationTime.AsTime()) > maxPollInterval {
		ctx.Logger().Warn("Re-arming an overdue validation timer")
		w.armValidationTimer(ctx, now)
	}
}

// redriveGroups re-issues the groups' pending work whose tasks are gone: only overdue steps, or all of them after a
// freeze, which deletes every group task.
func (w *WorkerControllerInstance) redriveGroups(ctx chasm.MutableContext, all bool) {
	now := ctx.Now(w)
	overdue := func(t *timestamppb.Timestamp, budget time.Duration) bool {
		return all || t != nil && now.Sub(t.AsTime()) > budget+maxPollInterval
	}
	for id, field := range w.ScalingGroups {
		g, ok := field.TryGet(ctx)
		spec, hasSpec := w.ScalingGroupSpecs[id]
		if !ok || !hasSpec {
			continue
		}
		destination := taskDestination(spec)
		switch {
		case g.Status == workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF && all && g.NextAttemptTime.AsTime().After(now):
			ctx.AddTask(g, chasm.TaskAttributes{ScheduledTime: g.NextAttemptTime.AsTime()}, &workercontrollerpb.ScalingGroupBackoffTask{Attempt: g.Attempt})
		case g.Status == workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF && overdue(g.NextAttemptTime, 0):
			ctx.Logger().Warn("Re-driving a scaling group whose backoff timer was lost", tag.NewStringTag("scaling-group", id))
			if err := TransitionBackoffElapsed.Apply(g, ctx, EventBackoffElapsed{Destination: destination}); err != nil {
				ctx.Logger().Warn("Failed to re-drive the backoff", tag.Error(err))
			}
		case g.Status == workercontrollerpb.SCALING_GROUP_STATUS_SCALING && overdue(g.ResizeScheduledTime, computeTaskTimeout):
			ctx.Logger().Warn("Re-driving a scaling group whose resize task was lost", tag.NewStringTag("scaling-group", id))
			// A new token, so the lost task is stale if it still runs.
			g.Attempt++
			g.scheduleResize(ctx, destination)
		default:
		}
		if g.InflightInvokeId != 0 && overdue(g.InvokeScheduledTime, computeTaskTimeout) {
			ctx.Logger().Warn("Re-driving a scaling group whose invoke was lost", tag.NewStringTag("scaling-group", id))
			// A fresh request, so the lost task or backoff timer is stale if it still runs.
			g.startInvoke(ctx, destination)
		}
	}
}

// healPollTimer re-arms an overdue poll: a standby discards a timer it can't run past its discard delay, or one is DLQ'd.
func (w *WorkerControllerInstance) healPollTimer(ctx chasm.MutableContext, trigger string) {
	if w.Status != workercontrollerpb.WCI_STATUS_RUNNING || w.NextPollTime == nil {
		return
	}
	if now := ctx.Now(w); now.Sub(w.NextPollTime.AsTime()) > maxPollInterval {
		PollTimerHealedCount.With(metricsFor(ctx, w, "")).Record(1, metrics.StringTag(healTriggerTagName, trigger))
		w.armPollTimer(ctx, now)
	}
}
