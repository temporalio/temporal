package workercontroller

import (
	"context"
	"time"

	deploymentpb "go.temporal.io/api/deployment/v1"
	"go.temporal.io/api/workflowservice/v1"
	wciconfig "go.temporal.io/auto-scaled-workers/wci/client"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	scalingalgorithm "go.temporal.io/auto-scaled-workers/wci/workflow/scaling_algorithm"
	"go.temporal.io/server/chasm"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.uber.org/fx"
	"google.golang.org/protobuf/proto"
)

type SnapshotTaskHandlerOptions struct {
	fx.In

	FrontendClient workflowservice.WorkflowServiceClient
	Logger         log.Logger
	MetricsHandler metrics.Handler
	StaticConfig   *wciconfig.StaticConfig `optional:"true"`
	DynamicConfig  *dynamicconfig.Collection
}

type versionRef struct {
	namespace      string
	deploymentName string
	buildID        string
}

func readVersion(ctx context.Context, ref chasm.ComponentRef) (versionRef, error) {
	return chasm.ReadComponent(ctx, ref, func(w *WorkerControllerInstance, cctx chasm.Context, _ any) (versionRef, error) {
		return versionRef{
			namespace:      cctx.NamespaceEntry().Name().String(),
			deploymentName: w.DeploymentName,
			buildID:        w.BuildId,
		}, nil
	}, nil)
}

func readGroupVersion(ctx context.Context, ref chasm.ComponentRef) (versionRef, error) {
	return chasm.ReadComponent(ctx, ref, func(g *ScalingGroup, cctx chasm.Context, _ any) (versionRef, error) {
		w := g.Root.Get(cctx)
		return versionRef{namespace: cctx.NamespaceEntry().Name().String(), deploymentName: w.DeploymentName, buildID: w.BuildId}, nil
	}, nil)
}

// fetchSnapshot is the only I/O on the decision path; it runs without the execution lock.
func fetchSnapshot(ctx context.Context, client workflowservice.WorkflowServiceClient, v versionRef) (*workflowservice.DescribeWorkerDeploymentVersionResponse, error) {
	return client.DescribeWorkerDeploymentVersion(ctx, &workflowservice.DescribeWorkerDeploymentVersionRequest{
		Namespace:            v.namespace,
		DeploymentVersion:    &deploymentpb.WorkerDeploymentVersion{DeploymentName: v.deploymentName, BuildId: v.buildID},
		ReportTaskQueueStats: true,
	})
}

// MetricsPollTimerTaskHandler fires at next_poll_time, polls metrics, then runs ProcessMetricsPoll, which re-arms it.
// A side-effect timer, so a standby keeps it for ChasmStandbyTaskDiscardDelay rather than the shorter timer delay.
type MetricsPollTimerTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*workercontrollerpb.MetricsPollTimerTask]
	frontendClient workflowservice.WorkflowServiceClient
	logger         log.Logger
	hostRegion     dynamicconfig.StringPropertyFn
}

func NewMetricsPollTimerTaskHandler(opts SnapshotTaskHandlerOptions) *MetricsPollTimerTaskHandler {
	return &MetricsPollTimerTaskHandler{frontendClient: opts.FrontendClient, logger: opts.Logger, hostRegion: hostRegionFn(opts.StaticConfig, opts.DynamicConfig)}
}

func (h *MetricsPollTimerTaskHandler) Validate(
	_ chasm.Context,
	w *WorkerControllerInstance,
	_ chasm.TaskInvocation,
	task *workercontrollerpb.MetricsPollTimerTask,
) (bool, error) {
	return w.Status == workercontrollerpb.WCI_STATUS_RUNNING && proto.Equal(task.GetPollTime(), w.NextPollTime), nil
}

func (h *MetricsPollTimerTaskHandler) Execute(
	ctx context.Context,
	ref chasm.ComponentRef,
	_ chasm.TaskAttributes,
	task *workercontrollerpb.MetricsPollTimerTask,
) error {
	v, err := readVersion(ctx, ref)
	if err != nil {
		return err
	}
	var snapshot *scalingalgorithm.ScalingMetricsSnapshot
	// Wall clock, as the workflow's pollStart: the fetch runs outside a transaction.
	pollStart := time.Now() //nolint:forbidigo // wall clock: the fetch runs outside a transaction
	resp, err := fetchSnapshot(ctx, h.frontendClient, v)
	if err != nil {
		// As in the workflow: skip this poll and retry at the max interval.
		h.logger.Warn("Failed to fetch WCI metrics snapshot", tag.Error(err))
	} else {
		snapshot = snapshotFromDescribe(resp)
	}
	hostRegion := h.hostRegion()
	_, _, err = chasm.UpdateComponent(ctx, ref, func(w *WorkerControllerInstance, mctx chasm.MutableContext, _ any) (struct{}, error) {
		// The poll was re-armed while this one fetched; the newer timer applies instead.
		if w.Status != workercontrollerpb.WCI_STATUS_RUNNING || !proto.Equal(task.GetPollTime(), w.NextPollTime) {
			return struct{}{}, nil
		}
		h := metricsFor(mctx, w, "")
		PollLag.With(h).Record(max(0, mctx.Now(w).Sub(w.NextPollTime.AsTime())))
		if snapshot == nil {
			recordOperation(h, wcimetrics.OperationTypePullStats, wcimetrics.ErrorTypeDescribeWorkerDeploymentVersionFailed)
		} else {
			recordOperation(h, wcimetrics.OperationTypePullStats, wcimetrics.ErrorTypeNone)
			recordBacklog(h, snapshot)
		}
		return struct{}{}, w.ProcessMetricsPoll(mctx, snapshot, pollStart, hostRegion)
	}, nil)
	return err
}

// DeferredDecisionTaskHandler fetches a snapshot, then runs ProcessDeferredScalingDecision.
type DeferredDecisionTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*workercontrollerpb.DeferredDecisionTask]
	frontendClient workflowservice.WorkflowServiceClient
	logger         log.Logger
	metricsHandler metrics.Handler
	metricTags     metricTagsFn
}

func NewDeferredDecisionTaskHandler(opts SnapshotTaskHandlerOptions) *DeferredDecisionTaskHandler {
	return &DeferredDecisionTaskHandler{
		frontendClient: opts.FrontendClient,
		logger:         opts.Logger,
		metricsHandler: opts.MetricsHandler,
		metricTags:     wciconfig.WorkerControllerMetricTags.Get(opts.DynamicConfig),
	}
}

func (h *DeferredDecisionTaskHandler) Validate(
	ctx chasm.Context,
	g *ScalingGroup,
	_ chasm.TaskInvocation,
	task *workercontrollerpb.DeferredDecisionTask,
) (bool, error) {
	return g.deferredDecisionCurrent(ctx, task), nil
}

// deferredDecisionCurrent: the group's pending decision, on a running WCI that still has the group's spec.
func (g *ScalingGroup) deferredDecisionCurrent(ctx chasm.Context, task *workercontrollerpb.DeferredDecisionTask) bool {
	w, ok := g.Root.TryGet(ctx)
	if !ok {
		return false
	}
	_, hasSpec := w.ScalingGroupSpecs[g.Id]
	return w.Status == workercontrollerpb.WCI_STATUS_RUNNING && hasSpec && proto.Equal(g.DeferredDecisionTime, task.GetDeferredTime())
}

func (h *DeferredDecisionTaskHandler) Execute(
	ctx context.Context,
	ref chasm.ComponentRef,
	_ chasm.TaskAttributes,
	task *workercontrollerpb.DeferredDecisionTask,
) error {
	v, err := readGroupVersion(ctx, ref)
	if err != nil {
		return err
	}
	resp, err := fetchSnapshot(ctx, h.frontendClient, v)
	if err != nil {
		// As in the workflow: drop the decision; the next metrics poll covers it.
		h.logger.Warn("Failed to fetch snapshot for deferred scaling decision", tag.Error(err))
		wcimetrics.DeferredScalingDecisionMetricsPullFailedCount.With(
			wciMetrics(h.metricsHandler.WithTags(metrics.NamespaceTag(v.namespace)), v.deploymentName, v.buildID, "", h.metricTags().IncludeBackendTag),
		).Record(1)
		// Still consumed, so the next burst can defer again.
		_, _, err = chasm.UpdateComponent(ctx, ref, func(g *ScalingGroup, mctx chasm.MutableContext, _ any) (struct{}, error) {
			if g.deferredDecisionCurrent(mctx, task) {
				g.DeferredDecisionTime = nil
			}
			return struct{}{}, nil
		}, nil)
		return err
	}
	_, _, err = chasm.UpdateComponent(ctx, ref, func(g *ScalingGroup, mctx chasm.MutableContext, _ any) (struct{}, error) {
		if !g.deferredDecisionCurrent(mctx, task) {
			return struct{}{}, nil
		}
		// Consumed: the next deferral schedules a new decision, and this task is stale.
		g.DeferredDecisionTime = nil
		w := g.Root.Get(mctx)
		provider := w.ScalingGroupSpecs[g.Id].GetCompute().GetProviderType()
		recordOperation(metricsFor(mctx, w, provider), wcimetrics.OperationTypeDeferredScalingDecision, wcimetrics.ErrorTypeNone)
		return struct{}{}, w.ProcessDeferredScalingDecision(mctx, g.Id, task.GetTaskAdd(), task.GetEffectiveTaskTypes(), snapshotFromDescribe(resp), task.GetOrigin())
	}, nil)
	return err
}
