package workercontroller

import (
	"time"

	wciconfig "go.temporal.io/auto-scaled-workers/wci/client"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	scalingalgorithm "go.temporal.io/auto-scaled-workers/wci/workflow/scaling_algorithm"
	"go.temporal.io/server/chasm"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Emissions reuse the workflow's metric names and tag schemas (ASW wci/workflow/metrics_recorders.go), plus
// backend=chasm when workercontroller.metrics.tags includes it; workflow emissions carry no backend tag.

var (
	// A lost poll timer stops a WCI scaling silently; the heal re-arms it, so alert on any.
	PollTimerHealedCount = metrics.NewCounterDef(
		"worker_controller_instance_chasm_poll_timer_healed_count",
		metrics.WithDescription("Overdue metrics poll timers found and re-armed, by what found them."))
	PollLag = metrics.NewTimerDef(
		"worker_controller_instance_chasm_poll_lag",
		metrics.WithDescription("How late a metrics poll ran after its scheduled time."))
)

// healTriggerTagName says what found an overdue poll timer: a task-add, a spec update or a periodic validation.
const (
	healTriggerTagName    = "trigger"
	healTriggerTaskAdd    = "task_add"
	healTriggerUpdate     = "spec_update"
	healTriggerValidation = "validation"
)

const backendCHASM = "chasm"

// metricTagsKey carries workercontroller.metrics.tags into the components' contexts.
type metricTagsKey struct{}

type metricTagsFn = dynamicconfig.TypedPropertyFn[wciconfig.MetricTagConfig]

func includeBackendTag(ctx chasm.Context) bool {
	fn, ok := ctx.Value(metricTagsKey{}).(metricTagsFn)
	return ok && fn().IncludeBackendTag
}

// backendTags is backend=chasm when enabled, else nothing.
func backendTags(include bool) []metrics.Tag {
	if !include {
		return nil
	}
	return []metrics.Tag{metrics.StringTag(wcimetrics.BackendTagName, backendCHASM)}
}

// wciMetrics tags a namespace-tagged handler with one WCI and provider ("" for none).
func wciMetrics(h metrics.Handler, deploymentName, buildID, providerType string, includeBackend bool) metrics.Handler {
	if providerType == "" {
		providerType = wcimetrics.ComputeProviderNone
	}
	return h.WithTags(append([]metrics.Tag{
		metrics.StringTag(wcimetrics.WorkerDeploymentNameTag, deploymentName),
		metrics.StringTag(wcimetrics.WorkerDeploymentBuildIDTag, buildID),
		metrics.StringTag(wcimetrics.ComputeProviderTag, providerType),
	}, backendTags(includeBackend)...)...)
}

func metricsFor(ctx chasm.Context, w *WorkerControllerInstance, providerType string) metrics.Handler {
	return wciMetrics(ctx.MetricsHandler(), w.DeploymentName, w.BuildId, providerType, includeBackendTag(ctx))
}

// withComputePath tags compute metrics with where the call ran, so a provider moving into history shows up.
func withComputePath(h metrics.Handler, path string) metrics.Handler {
	if path == "" {
		return h
	}
	return h.WithTags(metrics.StringTag(wcimetrics.ComputePathTagName, path))
}

func recordOperation(h metrics.Handler, op string, errorType wcimetrics.ErrorType) {
	emitOperation(h, op, errorType, wcimetrics.SkippedReasonNone)
}

func recordSkippedOperation(h metrics.Handler, op string, reason wcimetrics.SkippedReason) {
	emitOperation(h, op, wcimetrics.ErrorTypeNone, reason)
}

func emitOperation(h metrics.Handler, op string, errorType wcimetrics.ErrorType, reason wcimetrics.SkippedReason) {
	wcimetrics.Operations.With(h).Record(1,
		metrics.StringTag(wcimetrics.OperationTagName, op),
		metrics.StringTag(wcimetrics.ErrorTypeTagName, string(errorType)),
		metrics.StringTag(wcimetrics.ActivityErrorTypeTagName, string(wcimetrics.ActivityErrorTypeNone)),
		metrics.StringTag(wcimetrics.SkipReasonTagName, string(reason)),
	)
}

func newOrigin(t time.Time, path string) *workercontrollerpb.ScalingOrigin {
	return &workercontrollerpb.ScalingOrigin{Time: timestamppb.New(t), Path: path}
}

// recordScalingLatency mirrors the workflow's recordLatency: trigger to successful action; nil origin skips it.
func recordScalingLatency(h metrics.Handler, origin *workercontrollerpb.ScalingOrigin, operation string, now time.Time) {
	if origin == nil {
		return
	}
	wcimetrics.ScalingActionProcessingLatency.With(h).Record(now.Sub(origin.GetTime().AsTime()),
		metrics.StringTag(wcimetrics.PathTagName, origin.GetPath()),
		metrics.StringTag(wcimetrics.OperationTagName, operation),
	)
}

func recordTaskAddSignal(h metrics.Handler, skip wcimetrics.SkippedReason) {
	wcimetrics.Signals.With(h).Record(1,
		metrics.StringTag(wcimetrics.SignalTypeTagName, wcimetrics.SignalTypeTaskAdd),
		metrics.StringTag(wcimetrics.ErrorTypeTagName, string(wcimetrics.ErrorTypeNone)),
		metrics.StringTag(wcimetrics.ActivityErrorTypeTagName, string(wcimetrics.ActivityErrorTypeNone)),
		metrics.StringTag(wcimetrics.SkipReasonTagName, string(skip)),
	)
}

func computeErrorType(err error) wcimetrics.ErrorType {
	if err == nil {
		return wcimetrics.ErrorTypeNone
	}
	return wcimetrics.ComputeProviderErrorType(err)
}

func recordBacklog(h metrics.Handler, s *scalingalgorithm.ScalingMetricsSnapshot) {
	var count int64
	var age time.Duration
	for _, q := range []*iface.QueueTypeScalingMetrics{s.Workflow, s.Activity, s.Nexus} {
		if q != nil {
			count += q.LastBacklogCount
			age = max(age, q.LastBacklogAge)
		}
	}
	wcimetrics.BacklogCount.With(h).Record(float64(count))
	wcimetrics.BacklogAge.With(h).Record(age.Seconds())
}
