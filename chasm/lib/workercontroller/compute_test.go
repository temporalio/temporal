package workercontroller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/auto-scaled-workers/wci/compute"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	scalingalgorithm "go.temporal.io/auto-scaled-workers/wci/workflow/scaling_algorithm"
	"go.temporal.io/server/chasm"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/metrics/metricstest"
	queueserrors "go.temporal.io/server/service/history/queues/errors"
)

func TestRetryable(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{err: errors.New("plain"), want: true},
		{err: context.DeadlineExceeded, want: true},
		{err: compute.NewProviderError(compute.FailureUnavailable, errors.New("x")), want: true},
		{err: compute.NewProviderError(compute.FailureThrottled, errors.New("x")), want: true},
		{err: compute.NewProviderError(compute.FailureConflict, errors.New("x")), want: true},
		{err: compute.NewProviderError(compute.FailureRejected, errors.New("x"))},
		{err: compute.NewProviderError(compute.FailureNotFound, errors.New("x"))},
		{err: compute.NewProviderError(compute.FailureAccessDenied, errors.New("x"))},
		{err: compute.NewProviderError(compute.FailureInternal, errors.New("x"))},
		{err: fmt.Errorf("wrapped: %w", ErrProviderNotSupportedOnCHASM)},
	} {
		require.Equal(t, tc.want, retryable(tc.err), "%v", tc.err)
	}
}

// invokeTest gives each transaction a fresh StateTransitionCount, as the engine does.
func invokeTest() (*WorkerControllerInstance, *ScalingGroup, func() *chasm.MockMutableContext) {
	w := rootAt(workercontrollerpb.WCI_STATUS_RUNNING)
	g := NewScalingGroup("g")
	txn := int64(0)
	next := func() *chasm.MockMutableContext {
		txn++
		count := txn
		return &chasm.MockMutableContext{MockContext: chasm.MockContext{
			HandleExecutionInfo: func() chasm.ExecutionInfo { return chasm.ExecutionInfo{StateTransitionCount: count} },
		}}
	}
	return w, g, next
}

func invokeTasks(ctx *chasm.MockMutableContext) []*workercontrollerpb.InvokeTask {
	var out []*workercontrollerpb.InvokeTask
	for _, task := range ctx.Tasks {
		if it, ok := task.Payload.(*workercontrollerpb.InvokeTask); ok {
			out = append(out, it)
		}
	}
	return out
}

func validInvoke(g *ScalingGroup, task *workercontrollerpb.InvokeTask) bool {
	ok, _ := (&InvokeTaskHandler{}).Validate(nil, g, chasm.TaskInvocation{}, task)
	return ok
}

func TestInvoke_OneInFlightAndHandOff(t *testing.T) {
	w, g, next := invokeTest()

	ctx := next()
	w.requestInvoke(ctx, g, "test-invoke", nil)
	w.requestInvoke(ctx, g, "test-invoke", nil)
	first := invokeTasks(ctx)
	require.Len(t, first, 1, "second invoke queues behind the first")
	require.EqualValues(t, 1, g.PendingInvokes)
	require.Equal(t, "test-invoke", ctx.Tasks[0].Attributes.Destination)

	ctx = next()
	w.finishInvoke(ctx, g, "test-invoke", "", "test-invoke", nil)
	second := invokeTasks(ctx)
	require.Len(t, second, 1)
	require.NotEqual(t, first[0].GetRequestId(), second[0].GetRequestId())
	require.False(t, validInvoke(g, first[0]), "finished task is invalid, so Ignore will not drop its successor")
	require.True(t, validInvoke(g, second[0]))

	ctx = next()
	w.finishInvoke(ctx, g, "test-invoke", "", "test-invoke", nil)
	require.Empty(t, invokeTasks(ctx))
	require.Zero(t, g.InflightInvokeId)
}

func TestInvoke_RetryKeepsIDThenFails(t *testing.T) {
	w, g, next := invokeTest()
	transient := compute.NewProviderError(compute.FailureUnavailable, errors.New("down"))

	ctx := next()
	w.requestInvoke(ctx, g, "p", nil)
	w.requestInvoke(ctx, g, "p", nil)
	first := invokeTasks(ctx)[0]

	ctx = next()
	w.finishInvoke(ctx, g, "p", "", "p", transient)
	require.Empty(t, invokeTasks(ctx), "the retry waits for its backoff")
	var backoffs []*workercontrollerpb.InvokeBackoffTask
	for _, task := range ctx.Tasks {
		if b, ok := task.Payload.(*workercontrollerpb.InvokeBackoffTask); ok {
			backoffs = append(backoffs, b)
			require.True(t, task.Attributes.ScheduledTime.After(ctx.Now(g)), "a timer, not an immediate retry")
			require.Empty(t, task.Attributes.Destination, "off the outbound queue, which ignores scheduled times")
		}
	}
	require.Len(t, backoffs, 1)
	require.Equal(t, first.GetRequestId(), backoffs[0].GetRequestId(), "a retry keeps the request ID")
	require.EqualValues(t, 2, backoffs[0].GetAttempt())
	require.False(t, validInvoke(g, first))
	ok, _ := (&InvokeBackoffTaskHandler{}).Validate(nil, g, chasm.TaskInvocation{}, backoffs[0])
	require.True(t, ok, "the backoff timer is current")

	ctx = next()
	w.finishInvoke(ctx, g, "p", "", "p", transient)
	require.Empty(t, invokeTasks(ctx), "retries exhausted")
	require.Zero(t, g.InflightInvokeId)
	require.Zero(t, g.PendingInvokes)
	require.Equal(t, workercontrollerpb.VALIDATION_RESULT_FAILED, w.ValidationStatus.GetResult())
	require.IsType(t, &workercontrollerpb.SignalVersionWorkflowTask{}, ctx.Tasks[len(ctx.Tasks)-1].Payload)
}

func TestInvoke_NonRetryableFailsImmediately(t *testing.T) {
	w, g, next := invokeTest()
	ctx := next()
	w.requestInvoke(ctx, g, "p", nil)

	ctx = next()
	w.finishInvoke(ctx, g, "p", "", "p", compute.NewProviderError(compute.FailureAccessDenied, errors.New("denied")))
	require.Empty(t, invokeTasks(ctx))
	require.Equal(t, workercontrollerpb.VALIDATION_RESULT_FAILED, w.ValidationStatus.GetResult())
	require.Equal(t, "denied", w.ValidationStatus.GetErrMessage())
}

func TestApplyActions_InvokeWorker(t *testing.T) {
	w, group, ctx := newDecisionTest(t, fakeAlgo{})
	require.NoError(t, w.applyActions(ctx, "g", w.spec().ScalingGroupSpecs["g"], group, []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeInvokeWorker}}, nil, nil, ""))
	require.Len(t, invokeTasks(ctx), 1)
	require.Equal(t, "wci/test-invoke", ctx.Tasks[0].Attributes.Destination)
}

func TestGroupTaskValidation(t *testing.T) {
	g := groupAt(workercontrollerpb.SCALING_GROUP_STATUS_SCALING)
	ok, err := (&ResizeTaskHandler{}).Validate(nil, g, chasm.TaskInvocation{}, &workercontrollerpb.ResizeTask{Attempt: 1})
	require.NoError(t, err)
	require.True(t, ok)
	ok, _ = (&ResizeTaskHandler{}).Validate(nil, g, chasm.TaskInvocation{}, &workercontrollerpb.ResizeTask{Attempt: 2})
	require.False(t, ok, "superseded attempt")
	ok, _ = (&ScalingGroupBackoffTaskHandler{}).Validate(nil, g, chasm.TaskInvocation{}, &workercontrollerpb.ScalingGroupBackoffTask{Attempt: 1})
	require.False(t, ok, "backoff only valid while BACKING_OFF")
}

func TestValidateAlgorithms(t *testing.T) {
	w, _, ctx := newDecisionTest(t, fakeAlgo{validateErr: errors.New("bad config")})
	err := validateAlgorithms(w.algorithmContext(ctx), w.spec(), algorithmChecksFor(&fakeCompute{}, nil, "ns"))
	require.ErrorContains(t, err, "g: bad config")
}

func TestRecordValidation(t *testing.T) {
	w := rootAt(workercontrollerpb.WCI_STATUS_RUNNING)
	ctx := &chasm.MockMutableContext{}
	w.recordValidation(ctx, nil)
	require.Equal(t, workercontrollerpb.VALIDATION_RESULT_SUCCESS, w.ValidationStatus.GetResult())
	task := ctx.Tasks[0].Payload.(*workercontrollerpb.SignalVersionWorkflowTask)

	ok, _ := (&SignalVersionWorkflowTaskHandler{}).Validate(nil, w, chasm.TaskInvocation{}, task)
	require.True(t, ok)
	w.ValidationStatus.LastValidationTime.Seconds++
	ok, _ = (&SignalVersionWorkflowTaskHandler{}).Validate(nil, w, chasm.TaskInvocation{}, task)
	require.False(t, ok, "only the newest status is sent")
}

// latencyCtx reports now and captures metrics, with a fresh StateTransitionCount per call.
func TestInvoke_LatencyFromOldestQueuedOrigin(t *testing.T) {
	handler := metricstest.NewCaptureHandler()
	capture := handler.StartCapture()
	now := testNow
	next := latencyCtx(handler, now)
	w, g := rootAt(workercontrollerpb.WCI_STATUS_RUNNING), NewScalingGroup("g")

	ctx := next()
	w.requestInvoke(ctx, g, "p", newOrigin(now.Add(-3*time.Second), wcimetrics.PathTaskAdd))
	w.requestInvoke(ctx, g, "p", newOrigin(now.Add(-2*time.Second), wcimetrics.PathPullStats))
	w.requestInvoke(ctx, g, "p", newOrigin(now.Add(-time.Second), wcimetrics.PathTaskAdd))
	require.Equal(t, wcimetrics.PathPullStats, g.PendingInvokeOrigin.GetPath(), "queued invokes keep the oldest")

	w.finishInvoke(next(), g, "p", "", "p", nil)
	w.finishInvoke(next(), g, "p", "", "p", nil)
	w.finishInvoke(next(), g, "p", "", "p", nil)
	require.Equal(t, []time.Duration{3 * time.Second, 2 * time.Second, 2 * time.Second}, latencies(capture))
	r := capture.SnapshotMetric(wcimetrics.ScalingActionProcessingLatency.Name())[0]
	require.Equal(t, wcimetrics.PathTaskAdd, r.Tags[wcimetrics.PathTagName])
	require.Equal(t, wcimetrics.OperationTypeInvokeWorker, r.Tags[wcimetrics.OperationTagName])
	require.NotContains(t, r.Tags, wcimetrics.BackendTagName, "off unless workercontroller.metrics.tags asks")
	require.Nil(t, g.InvokeOrigin)
	require.Nil(t, g.PendingInvokeOrigin)
}

func TestInvoke_FailureClearsOriginsWithoutLatency(t *testing.T) {
	handler := metricstest.NewCaptureHandler()
	capture := handler.StartCapture()
	next := latencyCtx(handler, testNow)
	w, g := rootAt(workercontrollerpb.WCI_STATUS_RUNNING), NewScalingGroup("g")

	ctx := next()
	w.requestInvoke(ctx, g, "p", newOrigin(testNow, wcimetrics.PathTaskAdd))
	w.requestInvoke(ctx, g, "p", newOrigin(testNow, wcimetrics.PathTaskAdd))
	w.finishInvoke(next(), g, "p", "", "p", compute.NewProviderError(compute.FailureAccessDenied, errors.New("denied")))

	require.Empty(t, latencies(capture))
	require.Nil(t, g.InvokeOrigin)
	require.Nil(t, g.PendingInvokeOrigin)
}

// Only transport and WCI-side failures reach the outbound circuit breaker, which covers every WCI on the provider;
// a provider's answer is about one resource. The saved result comes back unwrapped either way.
func TestDestinationDown(t *testing.T) {
	saveErr := errors.New("save failed")
	for _, tc := range []struct {
		name string
		err  error
		down bool
	}{
		{"success", nil, false},
		{"unavailable", compute.NewProviderError(compute.FailureUnavailable, errors.New("down")), false},
		{"throttled", compute.NewProviderError(compute.FailureThrottled, errors.New("slow down")), false},
		{"provider internal", compute.NewProviderError(compute.FailureInternal, errors.New("ours")), false},
		{"transport", serviceerror.NewUnavailable("no hosts"), true},
		{"wrapped transport", fmt.Errorf("compute operation invoke-worker: %w", serviceerror.NewUnavailable("no poller")), true},
		{"timeout", context.DeadlineExceeded, true},
		{"rejected", compute.NewProviderError(compute.FailureRejected, errors.New("bad config")), false},
		{"access denied", compute.NewProviderError(compute.FailureAccessDenied, errors.New("denied")), false},
		{"not supported", ErrProviderNotSupportedOnCHASM, false},
		{"cancelled", context.Canceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, save := range []error{nil, saveErr} {
				got := destinationDown(tc.err, save)
				var down *queueserrors.DestinationDownError
				require.Equal(t, tc.down, errors.As(got, &down))
				if tc.down {
					require.Equal(t, save, down.Unwrap())
				} else {
					require.Equal(t, save, got)
				}
			}
		})
	}
}

// The workflow's allow-list and launch-strategy checks also run on CHASM.
func TestValidateAlgorithms_WorkflowChecks(t *testing.T) {
	spec := func(provider iface.ComputeProviderType, algo iface.ScalingAlgorithmType) *iface.WorkerControllerInstanceSpec {
		return &iface.WorkerControllerInstanceSpec{ScalingGroupSpecs: map[string]iface.ScalingGroupSpec{"g": {
			TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
			Compute:   iface.ComputeProviderSpec{ProviderType: provider},
			Scaling:   &iface.ScalingAlgorithmSpec{ScalingAlgorithm: algo},
		}}}
	}
	for _, tc := range []struct {
		name     string
		spec     *iface.WorkerControllerInstanceSpec
		enabled  []string
		errorHas string
	}{
		{"compatible", spec(iface.ComputeProviderTypeTestInvoke, iface.ScalingAlgorithmNoSync), nil, ""},
		{"worker-set algorithm on an invoke provider", spec(iface.ComputeProviderTypeTestInvoke, iface.ScalingAlgorithmRateBased), nil, "g: Scaling Algorithm 'rate-based' is not compatible with compute provider 'test-invoke'"},
		{"invoke algorithm on a worker-set provider", spec(iface.ComputeProviderTypeTestWorkerSet, iface.ScalingAlgorithmNoSync), nil, "not compatible"},
		{"provider history can't build skips the strategy check", spec("k8s", iface.ScalingAlgorithmNoSync), nil, ""},
		{"disabled algorithm", spec(iface.ComputeProviderTypeTestWorkerSet, iface.ScalingAlgorithmRateBased), []string{"no-sync"}, "g: Could not instantiate scaling algorithm with type 'rate-based'"},
		{"enabled algorithm", spec(iface.ComputeProviderTypeTestWorkerSet, iface.ScalingAlgorithmRateBased), []string{"rate-based"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateAlgorithms(t.Context(), tc.spec, algorithmChecksFor(&fakeCompute{}, tc.enabled, "ns"))
			if tc.errorHas == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.errorHas)
			}
		})
	}
}

// Invoke, resize and per-group validation get the workflow's activity timeouts on the outbound queue.
func TestComputeTasksUseTheWorkflowTimeout(t *testing.T) {
	for _, task := range (&Library{}).Tasks() {
		switch task.GoType() {
		case reflect.TypeFor[*workercontrollerpb.InvokeTask](), reflect.TypeFor[*workercontrollerpb.ResizeTask]():
			require.Equal(t, 2*time.Minute, task.OutboundTimeout(), task.GoType().String())
		case reflect.TypeFor[*workercontrollerpb.ValidateGroupTask]():
			require.Equal(t, 15*time.Second, task.OutboundTimeout())
		default:
			require.Zero(t, task.OutboundTimeout(), task.GoType().String())
		}
	}
}
