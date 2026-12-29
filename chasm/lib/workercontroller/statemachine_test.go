package workercontroller

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	failurepb "go.temporal.io/api/failure/v1"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/server/chasm"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
)

type transitionCase[S comparable] struct {
	name      string
	sources   []S
	dest      S
	wantTasks []string
	apply     func(ctx chasm.MutableContext, from S) (S, error)
}

// checkTransitions applies every transition from every state: allowed sources reach the
// destination and schedule the expected tasks, all others fail with ErrInvalidTransition.
func checkTransitions[S comparable](t *testing.T, all []S, cases []transitionCase[S]) {
	t.Helper()
	for _, tc := range cases {
		for _, from := range all {
			t.Run(fmt.Sprintf("%s/from_%v", tc.name, from), func(t *testing.T) {
				ctx := &chasm.MockMutableContext{}
				got, err := tc.apply(ctx, from)
				if !slices.Contains(tc.sources, from) {
					require.ErrorIs(t, err, chasm.ErrInvalidTransition)
					require.Equal(t, from, got)
					require.Empty(t, ctx.Tasks)
					return
				}
				require.NoError(t, err)
				require.Equal(t, tc.dest, got)
				var tasks []string
				for _, task := range ctx.Tasks {
					tasks = append(tasks, fmt.Sprintf("%T", task.Payload))
				}
				require.Equal(t, tc.wantTasks, tasks)
			})
		}
	}
}

var (
	allWciStatuses = []workercontrollerpb.WciStatus{
		workercontrollerpb.WCI_STATUS_RUNNING, workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW, workercontrollerpb.WCI_STATUS_MIGRATED, workercontrollerpb.WCI_STATUS_DELETED,
		workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION, workercontrollerpb.WCI_STATUS_MIGRATION_ABORTED,
	}
	allGroupStatuses = []workercontrollerpb.ScalingGroupStatus{workercontrollerpb.SCALING_GROUP_STATUS_IDLE, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF}
)

func rootAt(status workercontrollerpb.WciStatus) *WorkerControllerInstance {
	return &WorkerControllerInstance{WorkerControllerInstanceState: &workercontrollerpb.WorkerControllerInstanceState{Status: status}}
}

func groupAt(status workercontrollerpb.ScalingGroupStatus) *ScalingGroup {
	g := NewScalingGroup("g")
	g.Status = status
	g.Attempt = 1
	return g
}

func TestRootTransitions(t *testing.T) {
	run := func(apply func(*WorkerControllerInstance, chasm.MutableContext) error) func(chasm.MutableContext, workercontrollerpb.WciStatus) (workercontrollerpb.WciStatus, error) {
		return func(ctx chasm.MutableContext, from workercontrollerpb.WciStatus) (workercontrollerpb.WciStatus, error) {
			w := rootAt(from)
			err := apply(w, ctx)
			return w.Status, err
		}
	}
	checkTransitions(t, allWciStatuses, []transitionCase[workercontrollerpb.WciStatus]{
		{
			name: "delete", sources: []workercontrollerpb.WciStatus{workercontrollerpb.WCI_STATUS_RUNNING}, dest: workercontrollerpb.WCI_STATUS_DELETED,
			apply: run(func(w *WorkerControllerInstance, ctx chasm.MutableContext) error {
				return TransitionDelete.Apply(w, ctx, EventDelete{Identity: "me"})
			}),
		},
	})
}

func TestScalingGroupTransitions(t *testing.T) {
	run := func(apply func(*ScalingGroup, chasm.MutableContext) error) func(chasm.MutableContext, workercontrollerpb.ScalingGroupStatus) (workercontrollerpb.ScalingGroupStatus, error) {
		return func(ctx chasm.MutableContext, from workercontrollerpb.ScalingGroupStatus) (workercontrollerpb.ScalingGroupStatus, error) {
			g := groupAt(from)
			err := apply(g, ctx)
			return g.Status, err
		}
	}
	idle, scaling, backingOff := workercontrollerpb.SCALING_GROUP_STATUS_IDLE, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF
	failure := &failurepb.Failure{Message: "boom"}
	checkTransitions(t, allGroupStatuses, []transitionCase[workercontrollerpb.ScalingGroupStatus]{
		{
			name: "scale_decided", sources: []workercontrollerpb.ScalingGroupStatus{idle}, dest: scaling, wantTasks: []string{"*workercontrollerpb.ResizeTask"},
			apply: run(func(g *ScalingGroup, ctx chasm.MutableContext) error {
				return TransitionScaleDecided.Apply(g, ctx, EventScaleDecided{DesiredSize: 3, Destination: "aws-lambda"})
			}),
		},
		{
			name: "resize_succeeded", sources: []workercontrollerpb.ScalingGroupStatus{scaling}, dest: idle,
			apply: run(func(g *ScalingGroup, ctx chasm.MutableContext) error {
				return TransitionResizeSucceeded.Apply(g, ctx, EventResizeSucceeded{AppliedSize: 3})
			}),
		},
		{
			name: "resize_succeeded_stale", sources: []workercontrollerpb.ScalingGroupStatus{scaling}, dest: scaling, wantTasks: []string{"*workercontrollerpb.ResizeTask"},
			apply: run(func(g *ScalingGroup, ctx chasm.MutableContext) error {
				return TransitionResizeSucceededStale.Apply(g, ctx, EventResizeSucceededStale{AppliedSize: 2})
			}),
		},
		{
			name: "resize_retryable", sources: []workercontrollerpb.ScalingGroupStatus{scaling}, dest: backingOff, wantTasks: []string{"*workercontrollerpb.ScalingGroupBackoffTask"},
			apply: run(func(g *ScalingGroup, ctx chasm.MutableContext) error {
				return TransitionResizeRetryable.Apply(g, ctx, EventResizeRetryable{Failure: failure, NextAttemptTime: time.Now().Add(time.Second)})
			}),
		},
		{
			name: "backoff_elapsed", sources: []workercontrollerpb.ScalingGroupStatus{backingOff}, dest: scaling, wantTasks: []string{"*workercontrollerpb.ResizeTask"},
			apply: run(func(g *ScalingGroup, ctx chasm.MutableContext) error {
				return TransitionBackoffElapsed.Apply(g, ctx, EventBackoffElapsed{})
			}),
		},
		{
			name: "resize_failed", sources: []workercontrollerpb.ScalingGroupStatus{scaling}, dest: idle,
			apply: run(func(g *ScalingGroup, ctx chasm.MutableContext) error {
				return TransitionResizeFailed.Apply(g, ctx, EventResizeFailed{Failure: failure})
			}),
		},
	})
}

// The resize task carries the attempt and the provider type as its outbound destination.
func TestResizeAttemptsAndDestination(t *testing.T) {
	ctx := &chasm.MockMutableContext{}
	g := NewScalingGroup("g")

	require.NoError(t, TransitionScaleDecided.Apply(g, ctx, EventScaleDecided{DesiredSize: 3, Destination: "aws-lambda"}))
	require.NoError(t, TransitionResizeRetryable.Apply(g, ctx, EventResizeRetryable{NextAttemptTime: time.Now()}))
	require.NoError(t, TransitionBackoffElapsed.Apply(g, ctx, EventBackoffElapsed{Destination: "aws-lambda"}))

	require.Len(t, ctx.Tasks, 3)
	require.Equal(t, "aws-lambda", ctx.Tasks[0].Attributes.Destination)
	require.EqualValues(t, 1, ctx.Tasks[0].Payload.(*workercontrollerpb.ResizeTask).GetAttempt())
	require.EqualValues(t, 1, ctx.Tasks[1].Payload.(*workercontrollerpb.ScalingGroupBackoffTask).GetAttempt())
	require.EqualValues(t, 2, ctx.Tasks[2].Payload.(*workercontrollerpb.ResizeTask).GetAttempt())
}

func TestDecideOnlyStartsFromIdle(t *testing.T) {
	ctx := &chasm.MockMutableContext{}
	g := NewScalingGroup("g")

	require.NoError(t, g.Decide(ctx, 3, "aws-lambda", nil))
	require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, g.Status)

	// While scaling, a new decision only moves the target.
	require.NoError(t, g.Decide(ctx, 5, "aws-lambda", nil))
	require.EqualValues(t, 5, g.DesiredSize)
	require.Len(t, ctx.Tasks, 1)

	// The landed size (3) is stale against 5, so it resizes again.
	require.NoError(t, g.CompleteResize(ctx, 3, "aws-lambda", metrics.NoopMetricsHandler))
	require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, g.Status)
	require.NoError(t, g.CompleteResize(ctx, 5, "aws-lambda", metrics.NoopMetricsHandler))
	require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_IDLE, g.Status)
	require.EqualValues(t, 5, g.AppliedSize)
}

func TestResize_LatencyPerSatisfiedDecision(t *testing.T) {
	handler := metricstest.NewCaptureHandler()
	capture := handler.StartCapture()
	ctx := latencyCtx(handler, testNow)()
	g := NewScalingGroup("g")

	require.NoError(t, g.Decide(ctx, 3, "p", newOrigin(testNow.Add(-3*time.Second), wcimetrics.PathPullStats)))
	require.NoError(t, g.Decide(ctx, 5, "p", newOrigin(testNow.Add(-2*time.Second), wcimetrics.PathTaskAdd)))
	require.NoError(t, g.Decide(ctx, 6, "p", newOrigin(testNow.Add(-time.Second), wcimetrics.PathTaskAdd)))
	require.Equal(t, testNow.Add(-2*time.Second), g.PendingResizeOrigin.GetTime().AsTime(), "a busy group keeps the oldest decision")

	// Stale: only the in-flight decision is satisfied; the pending one resizes next.
	require.NoError(t, g.CompleteResize(ctx, 3, "p", handler))
	require.Equal(t, []time.Duration{3 * time.Second}, latencies(capture))
	require.Equal(t, wcimetrics.PathTaskAdd, g.ResizeOrigin.GetPath())
	require.Nil(t, g.PendingResizeOrigin)

	require.NoError(t, g.Decide(ctx, 6, "p", newOrigin(testNow.Add(-time.Second), wcimetrics.PathPullStats)))
	require.NoError(t, g.CompleteResize(ctx, 6, "p", handler))
	require.Equal(t, []time.Duration{3 * time.Second, 2 * time.Second, time.Second}, latencies(capture), "one resize satisfies both")
	require.Nil(t, g.ResizeOrigin)
	require.Nil(t, g.PendingResizeOrigin)
	r := capture.SnapshotMetric(wcimetrics.ScalingActionProcessingLatency.Name())[0]
	require.Equal(t, wcimetrics.PathPullStats, r.Tags[wcimetrics.PathTagName])
	require.Equal(t, wcimetrics.OperationTypeUpdateWorkerSetSize, r.Tags[wcimetrics.OperationTagName])
}

func TestResize_FailureClearsOrigins(t *testing.T) {
	ctx := &chasm.MockMutableContext{}
	g := NewScalingGroup("g")
	require.NoError(t, g.Decide(ctx, 3, "p", newOrigin(testNow, wcimetrics.PathPullStats)))
	require.NoError(t, g.Decide(ctx, 5, "p", newOrigin(testNow, wcimetrics.PathTaskAdd)))
	require.NoError(t, TransitionResizeFailed.Apply(g, ctx, EventResizeFailed{Failure: &failurepb.Failure{Message: "x"}}))
	require.Nil(t, g.ResizeOrigin)
	require.Nil(t, g.PendingResizeOrigin)
}

func TestNewWorkerControllerInstance(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return now }}}

	w := NewWorkerControllerInstance(ctx, "dep", "build", map[string]*workercontrollerpb.ScalingGroupSpec{"a": {}, "b": {}}, testValidationInterval)

	require.Equal(t, workercontrollerpb.WCI_STATUS_RUNNING, w.Status)
	require.Equal(t, now, w.CreateTime.AsTime())
	require.Len(t, w.ScalingGroups, 2)
	require.Equal(t, chasm.LifecycleStateRunning, w.LifecycleState(ctx))
	require.Equal(t, now, w.LastUpdateTime.AsTime())
	memo := w.Memo(ctx).(*workercontrollerpb.WorkerControllerInstanceMemo)
	require.Equal(t, "dep", memo.GetDeploymentName())
	require.Equal(t, "build", memo.GetBuildId())
	require.Equal(t, now, memo.GetLastUpdateTime().AsTime())
}

func TestLifecycleAndMutability(t *testing.T) {
	for _, tc := range []struct {
		status  workercontrollerpb.WciStatus
		closed  bool
		wantErr error
	}{
		{status: workercontrollerpb.WCI_STATUS_RUNNING},
		{status: workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW, wantErr: ErrMigrationPending},
		{status: workercontrollerpb.WCI_STATUS_MIGRATED, closed: true, wantErr: ErrClosed},
		{status: workercontrollerpb.WCI_STATUS_DELETED, closed: true, wantErr: ErrClosed},
	} {
		t.Run(tc.status.String(), func(t *testing.T) {
			w := rootAt(tc.status)
			require.Equal(t, tc.closed, w.LifecycleState(nil).IsClosed())
			require.ErrorIs(t, w.CheckMutable(), tc.wantErr)
		})
	}
}

func TestTerminate(t *testing.T) {
	w := rootAt(workercontrollerpb.WCI_STATUS_RUNNING)
	_, err := w.Terminate(&chasm.MockMutableContext{}, chasm.TerminateComponentRequest{})
	require.NoError(t, err)
	require.Equal(t, workercontrollerpb.WCI_STATUS_DELETED, w.Status)

	_, err = w.Terminate(&chasm.MockMutableContext{}, chasm.TerminateComponentRequest{})
	require.ErrorIs(t, err, ErrClosed)
}

var testNow = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// The default workercontroller.periodic_validation_interval_s.
const testValidationInterval = 6 * time.Hour

func latencyCtx(capture *metricstest.CaptureHandler, now time.Time) func() *chasm.MockMutableContext {
	txn := int64(0)
	return func() *chasm.MockMutableContext {
		txn++
		count := txn
		return &chasm.MockMutableContext{MockContext: chasm.MockContext{
			HandleExecutionInfo:  func() chasm.ExecutionInfo { return chasm.ExecutionInfo{StateTransitionCount: count} },
			HandleNow:            func(chasm.Component) time.Time { return now },
			HandleMetricsHandler: func() metrics.Handler { return capture },
		}}
	}
}

func latencies(c *metricstest.Capture) []time.Duration {
	var out []time.Duration
	for _, r := range c.SnapshotMetric(wcimetrics.ScalingActionProcessingLatency.Name()) {
		out = append(out, r.Value.(time.Duration))
	}
	return out
}
