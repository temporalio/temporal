package activity

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/chasm"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/service/history/configs"
)

func TestWorkerCommandDispatchTaskHandler_Validate(t *testing.T) {
	maxAttempts := 3
	handler := &workerCommandDispatchTaskHandler{
		config: &configs.Config{
			WorkerCommandsMaxAttempts: dynamicconfig.GetIntPropertyFn(maxAttempts),
		},
		metricsHandler: metrics.NoopMetricsHandler,
		logger:         log.NewNoopLogger(),
	}

	cancelTask := &activitypb.WorkerCommandDispatchTask{
		Command: &activitypb.WorkerCommandDispatchTask_Cancel{},
	}

	testCases := []struct {
		name     string
		status   activitypb.ActivityExecutionStatus
		task     *activitypb.WorkerCommandDispatchTask
		attempt  int
		expected bool
	}{
		{
			name:     "cancel: cancel requested",
			status:   activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
			task:     cancelTask,
			attempt:  1,
			expected: true,
		},
		{
			name:     "cancel: terminated (not yet supported)",
			status:   activitypb.ACTIVITY_EXECUTION_STATUS_TERMINATED,
			task:     cancelTask,
			attempt:  1,
			expected: false,
		},
		{
			name:     "cancel: scheduled",
			status:   activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
			task:     cancelTask,
			attempt:  1,
			expected: false,
		},
		{
			name:     "cancel: started",
			status:   activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
			task:     cancelTask,
			attempt:  1,
			expected: false,
		},
		{
			name:     "cancel: completed",
			status:   activitypb.ACTIVITY_EXECUTION_STATUS_COMPLETED,
			task:     cancelTask,
			attempt:  1,
			expected: false,
		},
		{
			name:     "cancel: at max attempts",
			status:   activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
			task:     cancelTask,
			attempt:  maxAttempts,
			expected: true,
		},
		{
			name:     "cancel: exceeds max attempts",
			status:   activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
			task:     cancelTask,
			attempt:  maxAttempts + 1,
			expected: false,
		},
		{
			name:     "unknown command type",
			status:   activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
			task:     &activitypb.WorkerCommandDispatchTask{},
			attempt:  1,
			expected: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			activity := &Activity{
				ActivityState: &activitypb.ActivityState{
					Status: tc.status,
				},
			}
			ctx := &chasm.MockContext{
				HandleExecutionKey: func() chasm.ExecutionKey {
					return chasm.ExecutionKey{
						NamespaceID: "test-ns-id",
						BusinessID:  "test-activity-id",
					}
				},
			}
			invocation := chasm.TaskInvocation{Attempt: tc.attempt}
			valid, err := handler.Validate(ctx, activity, invocation, tc.task)
			require.NoError(t, err)
			require.Equal(t, tc.expected, valid)
		})
	}
}

func TestOnActivityCancelRequestedWithoutControlQueue(t *testing.T) {
	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleNamespaceEntry: testNamespaceEntry,
			GoCtx: context.WithValue(t.Context(), ctxKeyActivityContext, &activityContext{
				config: &Config{
					EnableCancelActivityWorkerCommand: dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
				},
			}),
		},
	}
	attemptState := &activitypb.ActivityAttemptState{
		WorkerControlTaskQueue: "",
	}
	a := &Activity{
		ActivityState: &activitypb.ActivityState{
			Status: activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
		},
		LastAttempt: chasm.NewDataField(ctx, attemptState),
	}

	a.OnActivityCancelRequested(ctx, a)

	require.Empty(t, ctx.Tasks, "no task should be created when worker has no control queue")
}

// Verify that CHASM records worker_commands_sent with operation=OutboundQueueProcessor when
// it drops a cancellation after exhausting retries. A missing operation label can cause
// the metrics reporter to drop samples because the outbound queue records the same counter.
func TestWorkerCommandRetryExhaustionUsesOutboundQueueMetricLabels(t *testing.T) {
	t.Parallel()

	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)

	// Use the constructor so the capture sees the operation scope applied in production.
	handler := newWorkerCommandDispatchTaskHandler(workerCommandDispatchTaskHandlerOptions{
		Config:         &configs.Config{WorkerCommandsMaxAttempts: dynamicconfig.GetIntPropertyFn(1)},
		MetricsHandler: metricsHandler,
		Logger:         log.NewNoopLogger(),
	})
	activity := &Activity{
		ActivityState: &activitypb.ActivityState{Status: activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED},
	}
	ctx := &chasm.MockContext{HandleExecutionKey: func() chasm.ExecutionKey { return chasm.ExecutionKey{} }}
	task := &activitypb.WorkerCommandDispatchTask{
		Command: &activitypb.WorkerCommandDispatchTask_Cancel{},
	}

	// Exercise retry exhaustion by validating a cancellation task on attempt 2 with a limit of 1.
	valid, err := handler.Validate(ctx, activity, chasm.TaskInvocation{Attempt: 2}, task)
	require.NoError(t, err)
	require.False(t, valid)

	recordings := capture.SnapshotMetric(metrics.WorkerCommandsSent.Name())
	require.Len(t, recordings, 1)
	require.Equal(t, int64(1), recordings[0].Value)
	require.Equal(t, map[string]string{
		"command_type": "cancel_activity",
		"namespace":    "unknown",
		"operation":    metrics.OperationOutboundQueueProcessorScope,
		"outcome":      "max_attempts_exceeded",
	}, recordings[0].Tags)
}
