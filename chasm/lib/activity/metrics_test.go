package activity

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestCompletionMetricsWorkerDeploymentLabelKeyParity(t *testing.T) {
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)

	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleMetricsHandler: func() metrics.Handler { return metricsHandler },
			HandleNamespaceEntry: testNamespaceEntry,
			GoCtx: context.WithValue(context.Background(), ctxKeyActivityContext, &activityContext{
				config: &Config{
					BreakdownMetricsByTaskQueue: dynamicconfig.GetBoolPropertyFnFilteredByTaskQueue(true),
				},
			}),
		},
	}
	activity := &Activity{
		ActivityState: &activitypb.ActivityState{
			ActivityType: &commonpb.ActivityType{Name: "test-activity-type"},
			ScheduleTime: timestamppb.New(defaultTime),
			TaskQueue:    &taskqueuepb.TaskQueue{Name: "test-task-queue"},
		},
		LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{
			StartedTime: timestamppb.New(defaultTime),
		}),
	}

	baseHandler := activity.baseMetricsHandler(ctx, metrics.HistoryRespondActivityTaskCompletedScope)
	completionHandler := activity.completionMetricsHandler(ctx, metrics.HistoryRespondActivityTaskCompletedScope)
	activity.emitOnCompletedMetrics(ctx, baseHandler, completionHandler, nil, true)
	activity.emitOnFailedMetrics(ctx, baseHandler, completionHandler, &failurepb.Failure{})
	activity.emitOnCanceledMetrics(ctx, completionHandler, activitypb.ACTIVITY_EXECUTION_STATUS_STARTED)
	activity.emitOnTimedOutMetrics(
		completionHandler,
		enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
	)

	expectedTags := []metrics.Tag{
		metrics.WorkerDeploymentNameTag("", false),
		metrics.WorkerDeploymentBuildIDTag("", false),
	}
	for _, metricName := range []string{
		metrics.ActivitySuccess.Name(),
		metrics.ActivityFail.Name(),
		metrics.ActivityTaskFail.Name(),
		metrics.ActivityCancel.Name(),
		metrics.ActivityTaskTimeout.Name(),
		metrics.ActivityTimeout.Name(),
		metrics.ActivityStartToCloseLatency.Name(),
		metrics.ActivityScheduleToCloseLatency.Name(),
	} {
		recordings := capture.Snapshot()[metricName]
		require.NotEmpty(t, recordings, "expected %s to be emitted", metricName)
		for _, recording := range recordings {
			for _, expectedTag := range expectedTags {
				require.Contains(t, recording.Tags, expectedTag.Key, "%s is missing label %s", metricName, expectedTag.Key)
				require.Equal(t, expectedTag.Value, recording.Tags[expectedTag.Key])
			}
		}
	}

	activity.emitOnTerminatedMetrics(activity.enrichedMetricsHandler(ctx, metrics.ActivityTerminatedScope))
	terminated := capture.Snapshot()[metrics.ActivityTerminate.Name()]
	require.Len(t, terminated, 1)
	for _, expectedTag := range expectedTags {
		require.NotContains(t, terminated[0].Tags, expectedTag.Key)
	}
}

func TestHandoffPhaseFailureRetryMetrics(t *testing.T) {
	for _, tc := range []struct {
		name           string
		awaiting       bool
		withoutOptions bool
		terminal       bool
		want           string
	}{
		{"handoff", false, false, false, "activity_handoff_phase_retry"},
		{"completion", true, false, false, "activity_external_completion_phase_retry"},
		{"completion without options", true, true, false, "activity_external_completion_phase_retry"},
		{"ordinary activity", false, true, false, ""},
		{"terminal failure", false, false, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, ctx := newHandoffRetryTestActivity(t)
			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			defer handler.StopCapture(capture)
			ctx.HandleMetricsHandler = func() metrics.Handler { return handler }
			a.AwaitingCompletion = tc.awaiting
			if tc.withoutOptions {
				a.HandoffOptions = nil
			}
			if tc.terminal {
				policy, count := a.retryPolicyAndCount(ctx, a.retryTypeForFailure())
				policy.MaximumAttempts = count
			}
			ref, err := (&persistencespb.ChasmComponentRef{NamespaceId: "namespace-id", BusinessId: "activity-id", ArchetypeId: ArchetypeID}).Marshal()
			require.NoError(t, err)
			attempt := a.LastAttempt.Get(ctx)
			_, err = a.HandleFailed(ctx, RespondFailedEvent{
				Token:   &tokenspb.Task{NamespaceId: "namespace-id", Attempt: attempt.GetCount(), ActivityAttemptStamp: attempt.GetStartedStamp(), ComponentRef: ref},
				Request: &historyservice.RespondActivityTaskFailedRequest{NamespaceId: "namespace-id", FailedRequest: &workflowservice.RespondActivityTaskFailedRequest{Failure: &failurepb.Failure{FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retryable"}}}}},
			})
			require.NoError(t, err)
			if tc.want == "" {
				require.Empty(t, capture.SnapshotMetric("activity_handoff_phase_retry"))
				require.Empty(t, capture.SnapshotMetric("activity_external_completion_phase_retry"))
			} else {
				require.Len(t, capture.SnapshotMetric(tc.want), 1)
			}
		})
	}
}

func TestHandoffPhaseTimeoutMetrics(t *testing.T) {
	for _, tc := range []struct {
		name        string
		awaiting    bool
		timeout     enumspb.TimeoutType
		terminal    bool
		wantTimeout string
		wantRetry   string
	}{
		{"handoff timeout retry", false, enumspb.TIMEOUT_TYPE_START_TO_HANDOFF, false, "activity_handoff_phase_timeout", "activity_handoff_phase_retry"},
		{"completion timeout retry", true, enumspb.TIMEOUT_TYPE_HANDOFF_TO_CLOSE, false, "activity_external_completion_phase_timeout", "activity_external_completion_phase_retry"},
		{"handoff start to close retry", false, enumspb.TIMEOUT_TYPE_START_TO_CLOSE, false, "activity_handoff_phase_timeout", "activity_handoff_phase_retry"},
		{"completion start to close retry", true, enumspb.TIMEOUT_TYPE_START_TO_CLOSE, false, "activity_external_completion_phase_timeout", "activity_external_completion_phase_retry"},
		{"handoff heartbeat terminal", false, enumspb.TIMEOUT_TYPE_HEARTBEAT, true, "activity_handoff_phase_timeout", ""},
		{"completion heartbeat terminal", true, enumspb.TIMEOUT_TYPE_HEARTBEAT, true, "activity_external_completion_phase_timeout", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, ctx := newHandoffRetryTestActivity(t)
			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			defer handler.StopCapture(capture)
			ctx.HandleMetricsHandler = func() metrics.Handler { return handler }
			a.AwaitingCompletion = tc.awaiting
			if tc.terminal {
				policy, count := a.retryPolicyAndCount(ctx, retryTypeForTimeout(true, tc.awaiting, tc.timeout))
				policy.MaximumAttempts = count
			}
			require.NoError(t, a.handleTimeout(ctx, tc.timeout))
			records := capture.SnapshotMetric(tc.wantTimeout)
			require.Len(t, records, 1)
			require.Equal(t, map[string]string{"namespace": "test-namespace", "activityType": "test-activity", "taskqueue": "test-queue"}, records[0].Tags)
			if tc.wantRetry != "" {
				require.Len(t, capture.SnapshotMetric(tc.wantRetry), 1)
			} else {
				require.Empty(t, capture.SnapshotMetric("activity_handoff_phase_retry"))
				require.Empty(t, capture.SnapshotMetric("activity_external_completion_phase_retry"))
			}
		})
	}
}

func TestHandoffMetrics(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name                string
		alreadyRecorded     bool
		updateError         error
		expectedMetricCount int
		taskQueueBreakdown  bool
		expectedTaskQueue   string
	}{
		{
			name:                "EmitsMetricForNewHandoff",
			expectedMetricCount: 1,
			expectedTaskQueue:   "__omitted__",
		},
		{
			name:                "EmitsMetricWithTaskQueueBreakdown",
			expectedMetricCount: 1,
			taskQueueBreakdown:  true,
			expectedTaskQueue:   "test-task-queue",
		},
		{
			name:            "NoMetricForDuplicateHandoff",
			alreadyRecorded: true,
		},
		{
			name:        "NoMetricWhenUpdateFails",
			updateError: serviceerror.NewUnavailable("persistence unavailable"),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(capture)

			ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{
				HandleNow:            func(chasm.Component) time.Time { return defaultTime },
				HandleMetricsHandler: func() metrics.Handler { return metricsHandler },
				HandleNamespaceEntry: testNamespaceEntry,
				GoCtx: context.WithValue(t.Context(), ctxKeyActivityContext, &activityContext{
					config: &Config{
						BreakdownMetricsByTaskQueue: dynamicconfig.GetBoolPropertyFnFilteredByTaskQueue(test.taskQueueBreakdown),
					},
				}),
			}}
			activity := &Activity{
				ActivityState: &activitypb.ActivityState{
					ActivityType:       &commonpb.ActivityType{Name: "test-activity-type"},
					TaskQueue:          &taskqueuepb.TaskQueue{Name: "test-task-queue"},
					Status:             activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
					AwaitingCompletion: test.alreadyRecorded,
				},
				LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{Count: 1, StartedStamp: 3}),
			}

			if test.alreadyRecorded {
				activity.HandoffTime = timestamppb.New(defaultTime)
			}

			controller := gomock.NewController(t)
			ns := testNamespaceEntry()
			registry := namespace.NewMockRegistry(controller)
			registry.EXPECT().GetNamespaceByID(ns.ID()).Return(ns, nil)
			h := &handler{namespaceRegistry: registry, config: &Config{
				Enabled:                  dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
				StandaloneHandoffEnabled: dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
			}}

			ref, err := (&persistencespb.ChasmComponentRef{
				NamespaceId: ns.ID().String(),
				BusinessId:  "activity-id",
				ArchetypeId: ArchetypeID,
			}).Marshal()
			require.NoError(t, err)
			token, err := (&tokenspb.Task{
				NamespaceId:          ns.ID().String(),
				Attempt:              1,
				ActivityAttemptStamp: 3,
				ComponentRef:         ref,
			}).Marshal()
			require.NoError(t, err)

			engine := chasm.NewMockEngine(controller)
			engine.EXPECT().UpdateComponent(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, _ chasm.ComponentRef, update func(chasm.MutableContext, chasm.Component) error, _ ...chasm.TransitionOption) ([]byte, error) {
					// Evaluate the mutation before returning the simulated write result.
					require.NoError(t, update(ctx, activity))
					return ref, test.updateError
				},
			)

			_, err = h.RespondActivityTaskHandoff(chasm.NewEngineContext(t.Context(), engine), &activitypb.RespondActivityTaskHandoffRequest{
				NamespaceId: ns.ID().String(),
				BusinessId:  "activity-id",
				FrontendRequest: &workflowservice.RespondActivityTaskHandoffRequest{
					TaskToken: token,
				},
			})
			if test.updateError != nil {
				require.ErrorIs(t, err, test.updateError)
			} else {
				require.NoError(t, err)
			}

			recordings := capture.SnapshotMetric(metrics.ActivityHandoff.Name())
			require.Len(t, recordings, test.expectedMetricCount)
			if test.expectedMetricCount > 0 {
				require.Equal(t, int64(1), recordings[0].Value)
				require.Equal(t, map[string]string{
					metrics.NamespaceTag("").Key:                                               ns.Name().String(),
					metrics.OperationTag("").Key:                                               metrics.HistoryRespondActivityTaskHandoffScope,
					metrics.ActivityTypeTag("").Key:                                            "test-activity-type",
					metrics.UnsafeTaskQueueTag("").Key:                                         test.expectedTaskQueue,
					metrics.WorkflowTypeTag("").Key:                                            WorkflowTypeTag,
					metrics.VersioningBehaviorTag(enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED).Key: enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED.String(),
				}, recordings[0].Tags)
			}
		})
	}
}
