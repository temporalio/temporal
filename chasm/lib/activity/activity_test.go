package activity

import (
	"cmp"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apiactivitypb "go.temporal.io/api/activity/v1" //nolint:importas
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	commonlinks "go.temporal.io/server/common/links"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/searchattribute/sadefs"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	test "go.temporal.io/server/common/testing"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestWorkflowActivityAttemptUsesLatestFailure(t *testing.T) {
	t.Parallel()
	ctx := &chasm.MockMutableContext{}
	a := NewEmbeddedActivity(ctx, &commonpb.ActivityType{Name: "activity"}, timestamppb.New(time.Unix(100, 0)), &apiactivitypb.ActivityOptions{})
	attempt := a.LastAttempt.Get(ctx)
	attempt.Count = 2
	attempt.LastFailureDetails = &activitypb.ActivityAttemptState_LastFailureDetails{
		Failure: &failurepb.Failure{Message: "first failure"},
	}
	require.Equal(t, "first failure", a.WorkflowActivityAttempt(ctx).LastFailure.GetMessage())
	attempt.LastFailureDetails = &activitypb.ActivityAttemptState_LastFailureDetails{
		Failure: &failurepb.Failure{Message: "latest failure"},
	}
	projected := a.WorkflowActivityAttempt(ctx)
	require.Equal(t, int32(2), projected.Attempt)
	require.Equal(t, "latest failure", projected.LastFailure.GetMessage())
}

func TestSearchAttributesIncludesExecutionTime(t *testing.T) {
	testTime := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	testCases := []struct {
		name       string
		startDelay time.Duration
	}{
		{name: "without start delay"},
		{name: "with start delay", startDelay: 5 * time.Minute},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &chasm.MockMutableContext{
				MockContext: chasm.MockContext{
					HandleNow: func(chasm.Component) time.Time { return testTime },
				},
			}

			activity, err := NewStandaloneActivity(ctx, &workflowservice.StartActivityExecutionRequest{
				Namespace:           "ns",
				ActivityId:          "act",
				ActivityType:        &commonpb.ActivityType{Name: "T"},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: "tq"},
				StartToCloseTimeout: durationpb.New(10 * time.Second),
				StartDelay:          durationpb.New(tc.startDelay),
			})
			require.NoError(t, err)

			var executionTime time.Time
			for _, sa := range activity.SearchAttributes(ctx) {
				if sa.Field == sadefs.ExecutionTime {
					var ok bool
					executionTime, ok = sa.Value.Value().(time.Time)
					require.True(t, ok)
					break
				}
			}
			require.False(t, executionTime.IsZero(), "SearchAttributes must include ExecutionTime")
			require.Equal(t, testTime.Add(tc.startDelay), executionTime)
		})
	}
}

func TestStandaloneActivityPropagatesNexusSerializationContext(t *testing.T) {
	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleNow: func(chasm.Component) time.Time { return time.Now() },
			HandleExecutionKey: func() chasm.ExecutionKey {
				return chasm.ExecutionKey{NamespaceID: "namespace-id", BusinessID: "activity-id", RunID: "run-id"}
			},
		},
	}
	serializationContext := &nexuspb.PropagatedSerializationContext{
		Endpoint:  "endpoint",
		Service:   "service",
		Operation: "operation",
	}
	activity, err := NewStandaloneActivity(ctx, &workflowservice.StartActivityExecutionRequest{
		ActivityType:                        &commonpb.ActivityType{Name: "activity"},
		TaskQueue:                           &taskqueuepb.TaskQueue{Name: "task-queue"},
		StartToCloseTimeout:                 durationpb.New(time.Minute),
		PropagatedNexusSerializationContext: serializationContext,
	})
	require.NoError(t, err)

	response, err := activity.GenerateRecordActivityTaskStartedResponse(ctx, "namespace")
	require.NoError(t, err)
	require.Equal(t, serializationContext, response.GetNexusSerializationContext())
	require.Equal(t, serializationContext, activity.buildActivityExecutionInfo(ctx, &workflowservice.DescribeActivityExecutionRequest{}).GetPropagatedNexusSerializationContext())
	require.Equal(t, serializationContext, activity.buildPollActivityExecutionResponse(ctx).GetFrontendResponse().GetPropagatedNexusSerializationContext())
}

func TestHandleStarted(t *testing.T) {
	testTime := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	testRequestID := "test-request-id"
	testStamp := int32(1)
	// startedTime is the StartedTime set on an in-progress attempt during setup. The idempotent
	// retry cases assert the response echoes it, rather than testTime (the mocked now) that a fresh
	// transition would stamp, proving no new transition occurred.
	startedTime := timestamppb.New(testTime.Add(-1 * time.Minute))

	testCases := []struct {
		name             string
		activityStatus   activitypb.ActivityExecutionStatus
		attemptStamp     int32
		requestStamp     int32
		startRequestID   string
		requestID        string
		attemptCount     int32
		dispatchTime     *timestamppb.Timestamp
		metricSamples    int
		metricLatency    time.Duration
		expectLastWorker bool
		checkOutcome     func(t *testing.T, response *historyservice.RecordActivityTaskStartedResponse, err error)
	}{
		{
			name:             "successful transition from scheduled",
			activityStatus:   activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
			attemptStamp:     testStamp,
			requestStamp:     testStamp,
			requestID:        testRequestID,
			metricSamples:    1,
			metricLatency:    30 * time.Second,
			expectLastWorker: true,
			checkOutcome: func(t *testing.T, response *historyservice.RecordActivityTaskStartedResponse, err error) {
				require.Equal(t, int32(1), response.Attempt)
				require.NoError(t, err)
			},
		},
		{
			// Latency is measured from the attempt's dispatch time, 10s ago, not from the schedule
			// time 30s ago: a retry excludes the earlier attempts and the backoff between them.
			name:             "successful transition from scheduled - retry attempt",
			activityStatus:   activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
			attemptStamp:     testStamp,
			requestStamp:     testStamp,
			requestID:        testRequestID,
			attemptCount:     2,
			dispatchTime:     timestamppb.New(testTime.Add(-10 * time.Second)),
			metricSamples:    1,
			metricLatency:    10 * time.Second,
			expectLastWorker: true,
			checkOutcome: func(t *testing.T, response *historyservice.RecordActivityTaskStartedResponse, err error) {
				require.Equal(t, int32(2), response.Attempt)
				require.NoError(t, err)
			},
		},
		{
			name:           "idempotent retry - same request ID",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
			attemptStamp:   testStamp,
			requestStamp:   testStamp,
			startRequestID: testRequestID,
			requestID:      testRequestID,
			checkOutcome: func(t *testing.T, response *historyservice.RecordActivityTaskStartedResponse, err error) {
				require.Equal(t, int32(1), response.Attempt)
				require.NoError(t, err)
			},
		},
		{
			name:           "idempotent retry - cancel requested",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
			attemptStamp:   testStamp,
			requestStamp:   testStamp,
			startRequestID: testRequestID,
			requestID:      testRequestID,
			checkOutcome: func(t *testing.T, response *historyservice.RecordActivityTaskStartedResponse, err error) {
				require.NoError(t, err)
				require.Equal(t, int32(1), response.Attempt)
				require.Equal(t, startedTime, response.StartedTime)
			},
		},
		{
			name:           "error - cancel requested with different request ID",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
			attemptStamp:   testStamp,
			requestStamp:   testStamp,
			startRequestID: "different-request-id",
			requestID:      testRequestID,
			checkOutcome: func(t *testing.T, response *historyservice.RecordActivityTaskStartedResponse, err error) {
				require.ErrorAs(t, err, new(*serviceerrors.ObsoleteMatchingTask))
			},
		},
		{
			name:           "idempotent retry - pause requested",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
			attemptStamp:   testStamp,
			requestStamp:   testStamp,
			startRequestID: testRequestID,
			requestID:      testRequestID,
			checkOutcome: func(t *testing.T, response *historyservice.RecordActivityTaskStartedResponse, err error) {
				require.NoError(t, err)
				require.Equal(t, int32(1), response.Attempt)
				require.Equal(t, startedTime, response.StartedTime)
			},
		},
		{
			name:           "idempotent retry - reset requested",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
			attemptStamp:   testStamp,
			requestStamp:   testStamp,
			startRequestID: testRequestID,
			requestID:      testRequestID,
			checkOutcome: func(t *testing.T, response *historyservice.RecordActivityTaskStartedResponse, err error) {
				require.NoError(t, err)
				require.Equal(t, int32(1), response.Attempt)
				require.Equal(t, startedTime, response.StartedTime)
			},
		},
		{
			name:           "error - already started with different request ID",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
			attemptStamp:   testStamp,
			requestStamp:   testStamp,
			startRequestID: "different-request-id",
			requestID:      testRequestID,
			checkOutcome: func(t *testing.T, response *historyservice.RecordActivityTaskStartedResponse, err error) {
				require.ErrorAs(t, err, new(*serviceerrors.ObsoleteMatchingTask))
			},
		},
		{
			name:           "error - stamp mismatch",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
			attemptStamp:   testStamp,
			requestStamp:   testStamp + 1,
			requestID:      testRequestID,
			checkOutcome: func(t *testing.T, response *historyservice.RecordActivityTaskStartedResponse, err error) {
				require.ErrorAs(t, err, new(*serviceerrors.ObsoleteMatchingTask))
			},
		},
		{
			name:           "error - invalid transition from completed",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_COMPLETED,
			attemptStamp:   testStamp,
			requestStamp:   testStamp,
			requestID:      testRequestID,
			checkOutcome: func(t *testing.T, response *historyservice.RecordActivityTaskStartedResponse, err error) {
				require.ErrorAs(t, err, new(*serviceerrors.ObsoleteMatchingTask))
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			metricsHandler := metricstest.NewCaptureHandler()
			metricCapture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(metricCapture)
			namespaceEntry := namespace.NewLocalNamespaceForTest(
				&persistencespb.NamespaceInfo{Id: "test-namespace-id", Name: "test-namespace"},
				&persistencespb.NamespaceConfig{},
				"active-cluster",
			)
			// Setup mock context
			ctx := &chasm.MockMutableContext{
				MockContext: chasm.MockContext{
					HandleNow: func(chasm.Component) time.Time { return testTime },
					HandleExecutionKey: func() chasm.ExecutionKey {
						return chasm.ExecutionKey{
							NamespaceID: "test-namespace-id",
							BusinessID:  "test-activity-id",
							RunID:       "test-run-id",
						}
					},
					HandleNamespaceEntry: func() *namespace.Namespace { return namespaceEntry },
					HandleMetricsHandler: func() metrics.Handler { return metricsHandler },
					GoCtx: context.WithValue(context.Background(), ctxKeyActivityContext, &activityContext{
						config: &Config{
							BreakdownMetricsByTaskQueue:       dynamicconfig.GetBoolPropertyFnFilteredByTaskQueue(true),
							EnableCancelActivityWorkerCommand: dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
						},
					}),
				},
			}
			ctx.GoCtx = headers.SetPrincipal(ctx.GoCtx, &commonpb.Principal{Type: "jwt", Name: "poll-worker"})

			// Setup activity state
			attemptState := &activitypb.ActivityAttemptState{
				Count:          cmp.Or(tc.attemptCount, 1),
				Stamp:          tc.attemptStamp,
				StartRequestId: tc.startRequestID,
				DispatchTime:   tc.dispatchTime,
			}
			// A recorded start request ID means this attempt was previously started.
			if tc.startRequestID != "" {
				attemptState.StartedTime = startedTime
			}

			// Determine heartbeat timeout based on test case
			heartbeatTimeout := 1 * time.Minute
			if tc.name == "successful transition without heartbeat timeout" {
				heartbeatTimeout = 0
			}

			activity := &Activity{
				ActivityState: &activitypb.ActivityState{
					ActivityType:           &commonpb.ActivityType{Name: "test-activity-type"},
					Status:                 tc.activityStatus,
					TaskQueue:              &taskqueuepb.TaskQueue{Name: "test-task-queue"},
					ScheduleToCloseTimeout: durationpb.New(10 * time.Minute),
					ScheduleToStartTimeout: durationpb.New(2 * time.Minute),
					StartToCloseTimeout:    durationpb.New(3 * time.Minute),
					HeartbeatTimeout:       durationpb.New(heartbeatTimeout),
					ScheduleTime:           timestamppb.New(testTime.Add(-30 * time.Second)),
				},
				LastAttempt: chasm.NewDataField(ctx, attemptState),
				RequestData: chasm.NewDataField(ctx, &activitypb.ActivityRequestData{
					Input: &commonpb.Payloads{
						Payloads: []*commonpb.Payload{{Data: []byte("test-input")}},
					},
					Header: &commonpb.Header{
						Fields: map[string]*commonpb.Payload{
							"test-header": {Data: []byte("test-value")},
						},
					},
				}),
				Outcome: chasm.NewDataField(ctx, &activitypb.ActivityOutcome{}),
			}

			// Create request
			request := &historyservice.RecordActivityTaskStartedRequest{
				Stamp:     tc.requestStamp,
				RequestId: tc.requestID,
				PollRequest: &workflowservice.PollActivityTaskQueueRequest{
					Namespace: "test-namespace",
					Identity:  "poll-worker-identity",
				},
			}

			// Execute HandleStarted
			response, err := activity.HandleStarted(ctx, request)

			tc.checkOutcome(t, response, err)
			if tc.expectLastWorker {
				require.Equal(t, "poll-worker-identity", attemptState.GetLastWorkerIdentity())
				protorequire.ProtoEqual(t, &commonpb.Principal{Type: "jwt", Name: "poll-worker"}, attemptState.GetLastWorkerPrincipal())
			}
			recordings := metricCapture.Snapshot()[metrics.TaskScheduleToStartLatency.Name()]
			require.Len(t, recordings, tc.metricSamples)
			if tc.metricSamples > 0 {
				require.Equal(t, tc.metricLatency, recordings[0].Value)
			}
		})
	}
}

func TestActivityTerminate(t *testing.T) {
	testCases := []struct {
		name           string
		activityStatus activitypb.ActivityExecutionStatus
		expectErr      string
	}{
		{
			name:           "terminate scheduled activity",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
		},
		{
			name:           "terminate started activity",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
		},
		{
			name:           "terminate cancel-requested activity",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
		},
		{
			name:           "error on completed activity",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_COMPLETED,
			expectErr:      "no running activity execution: it closed with status Completed",
		},
		{
			// This request carries no request id, so it cannot be recognized as a retry of the one
			// that terminated the activity. TestRequestDeduplicationAfterTerminalState covers the
			// retry that can be.
			name:           "error on already terminated activity",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_TERMINATED,
			expectErr:      "no running activity execution: it closed with status Terminated",
		},
		{
			name:           "error on failed activity",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_FAILED,
			expectErr:      "no running activity execution: it closed with status Failed",
		},
		{
			name:           "error on timed out activity",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_TIMED_OUT,
			expectErr:      "no running activity execution: it closed with status TimedOut",
		},
		{
			name:           "error on canceled activity",
			activityStatus: activitypb.ACTIVITY_EXECUTION_STATUS_CANCELED,
			expectErr:      "no running activity execution: it closed with status Canceled",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &chasm.MockMutableContext{
				MockContext: chasm.MockContext{
					HandleNow:            func(chasm.Component) time.Time { return defaultTime },
					HandleNamespaceEntry: testNamespaceEntry,
					GoCtx: context.WithValue(context.Background(), ctxKeyActivityContext, &activityContext{
						config: &Config{
							BreakdownMetricsByTaskQueue:       dynamicconfig.GetBoolPropertyFnFilteredByTaskQueue(true),
							EnableCancelActivityWorkerCommand: dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
						},
					}),
				},
			}

			activity := &Activity{
				ActivityState: &activitypb.ActivityState{
					ActivityType:           &commonpb.ActivityType{Name: "test-activity-type"},
					Status:                 tc.activityStatus,
					TaskQueue:              &taskqueuepb.TaskQueue{Name: "test-task-queue"},
					ScheduleToCloseTimeout: durationpb.New(10 * time.Minute),
					ScheduleToStartTimeout: durationpb.New(2 * time.Minute),
					StartToCloseTimeout:    durationpb.New(3 * time.Minute),
				},
				LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{Count: 1}),
				Outcome:     chasm.NewDataField(ctx, &activitypb.ActivityOutcome{}),
			}

			_, err := activity.Terminate(ctx, chasm.TerminateComponentRequest{
				Reason: "Delete activity execution",
			})

			if tc.expectErr != "" {
				require.EqualError(t, err, tc.expectErr)
				require.Equal(t, tc.activityStatus, activity.Status, "expected no state change on error")
			} else {
				require.NoError(t, err)
				require.Equal(t, activitypb.ACTIVITY_EXECUTION_STATUS_TERMINATED, activity.Status)
			}
		})
	}
}

func TestRecordHeartbeatPauseResetCancelFlags(t *testing.T) {
	testTime := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	const (
		namespaceID = "test-namespace-id"
		activityID  = "test-activity-id"
		runID       = "test-run-id"
		attempt     = int32(1)
	)

	componentRef, err := (&persistencespb.ChasmComponentRef{
		NamespaceId: namespaceID,
		BusinessId:  activityID,
		RunId:       runID,
	}).Marshal()
	require.NoError(t, err)

	testCases := []struct {
		name             string
		status           activitypb.ActivityExecutionStatus
		resetShouldPause bool
		wantPaused       bool
		wantReset        bool
		wantCancel       bool
	}{
		{
			name:   "no pause or reset returns zero flags",
			status: activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
		},
		{
			// Regression guard: reset must propagate to the next heartbeat response
			// immediately so the worker can abort the in-flight attempt; previously
			// reset was withheld until the next retry.
			name:      "RESET_REQUESTED status propagates ActivityReset on next heartbeat",
			status:    activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
			wantReset: true,
		},
		{
			name:       "PAUSE_REQUESTED status propagates ActivityPaused",
			status:     activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
			wantPaused: true,
		},
		{
			name:             "reset with keep-paused propagates only reset",
			status:           activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
			resetShouldPause: true,
			wantReset:        true,
		},
		{
			name:       "cancel requested status propagates CancelRequested",
			status:     activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
			wantCancel: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &chasm.MockMutableContext{
				MockContext: chasm.MockContext{
					HandleNow: func(chasm.Component) time.Time { return testTime },
					HandleExecutionKey: func() chasm.ExecutionKey {
						return chasm.ExecutionKey{
							NamespaceID: namespaceID,
							BusinessID:  activityID,
							RunID:       runID,
						}
					},
				},
			}

			act := &Activity{
				ActivityState: &activitypb.ActivityState{
					Status:           tc.status,
					HeartbeatTimeout: durationpb.New(0),
					ResetShouldPause: tc.resetShouldPause,
				},
				LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{Count: attempt}),
			}

			token := &tokenspb.Task{
				NamespaceId:  namespaceID,
				Attempt:      attempt,
				ComponentRef: componentRef,
			}
			req := &historyservice.RecordActivityTaskHeartbeatRequest{
				NamespaceId:      namespaceID,
				HeartbeatRequest: &workflowservice.RecordActivityTaskHeartbeatRequest{},
			}

			resp, err := act.RecordHeartbeat(ctx, WithToken[*historyservice.RecordActivityTaskHeartbeatRequest]{
				Token:   token,
				Request: req,
			})

			require.NoError(t, err)
			require.Equal(t, tc.wantPaused, resp.ActivityPaused, "ActivityPaused")
			require.Equal(t, tc.wantReset, resp.ActivityReset, "ActivityReset")
			require.Equal(t, tc.wantCancel, resp.CancelRequested, "CancelRequested")
		})
	}
}

func TestRecordHeartbeatMetrics(t *testing.T) {
	const (
		namespaceID   = "test-namespace-id"
		namespaceName = "test-namespace"
		activityID    = "test-activity-id"
		runID         = "test-run-id"
		attempt       = int32(1)
	)
	componentRef, err := (&persistencespb.ChasmComponentRef{
		NamespaceId: namespaceID,
		BusinessId:  activityID,
		RunId:       runID,
	}).Marshal()
	require.NoError(t, err)

	testCases := []struct {
		name       string
		details    *commonpb.Payloads
		hasDetails string
	}{
		{name: "without details", hasDetails: "false"},
		{
			name: "with details",
			details: &commonpb.Payloads{Payloads: []*commonpb.Payload{{
				Data: []byte("heartbeat details"),
			}}},
			hasDetails: "true",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			captureHandler := metricstest.NewCaptureHandler()
			capture := captureHandler.StartCapture()
			ctx := &chasm.MockMutableContext{
				MockContext: chasm.MockContext{
					HandleNow: func(chasm.Component) time.Time { return defaultTime },
					HandleExecutionKey: func() chasm.ExecutionKey {
						return chasm.ExecutionKey{
							NamespaceID: namespaceID,
							BusinessID:  activityID,
							RunID:       runID,
						}
					},
					HandleMetricsHandler: func() metrics.Handler {
						return captureHandler.WithTags(metrics.NamespaceTag(namespaceName))
					},
				},
			}
			act := &Activity{
				ActivityState: &activitypb.ActivityState{
					Status:           activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
					HeartbeatTimeout: durationpb.New(0),
				},
				LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{Count: attempt}),
			}
			_, err := act.RecordHeartbeat(ctx, WithToken[*historyservice.RecordActivityTaskHeartbeatRequest]{
				Token: &tokenspb.Task{
					NamespaceId:  namespaceID,
					Attempt:      attempt,
					ComponentRef: componentRef,
				},
				Request: &historyservice.RecordActivityTaskHeartbeatRequest{
					NamespaceId: namespaceID,
					HeartbeatRequest: &workflowservice.RecordActivityTaskHeartbeatRequest{
						Details: tc.details,
					},
				},
			})
			require.NoError(t, err)

			snapshot := capture.Snapshot()
			heartbeatCount := snapshot[metrics.ActivityHeartbeatCount.Name()]
			require.Len(t, heartbeatCount, 1)
			require.Equal(t, int64(1), heartbeatCount[0].Value)
			require.Equal(t, namespaceName, heartbeatCount[0].Tags["namespace"])
			require.Equal(t, metrics.HistoryRecordActivityTaskHeartbeatScope, heartbeatCount[0].Tags["operation"])
			require.Equal(t, tc.hasDetails, heartbeatCount[0].Tags["has_details"])

			payloadSize := snapshot[metrics.ActivityPayloadSize.Name()]
			if tc.details == nil {
				require.Empty(t, payloadSize)
			} else {
				require.Len(t, payloadSize, 1)
				require.Equal(t, int64(tc.details.Size()), payloadSize[0].Value)
				require.Equal(t, namespaceName, payloadSize[0].Tags["namespace"])
				require.Equal(t, metrics.HistoryRecordActivityTaskHeartbeatScope, payloadSize[0].Tags["operation"])
			}
		})
	}
}

func TestActivityTaskTokenAttemptStampRejectsTokenFromBeforeAttemptReset(t *testing.T) {
	testTime := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	const (
		namespaceID = "test-namespace-id"
		activityID  = "test-activity-id"
		runID       = "test-run-id"
		attempt     = int32(1)
	)

	componentRef, err := (&persistencespb.ChasmComponentRef{
		NamespaceId: namespaceID,
		BusinessId:  activityID,
		RunId:       runID,
	}).Marshal()
	require.NoError(t, err)

	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleNow: func(chasm.Component) time.Time { return testTime },
			HandleExecutionKey: func() chasm.ExecutionKey {
				return chasm.ExecutionKey{
					NamespaceID: namespaceID,
					BusinessID:  activityID,
					RunID:       runID,
				}
			},
		},
	}

	act := &Activity{
		ActivityState: &activitypb.ActivityState{
			Status:           activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
			HeartbeatTimeout: durationpb.New(0),
		},
		LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{
			Count:        attempt,
			Stamp:        7,
			StartedStamp: 7,
		}),
	}
	originalToken := &tokenspb.Task{
		NamespaceId:          namespaceID,
		Attempt:              attempt,
		ComponentRef:         componentRef,
		ActivityAttemptStamp: act.LastAttempt.Get(ctx).GetStamp(),
	}
	req := &historyservice.RecordActivityTaskHeartbeatRequest{
		NamespaceId:      namespaceID,
		HeartbeatRequest: &workflowservice.RecordActivityTaskHeartbeatRequest{},
	}

	_, err = act.RecordHeartbeat(ctx, WithToken[*historyservice.RecordActivityTaskHeartbeatRequest]{
		Token:   originalToken,
		Request: req,
	})
	require.NoError(t, err)

	resetAttempt := act.LastAttempt.Get(ctx)
	resetAttempt.Count = attempt
	resetAttempt.Stamp++
	resetAttempt.StartedStamp = resetAttempt.GetStamp()

	resetToken := &tokenspb.Task{
		NamespaceId:          namespaceID,
		Attempt:              attempt,
		ComponentRef:         componentRef,
		ActivityAttemptStamp: resetAttempt.GetStamp(),
	}
	require.Equal(t, originalToken.GetAttempt(), resetToken.GetAttempt())
	require.NotEqual(t, originalToken.GetActivityAttemptStamp(), resetToken.GetActivityAttemptStamp())

	_, err = act.RecordHeartbeat(ctx, WithToken[*historyservice.RecordActivityTaskHeartbeatRequest]{
		Token:   originalToken,
		Request: req,
	})
	var notFoundErr *serviceerror.NotFound
	require.ErrorAs(t, err, &notFoundErr)

	_, err = act.HandleCompleted(ctx, RespondCompletedEvent{
		Token: originalToken,
		Request: &historyservice.RespondActivityTaskCompletedRequest{
			NamespaceId: namespaceID,
		},
	})
	require.ErrorAs(t, err, &notFoundErr)

	_, err = act.RecordHeartbeat(ctx, WithToken[*historyservice.RecordActivityTaskHeartbeatRequest]{
		Token:   resetToken,
		Request: req,
	})
	require.NoError(t, err)
}

func TestActivityTaskTokenLegacyStampCompatibility(t *testing.T) {
	testTime := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	const (
		namespaceID = "test-namespace-id"
		activityID  = "test-activity-id"
		runID       = "test-run-id"
	)

	componentRef, err := (&persistencespb.ChasmComponentRef{
		NamespaceId: namespaceID,
		BusinessId:  activityID,
		RunId:       runID,
	}).Marshal()
	require.NoError(t, err)

	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleNow: func(chasm.Component) time.Time { return testTime },
			HandleExecutionKey: func() chasm.ExecutionKey {
				return chasm.ExecutionKey{
					NamespaceID: namespaceID,
					BusinessID:  activityID,
					RunID:       runID,
				}
			},
		},
	}

	testCases := []struct {
		name         string
		attempt      int32
		tokenStamp   int32
		currentStamp int32
		startedStamp int32
	}{
		{
			name:         "token from Matching without attempt stamp",
			attempt:      2,
			currentStamp: 11,
			startedStamp: 8,
		},
		{
			name:         "token and state without attempt stamps",
			attempt:      1,
			currentStamp: 7,
		},
		{
			name:         "state from History without StartedStamp persistence",
			attempt:      1,
			tokenStamp:   7,
			currentStamp: 7,
		},
		{
			name:         "state from History without StartedStamp persistence after options update",
			attempt:      1,
			tokenStamp:   7,
			currentStamp: 8,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			act := &Activity{
				ActivityState: &activitypb.ActivityState{
					Status:           activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
					HeartbeatTimeout: durationpb.New(0),
				},
				LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{
					Count:        tc.attempt,
					Stamp:        tc.currentStamp,
					StartedStamp: tc.startedStamp,
				}),
			}
			token := &tokenspb.Task{
				NamespaceId:          namespaceID,
				Attempt:              tc.attempt,
				ComponentRef:         componentRef,
				ActivityAttemptStamp: tc.tokenStamp,
			}
			req := &historyservice.RecordActivityTaskHeartbeatRequest{
				NamespaceId:      namespaceID,
				HeartbeatRequest: &workflowservice.RecordActivityTaskHeartbeatRequest{},
			}

			_, heartbeatErr := act.RecordHeartbeat(ctx, WithToken[*historyservice.RecordActivityTaskHeartbeatRequest]{
				Token:   token,
				Request: req,
			})
			require.NoError(t, heartbeatErr)
		})
	}
}

func newWorkerResponseTestActivity(
	t *testing.T,
	status activitypb.ActivityExecutionStatus,
) (*chasm.MockMutableContext, *Activity, *tokenspb.Task) {
	t.Helper()

	const (
		namespaceID = "test-namespace-id"
		activityID  = "test-activity-id"
		runID       = "test-run-id"
	)

	componentRef, err := (&persistencespb.ChasmComponentRef{
		NamespaceId: namespaceID,
		BusinessId:  activityID,
		RunId:       runID,
	}).Marshal()
	require.NoError(t, err)

	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleNow:            func(chasm.Component) time.Time { return defaultTime },
			HandleNamespaceEntry: testNamespaceEntry,
		},
	}
	ctx.GoCtx = context.WithValue(t.Context(), ctxKeyActivityContext, &activityContext{config: &Config{
		BreakdownMetricsByTaskQueue:               dynamicconfig.GetBoolPropertyFnFilteredByTaskQueue(true),
		MutableStateActivityFailureSizeLimitError: dynamicconfig.GetIntPropertyFnFilteredByNamespace(defaultFailureSizeLimit),
	}})

	activityState := &activitypb.ActivityState{
		ActivityType:           &commonpb.ActivityType{Name: "test-activity-type"},
		RetryPolicy:            defaultRetryPolicy,
		ScheduleToCloseTimeout: durationpb.New(defaultScheduleToCloseTimeout),
		ScheduleToStartTimeout: durationpb.New(defaultScheduleToStartTimeout),
		StartToCloseTimeout:    durationpb.New(defaultStartToCloseTimeout),
		ScheduleTime:           timestamppb.New(defaultTime.Add(-time.Minute)),
		Status:                 status,
		TaskQueue:              &taskqueuepb.TaskQueue{Name: "test-task-queue"},
	}
	if status == activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED {
		activityState.CancelState = &activitypb.ActivityCancelState{Identity: "cancelling-client"}
	}
	attempt := &activitypb.ActivityAttemptState{
		Count:        1,
		Stamp:        1,
		StartedStamp: 1,
		StartedTime:  timestamppb.New(defaultTime.Add(-time.Minute)),
	}
	activity := &Activity{
		ActivityState: activityState,
		LastAttempt:   chasm.NewDataField(ctx, attempt),
		Outcome:       chasm.NewDataField(ctx, &activitypb.ActivityOutcome{}),
	}
	return ctx, activity, &tokenspb.Task{
		NamespaceId:          namespaceID,
		Attempt:              1,
		ActivityAttemptStamp: 1,
		ComponentRef:         componentRef,
	}
}

func TestHandleFailedRetryRecordsLastWorker(t *testing.T) {
	ctx, activity, token := newWorkerResponseTestActivity(t, activitypb.ACTIVITY_EXECUTION_STATUS_STARTED)
	principal := &commonpb.Principal{Type: "jwt", Name: "worker-1"}
	ctx.GoCtx = headers.SetPrincipal(ctx.GoCtx, principal)
	_, err := activity.HandleFailed(ctx, RespondFailedEvent{
		Token: token,
		Request: &historyservice.RespondActivityTaskFailedRequest{
			NamespaceId: token.GetNamespaceId(),
			FailedRequest: &workflowservice.RespondActivityTaskFailedRequest{
				Identity: "retry-worker-identity",
				Failure: &failurepb.Failure{
					FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
						ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retryable"},
					},
				},
			},
		},
	})
	require.NoError(t, err)
	require.Equal(t, "retry-worker-identity", activity.LastAttempt.Get(ctx).GetLastWorkerIdentity())
	protorequire.ProtoEqual(t, principal, activity.LastAttempt.Get(ctx).GetLastWorkerPrincipal())
}

func TestWorkerResponsesRecordLastWorker(t *testing.T) {
	t.Run("completed without principal clears previous principal", func(t *testing.T) {
		ctx, activity, token := newWorkerResponseTestActivity(t, activitypb.ACTIVITY_EXECUTION_STATUS_STARTED)
		activity.LastAttempt.Get(ctx).LastWorkerPrincipal = &commonpb.Principal{Type: "jwt", Name: "previous-worker"}
		_, err := activity.HandleCompleted(ctx, RespondCompletedEvent{
			Token: token,
			Request: &historyservice.RespondActivityTaskCompletedRequest{
				NamespaceId:     token.GetNamespaceId(),
				CompleteRequest: &workflowservice.RespondActivityTaskCompletedRequest{Identity: "completion-worker-identity"},
			},
		})
		require.NoError(t, err)
		require.Equal(t, "completion-worker-identity", activity.LastAttempt.Get(ctx).GetLastWorkerIdentity())
		require.Nil(t, activity.LastAttempt.Get(ctx).GetLastWorkerPrincipal())
	})

	t.Run("completed", func(t *testing.T) {
		ctx, activity, token := newWorkerResponseTestActivity(t, activitypb.ACTIVITY_EXECUTION_STATUS_STARTED)
		principal := &commonpb.Principal{Type: "jwt", Name: "completion-worker"}
		ctx.GoCtx = headers.SetPrincipal(ctx.GoCtx, principal)
		_, err := activity.HandleCompleted(ctx, RespondCompletedEvent{
			Token: token,
			Request: &historyservice.RespondActivityTaskCompletedRequest{
				NamespaceId:     token.GetNamespaceId(),
				CompleteRequest: &workflowservice.RespondActivityTaskCompletedRequest{Identity: "completion-worker-identity"},
			},
		})
		require.NoError(t, err)
		require.Equal(t, "completion-worker-identity", activity.LastAttempt.Get(ctx).GetLastWorkerIdentity())
		protorequire.ProtoEqual(t, principal, activity.LastAttempt.Get(ctx).GetLastWorkerPrincipal())
	})

	t.Run("terminal failure", func(t *testing.T) {
		ctx, activity, token := newWorkerResponseTestActivity(t, activitypb.ACTIVITY_EXECUTION_STATUS_STARTED)
		principal := &commonpb.Principal{Type: "jwt", Name: "failure-worker"}
		ctx.GoCtx = headers.SetPrincipal(ctx.GoCtx, principal)
		_, err := activity.HandleFailed(ctx, RespondFailedEvent{
			Token: token,
			Request: &historyservice.RespondActivityTaskFailedRequest{
				NamespaceId: token.GetNamespaceId(),
				FailedRequest: &workflowservice.RespondActivityTaskFailedRequest{
					Identity: "failure-worker-identity",
					Failure: &failurepb.Failure{
						FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
							ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{NonRetryable: true},
						},
					},
				},
			},
		})
		require.NoError(t, err)
		require.Equal(t, "failure-worker-identity", activity.LastAttempt.Get(ctx).GetLastWorkerIdentity())
		protorequire.ProtoEqual(t, principal, activity.LastAttempt.Get(ctx).GetLastWorkerPrincipal())
	})

	t.Run("canceled", func(t *testing.T) {
		ctx, activity, token := newWorkerResponseTestActivity(t, activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED)
		principal := &commonpb.Principal{Type: "jwt", Name: "cancel-worker"}
		ctx.GoCtx = headers.SetPrincipal(ctx.GoCtx, principal)
		_, err := activity.HandleCanceled(ctx, RespondCancelledEvent{
			Token: token,
			Request: &historyservice.RespondActivityTaskCanceledRequest{
				NamespaceId:   token.GetNamespaceId(),
				CancelRequest: &workflowservice.RespondActivityTaskCanceledRequest{Identity: "cancel-worker-identity"},
			},
		})
		require.NoError(t, err)
		require.Equal(t, "cancel-worker-identity", activity.LastAttempt.Get(ctx).GetLastWorkerIdentity())
		protorequire.ProtoEqual(t, principal, activity.LastAttempt.Get(ctx).GetLastWorkerPrincipal())
	})
}

func TestContextMetadata(t *testing.T) {
	t.Run("returns activity type and task queue", func(t *testing.T) {
		ctx := &chasm.MockMutableContext{}
		activity := &Activity{
			ActivityState: &activitypb.ActivityState{
				ActivityType: &commonpb.ActivityType{Name: "my-activity"},
				TaskQueue:    &taskqueuepb.TaskQueue{Name: "my-task-queue"},
			},
		}

		md := activity.ContextMetadata(ctx)
		require.Equal(t, map[string]string{
			"standalone-activity-type":       "my-activity",
			"standalone-activity-task-queue": "my-task-queue",
		}, md)
	})

	t.Run("returns only activity type when task queue is empty", func(t *testing.T) {
		ctx := &chasm.MockMutableContext{}
		activity := &Activity{
			ActivityState: &activitypb.ActivityState{
				ActivityType: &commonpb.ActivityType{Name: "my-activity"},
			},
		}

		md := activity.ContextMetadata(ctx)
		require.Equal(t, map[string]string{
			"standalone-activity-type": "my-activity",
		}, md)
	})

	t.Run("returns only task queue when activity type is empty", func(t *testing.T) {
		ctx := &chasm.MockMutableContext{}
		activity := &Activity{
			ActivityState: &activitypb.ActivityState{
				TaskQueue: &taskqueuepb.TaskQueue{Name: "my-task-queue"},
			},
		}

		md := activity.ContextMetadata(ctx)
		require.Equal(t, map[string]string{
			"standalone-activity-task-queue": "my-task-queue",
		}, md)
	})

	t.Run("returns nil when both are empty", func(t *testing.T) {
		ctx := &chasm.MockMutableContext{}
		activity := &Activity{
			ActivityState: &activitypb.ActivityState{},
		}

		md := activity.ContextMetadata(ctx)
		require.Nil(t, md)
	})
}

// TestNewStandaloneActivity_UserMetadataDualWrite verifies that user metadata
// supplied on a StartActivityExecution request is persisted to BOTH the
// framework-level ChasmComponentAttributes (the authoritative new location)
// and the legacy ActivityRequestData.user_metadata field. The dual-write is
// load-bearing for rollback safety: a binary rolled back to pre-migration code
// only knows how to read the legacy field, so dropping it would silently empty
// the user metadata on Describe for any activity created during the new-deploy
// window.
func TestNewStandaloneActivity_UserMetadataDualWrite(t *testing.T) {
	md := &sdkpb.UserMetadata{
		Summary: &commonpb.Payload{Data: []byte("summary-blob")},
		Details: &commonpb.Payload{Data: []byte("details-blob")},
	}

	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleNow: func(chasm.Component) time.Time { return time.Unix(0, 0) },
			HandleExecutionKey: func() chasm.ExecutionKey {
				return chasm.ExecutionKey{NamespaceID: "ns", BusinessID: "act", RunID: "run"}
			},
		},
	}

	activity, err := NewStandaloneActivity(ctx, &workflowservice.StartActivityExecutionRequest{
		Namespace:    "ns",
		ActivityId:   "act",
		ActivityType: &commonpb.ActivityType{Name: "T"},
		TaskQueue:    &taskqueuepb.TaskQueue{Name: "Q"},
		RequestId:    "req-id",
		UserMetadata: md,
	})
	require.NoError(t, err)

	// New location: SetUserMetadata recorded against the activity.
	require.Contains(t, ctx.UserMetadataByComponent, chasm.Component(activity))
	require.Same(t, md, ctx.UserMetadataByComponent[activity])

	// Legacy location: ActivityRequestData also carries it so rolled-back code
	// can still surface user metadata via the old field.
	require.Same(t, md, activity.RequestData.Get(ctx).GetUserMetadata()) //nolint:staticcheck // exercising legacy field
}

func TestNewStandaloneActivity_OriginalOptionsUnaffectedBySubfieldUpdate(t *testing.T) {
	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleNow: func(chasm.Component) time.Time { return time.Unix(0, 0) },
		},
	}

	activity, err := NewStandaloneActivity(ctx, &workflowservice.StartActivityExecutionRequest{
		Namespace:              "ns",
		ActivityId:             "act",
		ActivityType:           &commonpb.ActivityType{Name: "T"},
		TaskQueue:              &taskqueuepb.TaskQueue{Name: "original-task-queue"},
		ScheduleToCloseTimeout: durationpb.New(30 * time.Second),
		ScheduleToStartTimeout: durationpb.New(20 * time.Second),
		StartToCloseTimeout:    durationpb.New(10 * time.Second),
		HandoffOptions: &apiactivitypb.HandoffOptions{
			StartToHandoffTimeout: durationpb.New(10 * time.Second),
			HandoffToCloseTimeout: durationpb.New(8 * time.Second),
			RetryPolicy:           common.CloneProto(defaultRetryPolicy),
		},
		RetryPolicy: &commonpb.RetryPolicy{
			InitialInterval:    durationpb.New(10 * time.Second),
			BackoffCoefficient: 2,
			MaximumInterval:    durationpb.New(100 * time.Second),
			MaximumAttempts:    5,
		},
		Priority: &commonpb.Priority{
			FairnessKey: "original-fairness-key",
		},
	})
	require.NoError(t, err)

	original := common.CloneProto(activity.GetOriginalOptions())
	// Mutate a nested field to verify current options don't share memory with the original snapshot.
	activity.HandoffOptions.StartToHandoffTimeout.Seconds++

	beforeUpdate := common.CloneProto(activity.ActivityState)
	options, err := activity.mergeActivityOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
		ActivityId: "act",
		ActivityOptions: &apiactivitypb.ActivityOptions{
			StartToCloseTimeout: durationpb.New(5 * time.Second),
			TaskQueue:           &taskqueuepb.TaskQueue{Name: "updated-task-queue"},
			RetryPolicy: &commonpb.RetryPolicy{
				InitialInterval: durationpb.New(time.Second),
			},
			Priority: &commonpb.Priority{
				FairnessKey: "updated-fairness-key",
			},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{
			"task_queue.name",
			"start_to_close_timeout",
			"retry_policy.initial_interval",
			"priority.fairness_key",
		}},
	})
	require.NoError(t, err)
	protorequire.ProtoEqual(t, beforeUpdate, activity.ActivityState)
	activity.applyActivityOptions(options)

	originalOptions := activity.GetOriginalOptions()
	protorequire.ProtoEqual(t, original, originalOptions)
	require.Equal(t, 5*time.Second, activity.GetHandoffOptions().GetStartToHandoffTimeout().AsDuration())
	require.Equal(t, "original-task-queue", originalOptions.GetTaskQueue().GetName())
	require.Equal(t, 10*time.Second, originalOptions.GetRetryPolicy().GetInitialInterval().AsDuration())
	require.Equal(t, "original-fairness-key", originalOptions.GetPriority().GetFairnessKey())
}

// TestEffectiveUserMetadata_PrefersFrameworkLocation ensures the helper used by
// readers (Describe, etc.) returns the framework-level user metadata when both
// the new and legacy locations are populated.
func TestEffectiveUserMetadata_PrefersFrameworkLocation(t *testing.T) {
	frameworkMD := &sdkpb.UserMetadata{Summary: &commonpb.Payload{Data: []byte("new")}}
	legacyMD := &sdkpb.UserMetadata{Summary: &commonpb.Payload{Data: []byte("legacy")}}

	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleUserMetadata: func(chasm.Component) *sdkpb.UserMetadata {
				return frameworkMD
			},
		},
	}
	activity := &Activity{
		ActivityState: &activitypb.ActivityState{},
		RequestData: chasm.NewDataField(ctx, &activitypb.ActivityRequestData{
			UserMetadata: legacyMD, //nolint:staticcheck // exercising legacy field
		}),
	}

	got := activity.effectiveUserMetadata(ctx)
	require.Same(t, frameworkMD, got)
}

// TestAttachLinks_SameRequestIDIsNoOp verifies that calling attachLinks with a
// requestID that already has links recorded is a no-op — the request is
// treated as an idempotent retry regardless of payload.
func TestAttachLinks_SameRequestIDIsNoOp(t *testing.T) {
	linkA := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "a", RunId: "run"},
	}}
	linkB := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "b", RunId: "run"},
	}}

	stored := map[string][]*commonpb.Link{}
	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleLinks: func(chasm.Component) []*commonpb.Link {
				var all []*commonpb.Link
				for _, ls := range stored {
					all = append(all, ls...)
				}
				return all
			},
			HandleRequestLinks: func(_ chasm.Component, reqID string) ([]*commonpb.Link, error) {
				return stored[reqID], nil
			},
		},
	}
	validator := test.NewLinksValidator(t, test.NewLinksValidatorConfig())
	activity := &Activity{
		ActivityState: &activitypb.ActivityState{Status: activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED},
	}

	// First call records the request's links verbatim (no intra-batch dedup, matching
	// the workflow start path).
	require.NoError(t, activity.attachLinks(ctx, []*commonpb.Link{linkA, linkA}, "req-1", validator, "ns"))
	stored["req-1"] = ctx.LinksByRequest[activity]["req-1"]
	require.Equal(t, []*commonpb.Link{linkA, linkA}, stored["req-1"])

	// Retry with the same requestID (even with different links) is a no-op.
	require.NoError(t, activity.attachLinks(ctx, []*commonpb.Link{linkB}, "req-1", validator, "ns"))
	require.Equal(t, []*commonpb.Link{linkA, linkA}, ctx.LinksByRequest[activity]["req-1"])
}

// TestAttachLinks_RejectsClosedActivity verifies that attachLinks returns a
// FailedPrecondition error when the activity is already in a terminal state and
// the requestID has not been seen before.
func TestAttachLinks_RejectsClosedActivity(t *testing.T) {
	link := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "a", RunId: "run"},
	}}

	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleRequestLinks: func(chasm.Component, string) ([]*commonpb.Link, error) {
				return nil, nil
			},
		},
	}
	validator := test.NewLinksValidator(t, test.NewLinksValidatorConfig())
	activity := &Activity{
		ActivityState: &activitypb.ActivityState{Status: activitypb.ACTIVITY_EXECUTION_STATUS_COMPLETED},
	}

	err := activity.attachLinks(ctx, []*commonpb.Link{link}, "req-new", validator, "ns")
	require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
}

// TestAttachLinks_IdempotentAfterClose verifies that a retry with a previously
// seen requestID is a no-op even after the activity has closed — protecting
// against the case where the original attach succeeded but the response was
// lost before the client could observe it.
func TestAttachLinks_IdempotentAfterClose(t *testing.T) {
	link := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "a", RunId: "run"},
	}}

	stored := map[string][]*commonpb.Link{"req-1": {link}}
	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleRequestLinks: func(_ chasm.Component, reqID string) ([]*commonpb.Link, error) {
				return stored[reqID], nil
			},
		},
	}
	validator := test.NewLinksValidator(t, test.NewLinksValidatorConfig())
	activity := &Activity{
		ActivityState: &activitypb.ActivityState{Status: activitypb.ACTIVITY_EXECUTION_STATUS_COMPLETED},
	}

	require.NoError(t, activity.attachLinks(ctx, []*commonpb.Link{link}, "req-1", validator, "ns"))
}

// TestAttachLinks_RejectsWhenComponentCapExceeded verifies that an attach
// against a still-running activity is rejected with FailedPrecondition when the
// combined existing + incoming link count would exceed the per-component cap.
func TestAttachLinks_RejectsWhenComponentCapExceeded(t *testing.T) {
	existingLink := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "existing", RunId: "run"},
	}}
	newLink := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "new", RunId: "run"},
	}}

	stored := map[string][]*commonpb.Link{"req-existing": {existingLink}}
	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleLinks: func(chasm.Component) []*commonpb.Link {
				var all []*commonpb.Link
				for _, ls := range stored {
					all = append(all, ls...)
				}
				return all
			},
			HandleRequestLinks: func(_ chasm.Component, reqID string) ([]*commonpb.Link, error) {
				return stored[reqID], nil
			},
		},
	}
	// per-component cap = 1; activity already has 1 link, so any additional must fail.
	cfg := test.NewLinksValidatorConfig()
	cfg.MaxLinksPerExecution = func(string) int { return 1 }
	validator := test.NewLinksValidator(t, cfg)
	activity := &Activity{
		ActivityState: &activitypb.ActivityState{Status: activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED},
	}

	err := activity.attachLinks(ctx, []*commonpb.Link{newLink}, "req-new", validator, "ns")
	require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
}

// TestAttachLinks_TotalSizeCap verifies that attachLinks enforces the per-execution cap on the total
// size of caller-attached links, both when an activity is created and when links are attached to an
// existing one (e.g. via on_conflict_options.attach_links).
func TestAttachLinks_TotalSizeCap(t *testing.T) {
	newLink := func(workflowID string) *commonpb.Link {
		return &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
			WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: workflowID, RunId: "run"},
		}}
	}
	newContext := func(stored map[string][]*commonpb.Link) *chasm.MockMutableContext {
		return &chasm.MockMutableContext{
			MockContext: chasm.MockContext{
				HandleLinks: func(chasm.Component) []*commonpb.Link {
					var all []*commonpb.Link
					for _, ls := range stored {
						all = append(all, ls...)
					}
					return all
				},
				HandleRequestLinks: func(_ chasm.Component, reqID string) ([]*commonpb.Link, error) {
					return stored[reqID], nil
				},
			},
		}
	}
	newValidator := func(t *testing.T, totalMaxSize int) commonlinks.Validator {
		t.Helper()
		cfg := test.NewLinksValidatorConfig()
		cfg.TotalLinksMaxSize = func(string) int { return totalMaxSize }
		return test.NewLinksValidator(t, cfg)
	}
	newActivity := func() *Activity {
		return &Activity{
			ActivityState: &activitypb.ActivityState{Status: activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED},
		}
	}

	t.Run("RejectsOnCreate", func(t *testing.T) {
		// Each link fits on its own; together they are one byte over the cap.
		linkA, linkB := newLink("a"), newLink("b")
		ctx := newContext(map[string][]*commonpb.Link{})
		activity := newActivity()

		err := activity.attachLinks(ctx, []*commonpb.Link{linkA, linkB}, "req-1", newValidator(t, linkA.Size()+linkB.Size()-1), "ns")
		require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
		require.ErrorContains(t, err, "bytes of links to an execution")
		require.Empty(t, ctx.LinksByRequest[activity])
	})

	t.Run("AcceptsAttachWithinCap", func(t *testing.T) {
		existing, added := newLink("existing"), newLink("added")
		ctx := newContext(map[string][]*commonpb.Link{"req-existing": {existing}})
		activity := newActivity()

		// The cap leaves exactly enough room for the added link.
		err := activity.attachLinks(ctx, []*commonpb.Link{added}, "req-new", newValidator(t, existing.Size()+added.Size()), "ns")
		require.NoError(t, err)
		require.Equal(t, []*commonpb.Link{added}, ctx.LinksByRequest[activity]["req-new"])
	})

	t.Run("RejectsAttachExceedingCap", func(t *testing.T) {
		existing, added := newLink("existing"), newLink("added")
		ctx := newContext(map[string][]*commonpb.Link{"req-existing": {existing}})
		activity := newActivity()

		err := activity.attachLinks(ctx, []*commonpb.Link{added}, "req-new", newValidator(t, existing.Size()+added.Size()-1), "ns")
		require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
		require.ErrorContains(t, err, "bytes of links to an execution")
		require.Empty(t, ctx.LinksByRequest[activity])
	})
}

// TestAttachLinks_OnlyEnforcesAggregateLimits verifies that attachLinks skips the
// per-request count and size checks. The frontend runs those checks, and
// attachLinks only enforces the per-execution limit.
func TestAttachLinks_OnlyEnforcesAggregateLimits(t *testing.T) {
	linkA := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "a", RunId: "run"},
	}}
	linkB := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "b", RunId: "run"},
	}}

	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleRequestLinks: func(chasm.Component, string) ([]*commonpb.Link, error) {
				return nil, nil
			},
		},
	}
	// Both links would fail the per-request count and size limits.
	cfg := test.NewLinksValidatorConfig()
	cfg.MaxLinksPerRequest = func(string) int { return 1 }
	cfg.LinkMaxSize = func(string) int { return 1 }
	validator := test.NewLinksValidator(t, cfg)
	activity := &Activity{
		ActivityState: &activitypb.ActivityState{Status: activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED},
	}

	require.NoError(t, activity.attachLinks(ctx, []*commonpb.Link{linkA, linkB}, "req-1", validator, "ns"))
	require.Equal(t, []*commonpb.Link{linkA, linkB}, ctx.LinksByRequest[activity]["req-1"])
}

// TestEffectiveUserMetadata_FallsBackToLegacy ensures that activities persisted
// before the migration (no ChasmComponentAttributes.user_metadata; only the
// legacy ActivityRequestData.user_metadata is populated) still surface their
// user metadata to readers.
func TestEffectiveUserMetadata_FallsBackToLegacy(t *testing.T) {
	legacyMD := &sdkpb.UserMetadata{Summary: &commonpb.Payload{Data: []byte("legacy")}}

	ctx := &chasm.MockMutableContext{} // HandleUserMetadata nil → returns nil, mimicking absent new field.
	activity := &Activity{
		ActivityState: &activitypb.ActivityState{},
		RequestData: chasm.NewDataField(ctx, &activitypb.ActivityRequestData{
			UserMetadata: legacyMD, //nolint:staticcheck // exercising legacy field
		}),
	}

	got := activity.effectiveUserMetadata(ctx)
	require.Same(t, legacyMD, got)
}

func TestHandleHandoff(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name     string
		status   activitypb.ActivityExecutionStatus
		disabled bool
	}{
		{name: "without handoff options", status: activitypb.ACTIVITY_EXECUTION_STATUS_STARTED},
		{name: "disabled without handoff options", status: activitypb.ACTIVITY_EXECUTION_STATUS_STARTED, disabled: true},
		{name: "pending pause", status: activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED},
		{name: "pending cancellation", status: activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED},
		{name: "pending reset", status: activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			now := defaultTime
			ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{
				HandleNow:            func(chasm.Component) time.Time { return now },
				HandleMetricsHandler: func() metrics.Handler { return metrics.NoopMetricsHandler },
				HandleNamespaceEntry: testNamespaceEntry,
				GoCtx: context.WithValue(t.Context(), ctxKeyActivityContext, &activityContext{
					config: &Config{
						BreakdownMetricsByTaskQueue: dynamicconfig.GetBoolPropertyFnFilteredByTaskQueue(false),
						StandaloneHandoffEnabled:    dynamicconfig.GetBoolPropertyFnFilteredByNamespace(!testCase.disabled),
					},
				}),
			}}
			ref, err := (&persistencespb.ChasmComponentRef{NamespaceId: "namespace-id", BusinessId: "activity-id", ArchetypeId: ArchetypeID}).Marshal()
			require.NoError(t, err)
			act := &Activity{
				ActivityState: &activitypb.ActivityState{Status: testCase.status},
				LastAttempt:   chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{Count: 2, Stamp: 7, StartedStamp: 6}),
			}
			input := WithToken[*activitypb.RespondActivityTaskHandoffRequest]{
				Token:   &tokenspb.Task{NamespaceId: "namespace-id", Attempt: 2, ActivityAttemptStamp: 6, ComponentRef: ref},
				Request: &activitypb.RespondActivityTaskHandoffRequest{NamespaceId: "namespace-id"},
			}

			// A namespace mismatch is rejected without recording handoff.
			input.Request.NamespaceId = "other-namespace-id"
			_, err = act.HandleHandoff(ctx, input)
			require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
			require.False(t, act.GetHandedOff())
			require.Nil(t, act.GetHandoffTime())

			// A valid task token records handoff without changing the status or activity attempt.
			input.Request.NamespaceId = "namespace-id"
			result, err := act.HandleHandoff(ctx, input)
			if testCase.disabled {
				require.ErrorAs(t, err, new(*serviceerror.Unimplemented))
				require.Nil(t, result)
				require.False(t, act.GetHandedOff())
				return
			}
			require.NoError(t, err)
			require.True(t, result.NewlyRecorded)
			require.True(t, act.GetHandedOff())
			require.Equal(t, defaultTime, act.GetHandoffTime().AsTime())
			require.Equal(t, testCase.status, act.GetStatus())
			require.Empty(t, ctx.Tasks, "reporting alone must not restart legacy timers")
			require.EqualValues(t, 2, act.LastAttempt.Get(ctx).GetCount())

			// Repeating handoff preserves the original timestamp and does not count another handoff.
			now = now.Add(time.Minute)
			result, err = act.HandleHandoff(ctx, input)
			require.NoError(t, err)
			require.False(t, result.NewlyRecorded)
			require.Equal(t, defaultTime, act.GetHandoffTime().AsTime())

			// A stale task token is rejected even when handoff is already recorded.
			input.Token.ActivityAttemptStamp--
			_, err = act.HandleHandoff(ctx, input)
			require.ErrorAs(t, err, new(*serviceerror.NotFound))

			// Handoff requires a worker task token; by-ID tokens are rejected.
			input.Token.Attempt = ByIDTokenAttempt
			_, err = act.HandleHandoff(ctx, input)
			require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
		})
	}
}

func TestHandleHandoffRejectsInvalidTask(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name    string
		status  activitypb.ActivityExecutionStatus
		attempt int32
	}{
		{name: "scheduled", status: activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED, attempt: 2},
		{name: "fully paused", status: activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED, attempt: 2},
		{name: "completed", status: activitypb.ACTIVITY_EXECUTION_STATUS_COMPLETED, attempt: 2},
		{name: "failed", status: activitypb.ACTIVITY_EXECUTION_STATUS_FAILED, attempt: 2},
		{name: "canceled", status: activitypb.ACTIVITY_EXECUTION_STATUS_CANCELED, attempt: 2},
		{name: "terminated", status: activitypb.ACTIVITY_EXECUTION_STATUS_TERMINATED, attempt: 2},
		{name: "timed out", status: activitypb.ACTIVITY_EXECUTION_STATUS_TIMED_OUT, attempt: 2},
		{name: "wrong positive attempt", status: activitypb.ACTIVITY_EXECUTION_STATUS_STARTED, attempt: 1},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{
				HandleNow:            func(chasm.Component) time.Time { return defaultTime },
				HandleMetricsHandler: func() metrics.Handler { return metrics.NoopMetricsHandler },
			}}
			ref, err := (&persistencespb.ChasmComponentRef{
				NamespaceId: "namespace-id",
				BusinessId:  "activity-id",
				ArchetypeId: ArchetypeID,
			}).Marshal()
			require.NoError(t, err)
			act := &Activity{
				ActivityState: &activitypb.ActivityState{Status: testCase.status},
				LastAttempt:   chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{Count: 2, Stamp: 7, StartedStamp: 6}),
			}
			input := WithToken[*activitypb.RespondActivityTaskHandoffRequest]{
				Token: &tokenspb.Task{
					NamespaceId:          "namespace-id",
					Attempt:              testCase.attempt,
					ActivityAttemptStamp: 6,
					ComponentRef:         ref,
				},
				Request: &activitypb.RespondActivityTaskHandoffRequest{NamespaceId: "namespace-id"},
			}

			result, err := act.HandleHandoff(ctx, input)
			require.ErrorAs(t, err, new(*serviceerror.NotFound))
			require.Nil(t, result)
			require.False(t, act.GetHandedOff())
			require.Nil(t, act.GetHandoffTime())
		})
	}
}

// A missing stamp must not bypass task freshness checks when handoff retries reuse the attempt number.
func TestActivityTaskTokenRequiresStampWithHandoffOptions(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name                string
		missingTokenStamp   bool
		missingStartedStamp bool
	}{
		{name: "missing token stamp", missingTokenStamp: true},
		{name: "missing pickup stamp", missingStartedStamp: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			a, ctx := newHandoffRetryTestActivity(t)
			attempt := a.LastAttempt.Get(ctx)
			ref, err := (&persistencespb.ChasmComponentRef{NamespaceId: "test-namespace-id", BusinessId: "test-activity"}).Marshal()
			require.NoError(t, err)

			token := &tokenspb.Task{Attempt: attempt.GetCount(), ActivityAttemptStamp: attempt.GetStartedStamp(), ComponentRef: ref}
			if testCase.missingTokenStamp {
				token.ActivityAttemptStamp = 0
			}

			if testCase.missingStartedStamp {
				attempt.StartedStamp = 0
			}

			err = a.validateActivityTaskToken(ctx, token, "test-namespace-id", false)
			require.ErrorAs(t, err, new(*serviceerror.NotFound))
		})
	}
}

func TestReportedTimeoutDoesNotConvertToScheduleToClose(t *testing.T) {
	t.Parallel()

	for _, handedOff := range []bool{false, true} {
		t.Run(fmt.Sprintf("handedOff=%t", handedOff), func(t *testing.T) {
			t.Parallel()

			a, ctx := newHandoffRetryTestActivity(t)
			a.HandedOff = handedOff
			// Prevent another retry without firing a server timeout; the reported failure must remain unchanged.
			a.ScheduleToCloseTimeout = durationpb.New(ctx.Now(a).Sub(a.GetScheduleTime().AsTime()) + time.Second)
			timeoutType := enumspb.TIMEOUT_TYPE_START_TO_HANDOFF
			if handedOff {
				timeoutType = enumspb.TIMEOUT_TYPE_HANDOFF_TO_CLOSE
			}

			failure := createActivityTimeoutFailure(timeoutType)
			ref, err := (&persistencespb.ChasmComponentRef{NamespaceId: "test-namespace-id", BusinessId: "test-activity"}).Marshal()
			require.NoError(t, err)

			// External by-ID reporters can supply timeout failures; they are not authoritative server timers.
			_, err = a.HandleFailed(ctx, RespondFailedEvent{
				Token: &tokenspb.Task{Attempt: ByIDTokenAttempt, ComponentRef: ref},
				Request: &historyservice.RespondActivityTaskFailedRequest{
					NamespaceId:   "test-namespace-id",
					FailedRequest: &workflowservice.RespondActivityTaskFailedRequest{Failure: failure},
				},
			})
			require.NoError(t, err)
			require.Equal(t, activitypb.ACTIVITY_EXECUTION_STATUS_FAILED, a.GetStatus())
			require.Equal(t, enumspb.RETRY_STATE_TIMEOUT, a.Outcome.Get(ctx).GetRetryState())
			protorequire.ProtoEqual(t, failure, a.LastAttempt.Get(ctx).GetLastFailureDetails().GetFailure())
			require.Empty(t, ctx.Tasks)
		})
	}
}

func TestRescheduleOnWorkflowResetReissuesScheduledTasks(t *testing.T) {
	t.Parallel()
	resetTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return resetTime }}}
	attempt := &activitypb.ActivityAttemptState{Count: 1, Stamp: 7, DispatchTime: timestamppb.New(resetTime.Add(-time.Hour))}
	a := &Activity{
		ActivityState: &activitypb.ActivityState{
			Status: activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED, ScheduleTime: timestamppb.New(resetTime.Add(-time.Hour)),
			ScheduleToStartTimeout: durationpb.New(time.Minute), ScheduleToCloseTimeout: durationpb.New(10 * time.Minute),
			ScheduleToCloseStamp: 4,
		},
		LastAttempt: chasm.NewDataField(ctx, attempt),
	}

	valid, err := a.IsDispatchTaskValid(ctx, 7)
	require.NoError(t, err)
	require.True(t, valid)
	a.RescheduleOnWorkflowReset(ctx, resetTime)
	valid, err = a.IsDispatchTaskValid(ctx, 7)
	require.NoError(t, err)
	require.False(t, valid, "the pre-reset dispatch stamp must be obsolete")
	valid, err = a.IsDispatchTaskValid(ctx, 8)
	require.NoError(t, err)
	require.True(t, valid, "the reissued dispatch stamp must remain valid")
	require.Equal(t, resetTime, a.GetScheduleTime().AsTime())
	require.Equal(t, int32(8), attempt.GetStamp())
	require.Equal(t, int32(5), a.GetScheduleToCloseStamp())
	var dispatches, startTimeouts, closeTimeouts int
	for _, task := range ctx.Tasks {
		switch payload := task.Payload.(type) {
		case *activitypb.ActivityDispatchTask:
			dispatches++
			require.Equal(t, int32(8), payload.GetStamp())
			require.Equal(t, resetTime, task.Attributes.ScheduledTime)
		case *activitypb.ScheduleToStartTimeoutTask:
			startTimeouts++
			require.Equal(t, int32(8), payload.GetStamp())
			require.Equal(t, resetTime.Add(time.Minute), task.Attributes.ScheduledTime)
		case *activitypb.ScheduleToCloseTimeoutTask:
			closeTimeouts++
			require.Equal(t, int32(5), payload.GetStamp())
			require.Equal(t, resetTime.Add(10*time.Minute), task.Attributes.ScheduledTime)
		default:
			t.Fatalf("unexpected task %T", task.Payload)
		}
	}
	require.Equal(t, 1, dispatches)
	require.Equal(t, 1, startTimeouts)
	require.Equal(t, 1, closeTimeouts)
}

func TestParentPauseDispatchPreservesRetryAndActiveAttempts(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		status activitypb.ActivityExecutionStatus
	}{
		{"scheduled", activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED},
		{"paused", activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED},
		{"started", activitypb.ACTIVITY_EXECUTION_STATUS_STARTED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return now }}}
			dispatchAt := now.Add(10 * time.Minute)
			attempt := &activitypb.ActivityAttemptState{Count: 2, Stamp: 7, DispatchTime: timestamppb.New(dispatchAt)}
			a := &Activity{
				ActivityState: &activitypb.ActivityState{
					Status: tc.status, ScheduleTime: timestamppb.New(now),
					ScheduleToStartTimeout: durationpb.New(time.Minute),
				},
				LastAttempt: chasm.NewDataField(ctx, attempt),
			}
			require.NoError(t, a.OnWorkflowPaused(ctx))
			a.OnWorkflowUnpaused(ctx)
			if tc.status != activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED {
				require.Equal(t, int32(7), attempt.GetStamp())
				require.Empty(t, ctx.Tasks)
				return
			}
			require.Equal(t, int32(8), attempt.GetStamp())
			var dispatches, timeouts int
			for _, task := range ctx.Tasks {
				switch v := task.Payload.(type) {
				case *activitypb.ActivityDispatchTask:
					dispatches++
					require.Equal(t, dispatchAt, task.Attributes.ScheduledTime)
					require.Equal(t, int32(8), v.GetStamp())
				case *activitypb.ScheduleToStartTimeoutTask:
					timeouts++
					require.Equal(t, dispatchAt.Add(time.Minute), task.Attributes.ScheduledTime)
					require.Equal(t, int32(8), v.GetStamp())
				default:
					t.Fatalf("unexpected task %T", task.Payload)
				}
			}
			require.Equal(t, 1, dispatches)
			require.GreaterOrEqual(t, timeouts, 1)
		})
	}
}
