package workflow

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	workerservicepb "go.temporal.io/api/nexusservices/workerservice/v1"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/history/configs"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow/update"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestBuildWorkflowHeartbeatNotification(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	ms := historyi.NewMockMutableState(ctrl)
	key := definition.NewWorkflowKey("namespace-id", "workflow-id", "run-id")
	clock := &clockspb.VectorClock{ClusterId: 1, ShardId: 2, Clock: 3}
	startedTime := &timestamppb.Timestamp{Seconds: 100}
	ms.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
		WorkflowTaskScheduledEventId:   5,
		WorkflowTaskStartedEventId:     6,
		WorkflowTaskStartedTime:        startedTime,
		WorkflowTaskAttempt:            2,
		WorkflowTaskVersion:            9,
		WorkflowTaskStartedClock:       clock,
		WorkflowTaskWorkerControlQueue: "control-queue",
	})
	ms.EXPECT().GetWorkflowKey().Return(key)

	const namespaceName = "namespace-name"
	const triggerEventType = "WorkflowExecutionSignaled"
	handler := metricstest.NewCaptureHandler()
	capture := handler.StartCapture()
	defer handler.StopCapture(capture)
	notification, err := BuildWorkflowHeartbeatNotification(ms, namespaceName, triggerEventType, handler)
	require.NoError(t, err)
	expectedToken, err := tasktoken.NewSerializer().Serialize(&tokenspb.Task{
		NamespaceId:      key.NamespaceID,
		WorkflowId:       key.WorkflowID,
		RunId:            key.RunID,
		ScheduledEventId: 5,
		StartedEventId:   6,
		StartedTime:      startedTime,
		Attempt:          2,
		Version:          9,
		Clock:            clock,
	})
	require.NoError(t, err)
	require.Equal(t, &WorkflowHeartbeatNotification{
		workflowKey:      key,
		namespaceName:    namespaceName,
		controlQueue:     "control-queue",
		taskToken:        expectedToken,
		triggerEventType: triggerEventType,
	}, notification)
	require.Empty(t, capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationResults.Name()))
}

func TestBuildWorkflowHeartbeatNotificationWithoutControlQueue(t *testing.T) {
	t.Parallel()
	ms := historyi.NewMockMutableState(gomock.NewController(t))
	ms.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{WorkflowTaskStartedEventId: 6})

	notification, err := BuildWorkflowHeartbeatNotification(ms, "namespace-name", "WorkflowExecutionSignaled", nil)

	require.NoError(t, err)
	require.Nil(t, notification)
}

func TestBuildWorkflowHeartbeatNotificationRecordsResult(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		info       *persistencespb.WorkflowExecutionInfo
		wantErr    string
		wantResult string
	}{
		{
			name:       "worker without a control queue",
			info:       &persistencespb.WorkflowExecutionInfo{WorkflowTaskStartedEventId: 6},
			wantResult: "whn_not_supported",
		},
		{
			name:       "missing execution info",
			wantErr:    "workflow execution info is missing",
			wantResult: "whn_build_error",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ms := historyi.NewMockMutableState(gomock.NewController(t))
			ms.EXPECT().GetExecutionInfo().Return(tc.info)
			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			defer handler.StopCapture(capture)

			const namespaceName = "namespace-name"
			const triggerEventType = "WorkflowExecutionSignaled"
			notification, err := BuildWorkflowHeartbeatNotification(ms, namespaceName, triggerEventType, handler)

			require.Nil(t, notification)
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
			results := capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationResults.Name())
			require.Len(t, results, 1)
			require.Equal(t, int64(1), results[0].Value)
			require.Equal(t, map[string]string{
				"namespace":  namespaceName,
				"event_type": triggerEventType,
				"result":     tc.wantResult,
			}, results[0].Tags)
		})
	}
}

func TestBuildWorkflowHeartbeatNotificationMissingPrerequisites(t *testing.T) {
	t.Parallel()
	type fields struct {
		info          *persistencespb.WorkflowExecutionInfo
		key           definition.WorkflowKey
		namespaceName string
		trigger       string
	}
	for _, tc := range []struct {
		name    string
		clear   func(*fields)
		wantErr string
	}{
		{"execution info", func(f *fields) { f.info = nil }, "workflow execution info is missing"},
		{"started event ID", func(f *fields) { f.info.WorkflowTaskStartedEventId = 0 }, "workflow task has not started"},
		{"started clock", func(f *fields) { f.info.WorkflowTaskStartedClock = nil }, "started clock is missing"},
		{"namespace ID", func(f *fields) { f.key.NamespaceID = "" }, "requires a namespace ID, workflow ID, and run ID"},
		{"workflow ID", func(f *fields) { f.key.WorkflowID = "" }, "requires a namespace ID, workflow ID, and run ID"},
		{"run ID", func(f *fields) { f.key.RunID = "" }, "requires a namespace ID, workflow ID, and run ID"},
		{"scheduled event ID", func(f *fields) { f.info.WorkflowTaskScheduledEventId = 0 }, "scheduled event ID is missing"},
		{"started time", func(f *fields) { f.info.WorkflowTaskStartedTime = nil }, "started time is missing"},
		{"attempt", func(f *fields) { f.info.WorkflowTaskAttempt = 0 }, "attempt is missing"},
		{"namespace name", func(f *fields) { f.namespaceName = "" }, "no namespace name"},
		{"trigger event type", func(f *fields) { f.trigger = "" }, "no trigger event type"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			prerequisites := fields{
				info: &persistencespb.WorkflowExecutionInfo{
					WorkflowTaskWorkerControlQueue: "control-queue",
					WorkflowTaskScheduledEventId:   5,
					WorkflowTaskStartedEventId:     6,
					WorkflowTaskStartedClock:       &clockspb.VectorClock{Clock: 1},
					WorkflowTaskStartedTime:        &timestamppb.Timestamp{Seconds: 100},
					WorkflowTaskAttempt:            1,
				},
				key:           definition.NewWorkflowKey("namespace-id", "workflow-id", "run-id"),
				namespaceName: "namespace-name",
				trigger:       "WorkflowExecutionSignaled",
			}
			tc.clear(&prerequisites)
			ms := historyi.NewMockMutableState(gomock.NewController(t))
			ms.EXPECT().GetExecutionInfo().Return(prerequisites.info).AnyTimes()
			ms.EXPECT().GetWorkflowKey().Return(prerequisites.key).AnyTimes()

			notification, err := BuildWorkflowHeartbeatNotification(ms, prerequisites.namespaceName, prerequisites.trigger, nil)
			require.ErrorContains(t, err, tc.wantErr)
			require.Nil(t, notification)
		})
	}
}

func TestSendWorkflowHeartbeatNotification(t *testing.T) {
	type logEntry struct {
		message string
		level   string
	}
	for _, tc := range []struct {
		name           string
		resp           *matchingservice.DispatchNexusTaskResponse
		err            error
		dropped        bool
		expectedResult string
		expectedLog    string
		expectedLevel  string
	}{
		{
			name:           "worker accepted",
			resp:           whnWorkerResponse(t, workerpb.WorkflowHeartbeatNotificationResult_OUTCOME_ACCEPTED, nil),
			expectedResult: "OUTCOME_ACCEPTED",
		},
		{
			name:           "task token mismatch",
			resp:           whnWorkerResponse(t, workerpb.WorkflowHeartbeatNotificationResult_OUTCOME_TASK_TOKEN_MISMATCH, []byte("current-token")),
			expectedResult: "OUTCOME_TASK_TOKEN_MISMATCH",
			expectedLog:    "WHN: Workflow heartbeat notification task token mismatch",
			expectedLevel:  "info",
		},
		{
			name:           "no current task",
			resp:           whnWorkerResponse(t, workerpb.WorkflowHeartbeatNotificationResult_OUTCOME_TASK_TOKEN_MISMATCH, nil),
			expectedResult: "OUTCOME_TASK_TOKEN_MISMATCH",
			expectedLog:    "WHN: Workflow heartbeat notification task token mismatch",
			expectedLevel:  "info",
		},
		{
			name: "empty synchronous response",
			resp: &matchingservice.DispatchNexusTaskResponse{Outcome: &matchingservice.DispatchNexusTaskResponse_Response{
				Response: &nexuspb.Response{Variant: &nexuspb.Response_StartOperation{StartOperation: &nexuspb.StartOperationResponse{
					Variant: &nexuspb.StartOperationResponse_SyncSuccess{SyncSuccess: &nexuspb.StartOperationResponse_Sync{}},
				}}},
			}},
			expectedResult: "invalid_response",
			expectedLog:    "WHN: Nexus response did not include a workflow heartbeat notification result",
			expectedLevel:  "warn",
		},
		{
			name: "malformed WHN payload",
			resp: &matchingservice.DispatchNexusTaskResponse{Outcome: &matchingservice.DispatchNexusTaskResponse_Response{
				Response: &nexuspb.Response{Variant: &nexuspb.Response_StartOperation{StartOperation: &nexuspb.StartOperationResponse{
					Variant: &nexuspb.StartOperationResponse_SyncSuccess{SyncSuccess: &nexuspb.StartOperationResponse_Sync{
						Payload: &commonpb.Payload{Data: []byte{0xff}},
					}},
				}}},
			}},
			expectedResult: "invalid_response",
			expectedLog:    "WHN: Unable to decode workflow heartbeat notification result",
			expectedLevel:  "warn",
		},
		{
			name: "matching request timeout",
			resp: &matchingservice.DispatchNexusTaskResponse{Outcome: &matchingservice.DispatchNexusTaskResponse_RequestTimeout{
				RequestTimeout: &matchingservice.DispatchNexusTaskResponse_Timeout{},
			}},
			expectedResult: "dispatch_timeout",
			expectedLog:    "WHN: Timed out waiting for a worker to receive or respond to workflow heartbeat notification",
			expectedLevel:  "warn",
		},
		{
			name: "worker failed",
			resp: &matchingservice.DispatchNexusTaskResponse{Outcome: &matchingservice.DispatchNexusTaskResponse_Failure{
				Failure: &failurepb.Failure{
					Message: "unsupported command",
					FailureInfo: &failurepb.Failure_NexusHandlerFailureInfo{
						NexusHandlerFailureInfo: &failurepb.NexusHandlerFailureInfo{Type: "NOT_IMPLEMENTED"},
					},
				},
			}},
			expectedResult: "handler_error:NOT_IMPLEMENTED",
			expectedLog:    "WHN: Worker failed workflow heartbeat notification",
			expectedLevel:  "error",
		},
		{
			name: "worker operation failed",
			resp: &matchingservice.DispatchNexusTaskResponse{Outcome: &matchingservice.DispatchNexusTaskResponse_Response{
				Response: &nexuspb.Response{Variant: &nexuspb.Response_StartOperation{StartOperation: &nexuspb.StartOperationResponse{
					Variant: &nexuspb.StartOperationResponse_Failure{Failure: &failurepb.Failure{Message: "operation failed"}},
				}}},
			}},
			expectedResult: "failure",
			expectedLog:    "WHN: Worker failed workflow heartbeat notification",
			expectedLevel:  "error",
		},
		{
			name: "worker failure without details",
			resp: &matchingservice.DispatchNexusTaskResponse{
				Outcome: &matchingservice.DispatchNexusTaskResponse_Failure{},
			},
			expectedResult: "handler_error:UNKNOWN",
			expectedLog:    "WHN: Unexpected Nexus response for workflow heartbeat notification",
			expectedLevel:  "error",
		},
		{
			name:           "nil Matching response",
			expectedResult: "handler_error:EMPTY_OUTCOME",
			expectedLog:    "WHN: Worker failed workflow heartbeat notification",
			expectedLevel:  "error",
		},
		{
			name:           "missing Nexus outcome",
			resp:           &matchingservice.DispatchNexusTaskResponse{},
			expectedResult: "handler_error:EMPTY_OUTCOME",
			expectedLog:    "WHN: Worker failed workflow heartbeat notification",
			expectedLevel:  "error",
		},
		{
			name:           "dispatch timeout",
			err:            context.DeadlineExceeded,
			expectedResult: "dispatch_timeout",
			expectedLog:    "WHN: Unable to dispatch workflow heartbeat notification",
			expectedLevel:  "warn",
		},
		{
			name:           "dispatch error",
			err:            serviceerror.NewUnavailable("unavailable"),
			expectedResult: "dispatch_error",
			expectedLog:    "WHN: Unable to dispatch workflow heartbeat notification",
			expectedLevel:  "warn",
		},
		{
			name:           "dropped",
			dropped:        true,
			expectedResult: "dropped",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			shard := historyi.NewMockShardContext(ctrl)
			shard.EXPECT().GetConfig().Return(&configs.Config{
				WorkflowHeartbeatNotificationRolloutPercent:  func(string) int { return 100 },
				WorkflowHeartbeatNotificationDispatchTimeout: func(string) time.Duration { return 500 * time.Millisecond },
			}).AnyTimes()
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(capture)
			shard.EXPECT().GetMetricsHandler().Return(metricsHandler).AnyTimes()
			logs := make(chan logEntry, 1)
			logger := log.NewMockLogger(ctrl)
			logger.EXPECT().Error(gomock.Any(), gomock.Any()).Do(func(msg string, _ ...tag.Tag) {
				logs <- logEntry{message: msg, level: "error"}
			}).AnyTimes()
			logger.EXPECT().Warn(gomock.Any(), gomock.Any()).Do(func(msg string, _ ...tag.Tag) {
				logs <- logEntry{message: msg, level: "warn"}
			}).AnyTimes()
			logger.EXPECT().Info(gomock.Any(), gomock.Any()).Do(func(msg string, _ ...tag.Tag) {
				logs <- logEntry{message: msg, level: "info"}
			}).AnyTimes()
			shard.EXPECT().GetLogger().Return(logger).AnyTimes()
			engine := historyi.NewMockEngine(ctrl)
			shard.EXPECT().GetEngine(gomock.Any()).Return(engine, nil)
			engine.EXPECT().NotifyNewTasks(gomock.Any()).Do(func(batch map[tasks.Category][]tasks.Task) {
				for _, task := range batch[tasks.CategoryMemoryImmediate] {
					immediate, ok := task.(*tasks.MemoryImmediateTask)
					require.True(t, ok)
					require.Equal(t, 500*time.Millisecond, immediate.QueueTimeout)
					if tc.dropped {
						immediate.Abort()
					} else {
						immediate.Run(context.Background())
					}
				}
			})
			delivered := make(chan *matchingservice.DispatchNexusTaskRequest, 1)
			if !tc.dropped {
				shard.EXPECT().GetMatchingClient().Return(&whnMatchingClient{delivered: delivered, resp: tc.resp, err: tc.err}, nil)
			}
			signaled := enumspb.EventType_name[int32(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)]

			SendWorkflowHeartbeatNotification(context.Background(), shard, &WorkflowHeartbeatNotification{
				workflowKey:      definition.NewWorkflowKey("namespace-id", "workflow-id", "run-id"),
				namespaceName:    "namespace-name",
				controlQueue:     "control-queue",
				taskToken:        []byte("task-token"),
				triggerEventType: signaled,
			})

			if tc.dropped {
				results := capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationResults.Name())
				require.Len(t, results, 1)
				require.Equal(t, map[string]string{
					"namespace":  "namespace-name",
					"event_type": signaled,
					"result":     "dropped",
				}, results[0].Tags)
				require.Empty(t, capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationDispatchLatency.Name()))
				require.Empty(t, capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationDispatchInflight.Name()))
				return
			}
			select {
			case request := <-delivered:
				require.Equal(t, "namespace-id", request.GetNamespaceId())
				require.Equal(t, "control-queue", request.GetTaskQueue().GetName())
				require.Equal(t, enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS, request.GetTaskQueue().GetKind())
				start := request.GetRequest().GetStartOperation()
				require.Equal(t, "temporal.api.nexusservices.workerservice.v1.WorkerService", start.GetService())
				require.Equal(t, "ExecuteCommands", start.GetOperation())
				require.Equal(t, []byte("binary/protobuf"), start.GetPayload().GetMetadata()["encoding"])
				var commands workerservicepb.ExecuteCommandsRequest
				require.NoError(t, proto.Unmarshal(start.GetPayload().GetData(), &commands))
				require.Equal(t, &workerpb.WorkflowHeartbeatNotificationCommand{
					TaskToken: []byte("task-token"),
					Execution: &commonpb.WorkflowExecution{WorkflowId: "workflow-id", RunId: "run-id"},
				}, commands.GetCommands()[0].GetWorkflowHeartbeatNotification())
			case <-time.After(time.Second):
				t.Fatal("workflow heartbeat notification was not dispatched")
			}
			requireWHNDispatchLifecycle(t, capture)
			results := capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationResults.Name())
			require.Len(t, results, 1)
			require.Equal(t, map[string]string{
				"namespace":  "namespace-name",
				"event_type": signaled,
				"result":     tc.expectedResult,
			}, results[0].Tags)
			latencies := capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationDispatchLatency.Name())
			require.Len(t, latencies, 1)
			require.Equal(t, map[string]string{"namespace": "namespace-name", "event_type": signaled}, latencies[0].Tags)
			if tc.expectedLog != "" {
				require.Equal(t, logEntry{message: tc.expectedLog, level: tc.expectedLevel}, await.Rcv(t, logs))
			}
		})
	}
}

func requireWHNDispatchLifecycle(t *testing.T, capture *metricstest.Capture) {
	t.Helper()
	await.RequireTrue(t, func() bool {
		return len(capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationDispatchInflight.Name())) == 2
	}, await.Timeout(time.Second))
	recordings := capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationDispatchInflight.Name())
	require.Len(t, recordings, 2)
	require.Equal(t, int64(1), recordings[0].Value)
	require.Equal(t, map[string]string{"stage": "start"}, recordings[0].Tags)
	require.Equal(t, int64(1), recordings[1].Value)
	require.Equal(t, map[string]string{"stage": "complete"}, recordings[1].Tags)
}

func TestRecordWorkflowHeartbeatNotificationAsyncSuccess(t *testing.T) {
	t.Parallel()
	handler := metricstest.NewCaptureHandler()
	capture := handler.StartCapture()
	defer handler.StopCapture(capture)
	logger := log.NewMockLogger(gomock.NewController(t))
	logger.EXPECT().Warn("WHN: Nexus response did not include a workflow heartbeat notification result",
		tag.NewStringTag("outcome", "async-success"),
	)
	resp := &matchingservice.DispatchNexusTaskResponse{Outcome: &matchingservice.DispatchNexusTaskResponse_Response{
		Response: &nexuspb.Response{Variant: &nexuspb.Response_StartOperation{StartOperation: &nexuspb.StartOperationResponse{
			Variant: &nexuspb.StartOperationResponse_AsyncSuccess{AsyncSuccess: &nexuspb.StartOperationResponse_Async{
				OperationToken: "operation-token",
			}},
		}}},
	}}

	recordWorkflowHeartbeatNotificationResult(handler, logger, &WorkflowHeartbeatNotification{}, commonnexus.ClassifyStartOperationDispatch(resp), nil, time.Millisecond)

	recordings := capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationResults.Name())
	require.Len(t, recordings, 1)
	require.Equal(t, map[string]string{"result": "async_success"}, recordings[0].Tags)
}

func TestSendWorkflowHeartbeatNotificationFailsBeforeDispatch(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		workflowID  string
		clientErr   error
		expectedLog string
	}{
		{
			name:        "matching client unavailable",
			workflowID:  "workflow-id",
			clientErr:   serviceerror.NewUnavailable("matching client unavailable"),
			expectedLog: "WHN: Unable to get Matching client for workflow heartbeat notification",
		},
		{
			name:        "request encoding fails",
			workflowID:  "\xff", // Protobuf rejects invalid UTF-8 in string fields.
			expectedLog: "WHN: Unable to encode workflow heartbeat notification",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			shard := historyi.NewMockShardContext(ctrl)
			shard.EXPECT().GetConfig().Return(&configs.Config{
				WorkflowHeartbeatNotificationRolloutPercent:  func(string) int { return 100 },
				WorkflowHeartbeatNotificationDispatchTimeout: func(string) time.Duration { return time.Second },
			}).AnyTimes()
			expectImmediateWHNDispatch(ctrl, shard)
			shard.EXPECT().GetMatchingClient().Return(matchingservicemock.NewMockMatchingServiceClient(ctrl), tc.clientErr)
			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			defer handler.StopCapture(capture)
			shard.EXPECT().GetMetricsHandler().Return(handler)
			logger := log.NewMockLogger(ctrl)
			shard.EXPECT().GetLogger().Return(logger)
			logged := make(chan struct{}, 1)
			const eventType = "EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED"
			logger.EXPECT().Error(tc.expectedLog, tag.WorkflowNamespace("namespace-name"), tag.WorkflowID(tc.workflowID),
				tag.WorkflowRunID("run-id"), gomock.Any(),
			).Do(func(string, ...tag.Tag) { logged <- struct{}{} })

			SendWorkflowHeartbeatNotification(t.Context(), shard, &WorkflowHeartbeatNotification{
				workflowKey:      definition.NewWorkflowKey("namespace-id", tc.workflowID, "run-id"),
				namespaceName:    "namespace-name",
				controlQueue:     "control-queue",
				triggerEventType: eventType,
			})

			await.Rcv(t, logged)
			recordings := capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationResults.Name())
			require.Len(t, recordings, 1)
			require.Equal(t, int64(1), recordings[0].Value)
			require.Equal(t, map[string]string{"namespace": "namespace-name", "event_type": eventType, "result": "internal_error"}, recordings[0].Tags)
			require.Empty(t, capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationDispatchLatency.Name()))
			requireWHNDispatchLifecycle(t, capture)
		})
	}
}

func TestSendWorkflowHeartbeatNotificationRecoversDispatchPanic(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	shard := historyi.NewMockShardContext(ctrl)
	shard.EXPECT().GetConfig().Return(&configs.Config{
		WorkflowHeartbeatNotificationRolloutPercent:  func(string) int { return 100 },
		WorkflowHeartbeatNotificationDispatchTimeout: func(string) time.Duration { return 10 * time.Second },
	}).AnyTimes()
	expectImmediateWHNDispatch(ctrl, shard)
	handler := metricstest.NewCaptureHandler()
	capture := handler.StartCapture()
	defer handler.StopCapture(capture)
	shard.EXPECT().GetMetricsHandler().Return(handler)
	matchingClient := matchingservicemock.NewMockMatchingServiceClient(ctrl)
	shard.EXPECT().GetMatchingClient().Return(matchingClient, nil)
	dispatched := make(chan context.Context, 1)
	matchingClient.EXPECT().DispatchNexusTask(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ *matchingservice.DispatchNexusTaskRequest, _ ...grpc.CallOption) (*matchingservice.DispatchNexusTaskResponse, error) {
			dispatched <- ctx
			panic("test panic during WHN dispatch")
		},
	)
	logger := log.NewMockLogger(ctrl)
	shard.EXPECT().GetLogger().Return(logger)
	logged := make(chan struct{}, 1)
	logger.EXPECT().Error("Panic is captured", tag.WorkflowNamespace("namespace-name"), tag.WorkflowID("workflow-id"),
		tag.WorkflowRunID("run-id"), gomock.Any(), gomock.Any(),
	).Do(func(string, ...tag.Tag) { logged <- struct{}{} })

	SendWorkflowHeartbeatNotification(t.Context(), shard, &WorkflowHeartbeatNotification{
		workflowKey:      definition.NewWorkflowKey("namespace-id", "workflow-id", "run-id"),
		namespaceName:    "namespace-name",
		controlQueue:     "control-queue",
		triggerEventType: "WorkflowExecutionSignaled",
	})

	await.Rcv(t, logged)
	require.ErrorIs(t, await.Rcv(t, dispatched).Err(), context.Canceled)
	requireWHNDispatchLifecycle(t, capture)
}

func expectImmediateWHNDispatch(ctrl *gomock.Controller, shard *historyi.MockShardContext) {
	engine := historyi.NewMockEngine(ctrl)
	shard.EXPECT().GetEngine(gomock.Any()).Return(engine, nil)
	engine.EXPECT().NotifyNewTasks(gomock.Any()).Do(func(batch map[tasks.Category][]tasks.Task) {
		for _, task := range batch[tasks.CategoryMemoryImmediate] {
			task.(*tasks.MemoryImmediateTask).Run(context.Background())
		}
	})
}

func TestSendWorkflowHeartbeatNotificationDisabled(t *testing.T) {
	ctrl := gomock.NewController(t)
	shard := historyi.NewMockShardContext(ctrl)
	shard.EXPECT().GetConfig().Return(&configs.Config{
		WorkflowHeartbeatNotificationRolloutPercent: func(string) int { return 0 },
	})
	SendWorkflowHeartbeatNotification(context.Background(), shard, &WorkflowHeartbeatNotification{
		namespaceName: "namespace-name",
		workflowKey:   definition.NewWorkflowKey("namespace-id", "workflow-id", "run-id"),
	})
}

func whnWorkerResponse(
	t *testing.T,
	outcome workerpb.WorkflowHeartbeatNotificationResult_Outcome,
	currentTaskToken []byte,
) *matchingservice.DispatchNexusTaskResponse {
	data, err := proto.Marshal(&workerservicepb.ExecuteCommandsResponse{Results: []*workerpb.WorkerCommandResult{{
		Type: &workerpb.WorkerCommandResult_WorkflowHeartbeatNotification{
			WorkflowHeartbeatNotification: &workerpb.WorkflowHeartbeatNotificationResult{Outcome: outcome, CurrentTaskToken: currentTaskToken},
		},
	}}})
	require.NoError(t, err)
	return &matchingservice.DispatchNexusTaskResponse{Outcome: &matchingservice.DispatchNexusTaskResponse_Response{
		Response: &nexuspb.Response{Variant: &nexuspb.Response_StartOperation{StartOperation: &nexuspb.StartOperationResponse{
			Variant: &nexuspb.StartOperationResponse_SyncSuccess{SyncSuccess: &nexuspb.StartOperationResponse_Sync{
				Payload: &commonpb.Payload{Data: data},
			}},
		}}},
	}}
}

type whnMatchingClient struct {
	matchingservice.MatchingServiceClient
	delivered chan *matchingservice.DispatchNexusTaskRequest
	resp      *matchingservice.DispatchNexusTaskResponse
	err       error
}

func (c *whnMatchingClient) DispatchNexusTask(
	_ context.Context,
	request *matchingservice.DispatchNexusTaskRequest,
	_ ...grpc.CallOption,
) (*matchingservice.DispatchNexusTaskResponse, error) {
	c.delivered <- request
	return c.resp, c.err
}

type bufferedWorkflowHeartbeatNotificationUpdateRegistry struct {
	update.Registry
	hasOutgoing bool
}

func (r bufferedWorkflowHeartbeatNotificationUpdateRegistry) FailoverVersion() int64 { return 1 }
func (r bufferedWorkflowHeartbeatNotificationUpdateRegistry) HasOutgoingMessages(bool) bool {
	return r.hasOutgoing
}

func TestIsWorkflowHeartbeatNotificationInputType(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		eventType enumspb.EventType
		eligible  bool
	}{
		{"signal", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, true},
		{"cancellation", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED, true},
		{"timer", enumspb.EVENT_TYPE_TIMER_FIRED, true},
		{"activity completed", enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, true},
		{"activity failed", enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED, true},
		{"activity timed out", enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT, true},
		{"activity canceled", enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED, true},
		{"child workflow result", enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED, true},
		{"nexus result", enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT, true},
		{"child workflow started", enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED, true},
		{"child workflow start failed", enumspb.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED, true},
		{"external signal result", enumspb.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED, true},
		{"external signal failed", enumspb.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED, true},
		{"external cancel result", enumspb.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED, true},
		{"external cancel failed", enumspb.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED, true},
		{"nexus started", enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED, true},
		{"nexus cancel request completed", enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED, true},
		{"nexus cancel request failed", enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED, true},
		{"activity started", enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, false},
		{"unrelated event", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED, false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.eligible, IsWorkflowHeartbeatNotificationInputType(tc.eventType))
		})
	}
}

func TestIsWorkflowHeartbeatNotificationEnabled(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name    string
		want    bool
		percent int
	}{
		{"zero percent disables all", false, 0},
		{"hundred percent enables all", true, 100},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			shard := historyi.NewMockShardContext(gomock.NewController(t))
			shard.EXPECT().GetConfig().Return(&configs.Config{
				WorkflowHeartbeatNotificationRolloutPercent: func(string) int { return tc.percent },
			})
			require.Equal(t, tc.want, IsWorkflowHeartbeatNotificationEnabled(shard, "namespace", "workflow"))
		})
	}
}

func TestIsWorkflowHeartbeatNotificationEnabledRequiresNamespaceAndWorkflowID(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		namespaceName string
		workflowID    string
	}{
		{name: "empty namespace", workflowID: "workflow"},
		{name: "empty workflow ID", namespaceName: "namespace"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			shard := historyi.NewMockShardContext(gomock.NewController(t))
			require.False(t, IsWorkflowHeartbeatNotificationEnabled(shard, tc.namespaceName, tc.workflowID))
		})
	}
}

func TestWorkflowHeartbeatNotificationRolloutIsSticky(t *testing.T) {
	t.Parallel()
	shard := historyi.NewMockShardContext(gomock.NewController(t))
	shard.EXPECT().GetConfig().Return(&configs.Config{
		WorkflowHeartbeatNotificationRolloutPercent: func(string) int { return 50 },
	}).AnyTimes()

	selected := 0
	for i := range 100 {
		workflowID := "workflow-" + strconv.Itoa(i)
		first := IsWorkflowHeartbeatNotificationEnabled(shard, "namespace", workflowID)
		require.Equal(t, first, IsWorkflowHeartbeatNotificationEnabled(shard, "namespace", workflowID))
		if first {
			selected++
		}
	}
	require.Positive(t, selected)
	require.Less(t, selected, 100)
}

func TestHasBufferedWorkflowHeartbeatNotificationInput(t *testing.T) {
	t.Parallel()
	input := &historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_TIMER_FIRED}
	newInput := &historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_TIMER_FIRED}
	nonInput := &historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED}
	newEvents := make([]*historypb.HistoryEvent, 5)
	for i := range newEvents {
		eventType := enumspb.EVENT_TYPE_TIMER_FIRED
		if i%2 == 0 {
			eventType = enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED
		}
		newEvents[i] = &historypb.HistoryEvent{EventType: eventType}
	}
	for _, tc := range []struct {
		name      string
		buffered  []*historypb.HistoryEvent
		newEvents []*historypb.HistoryEvent
		found     bool
		checked   int
	}{
		{name: "empty buffer"},
		{name: "prior input", buffered: []*historypb.HistoryEvent{input, nonInput}, found: true, checked: 1},
		{name: "only non-input events", buffered: []*historypb.HistoryEvent{nonInput}, checked: 1},
		{name: "only new input", buffered: []*historypb.HistoryEvent{newInput}, newEvents: []*historypb.HistoryEvent{newInput}, checked: 1},
		{name: "prior and new inputs of the same type", buffered: []*historypb.HistoryEvent{newInput, input}, newEvents: []*historypb.HistoryEvent{newInput}, found: true, checked: 2},
		{name: "only new events", buffered: newEvents, newEvents: newEvents, checked: 5},
		{name: "new events before prior input", buffered: append(slices.Clone(newEvents), input), newEvents: newEvents, found: true, checked: 6},
		{name: "new events before a long non-input prefix", buffered: append(append(slices.Clone(newEvents), slices.Repeat([]*historypb.HistoryEvent{nonInput}, 100)...), input), newEvents: newEvents, found: true, checked: 106},
		{name: "input after a non-input prefix stops the scan", buffered: append(slices.Repeat([]*historypb.HistoryEvent{nonInput}, 6), input, nonInput), found: true, checked: 7},
		{name: "only a long non-input prefix", buffered: slices.Repeat([]*historypb.HistoryEvent{nonInput}, 100), checked: 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ms := historyi.NewMockMutableState(gomock.NewController(t))
			checked := 0
			ms.EXPECT().HasAnyBufferedEvent(gomock.Any()).DoAndReturn(func(filter func(*historypb.HistoryEvent) bool) bool {
				return slices.ContainsFunc(tc.buffered, func(event *historypb.HistoryEvent) bool {
					checked++
					return filter(event)
				})
			})
			require.Equal(t, tc.found, HasBufferedWorkflowHeartbeatNotificationInput(ms, tc.newEvents))
			require.Equal(t, tc.checked, checked)
		})
	}
}

func TestHasBufferedWorkflowHeartbeatNotificationInputSequentialInputs(t *testing.T) {
	t.Parallel()
	var buffered []*historypb.HistoryEvent
	for range 6 {
		buffered = append(buffered, &historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED})
	}
	ms := historyi.NewMockMutableState(gomock.NewController(t))
	ms.EXPECT().HasAnyBufferedEvent(gomock.Any()).DoAndReturn(func(filter func(*historypb.HistoryEvent) bool) bool {
		return slices.ContainsFunc(buffered, filter)
	}).AnyTimes()
	for i, eventType := range []enumspb.EventType{
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
	} {
		event := &historypb.HistoryEvent{EventType: eventType}
		buffered = append(buffered, event)
		require.Equal(t, i > 0, HasBufferedWorkflowHeartbeatNotificationInput(ms, []*historypb.HistoryEvent{event}), "input %d", i)
	}
}

func TestHandleWorkflowHeartbeatNotification(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name          string
		started       bool
		newEvents     []enumspb.EventType
		priorEvents   []enumspb.EventType
		pendingUpdate bool
		bufferedTypes []string
		firstType     string
		nilNamespace  bool
		prepareResult string
	}{
		{
			name:          "first timer result",
			started:       true,
			newEvents:     []enumspb.EventType{enumspb.EVENT_TYPE_TIMER_FIRED},
			bufferedTypes: []string{"TimerFired"},
			firstType:     "TimerFired",
		},
		{
			name:          "notification preparation fails",
			started:       true,
			newEvents:     []enumspb.EventType{enumspb.EVENT_TYPE_TIMER_FIRED},
			bufferedTypes: []string{"TimerFired"},
			firstType:     "TimerFired",
			prepareResult: "whn_build_error",
		},
		{
			name:          "worker does not support workflow heartbeat notification",
			started:       true,
			newEvents:     []enumspb.EventType{enumspb.EVENT_TYPE_TIMER_FIRED},
			bufferedTypes: []string{"TimerFired"},
			firstType:     "TimerFired",
			prepareResult: "whn_not_supported",
		},
		{
			name:          "previous signal",
			started:       true,
			newEvents:     []enumspb.EventType{enumspb.EVENT_TYPE_TIMER_FIRED},
			priorEvents:   []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED},
			bufferedTypes: []string{"TimerFired"},
		},
		{
			name:          "previous update",
			started:       true,
			newEvents:     []enumspb.EventType{enumspb.EVENT_TYPE_TIMER_FIRED},
			pendingUpdate: true,
			bufferedTypes: []string{"TimerFired"},
		},
		{
			name:          "multiple events in one transaction",
			started:       true,
			newEvents:     []enumspb.EventType{enumspb.EVENT_TYPE_TIMER_FIRED, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED},
			bufferedTypes: []string{"TimerFired", "ActivityTaskCompleted"},
			firstType:     "TimerFired",
		},
		{
			name:          "unrelated buffered event",
			started:       true,
			newEvents:     []enumspb.EventType{enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED},
			priorEvents:   []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED},
			bufferedTypes: []string{"NexusOperationCompleted"},
			firstType:     "NexusOperationCompleted",
		},
		{
			name:          "activity start before signal",
			started:       true,
			newEvents:     []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED},
			priorEvents:   []enumspb.EventType{enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED},
			bufferedTypes: []string{"WorkflowExecutionSignaled"},
			firstType:     "WorkflowExecutionSignaled",
		},
		{
			name:          "activity start before completion",
			started:       true,
			newEvents:     []enumspb.EventType{enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED},
			priorEvents:   []enumspb.EventType{enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED},
			bufferedTypes: []string{"ActivityTaskCompleted"},
			firstType:     "ActivityTaskCompleted",
		},
		{
			name:          "activity start with pending update",
			started:       true,
			newEvents:     []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED},
			priorEvents:   []enumspb.EventType{enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED},
			pendingUpdate: true,
			bufferedTypes: []string{"WorkflowExecutionSignaled"},
		},
		{
			name:          "prior input of the same type",
			started:       true,
			newEvents:     []enumspb.EventType{enumspb.EVENT_TYPE_TIMER_FIRED},
			priorEvents:   []enumspb.EventType{enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, enumspb.EVENT_TYPE_TIMER_FIRED},
			bufferedTypes: []string{"TimerFired"},
		},
		{
			name:      "workflow task not started",
			newEvents: []enumspb.EventType{enumspb.EVENT_TYPE_TIMER_FIRED},
		},
		{
			name: "no new buffered events",
		},
		{
			name:         "nil namespace entry",
			started:      true,
			newEvents:    []enumspb.EventType{enumspb.EVENT_TYPE_TIMER_FIRED},
			nilNamespace: true,
		},
		{
			name:      "no eligible event",
			started:   true,
			newEvents: []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			newEvents := make([]*historypb.HistoryEvent, 0, len(tc.newEvents))
			for _, eventType := range tc.newEvents {
				newEvents = append(newEvents, &historypb.HistoryEvent{EventType: eventType})
			}
			var bufferedEvents []*historypb.HistoryEvent
			for _, eventType := range tc.priorEvents {
				bufferedEvents = append(bufferedEvents, &historypb.HistoryEvent{EventType: eventType})
			}
			bufferedEvents = append(bufferedEvents, newEvents...)
			controller := gomock.NewController(t)
			mutableState := historyi.NewMockMutableState(controller)
			if len(tc.newEvents) > 0 {
				mutableState.EXPECT().HasStartedWorkflowTask().Return(tc.started)
			}
			if tc.started && (len(tc.bufferedTypes) > 0 || tc.nilNamespace) {
				mutableState.EXPECT().HasAnyBufferedEvent(gomock.Any()).DoAndReturn(func(filter func(*historypb.HistoryEvent) bool) bool {
					return slices.ContainsFunc(bufferedEvents, filter)
				})
				namespaceEntry := tests.GlobalNamespaceEntry
				if tc.nilNamespace {
					namespaceEntry = nil
				}
				mutableState.EXPECT().GetNamespaceEntry().Return(namespaceEntry)
				if !slices.ContainsFunc(tc.priorEvents, IsWorkflowHeartbeatNotificationInputType) {
					mutableState.EXPECT().GetCurrentVersion().Return(int64(1))
				}
			}

			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(capture)
			workflowContext := &ContextImpl{
				MutableState:   mutableState,
				workflowKey:    definition.NewWorkflowKey("namespace-id", "workflow-id", "run-id"),
				metricsHandler: metricsHandler,
				updateRegistry: bufferedWorkflowHeartbeatNotificationUpdateRegistry{
					hasOutgoing: tc.pendingUpdate,
				},
			}
			shard := historyi.NewMockShardContext(controller)
			if tc.firstType != "" {
				shard.EXPECT().GetConfig().Return(&configs.Config{
					WorkflowHeartbeatNotificationRolloutPercent: func(string) int {
						if tc.prepareResult != "" {
							return 100
						}
						return 0
					},
				})
			}
			if tc.prepareResult != "" {
				shard.EXPECT().GetMetricsHandler().Return(metricsHandler)
			}
			switch tc.prepareResult {
			case "whn_build_error":
				mutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
					WorkflowTaskWorkerControlQueue: "control-queue",
					WorkflowTaskScheduledEventId:   1,
					WorkflowTaskStartedEventId:     2,
					WorkflowTaskStartedClock:       &clockspb.VectorClock{},
					WorkflowTaskStartedTime:        &timestamppb.Timestamp{Seconds: 100},
					WorkflowTaskAttempt:            1,
				})
				mutableState.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey("namespace-id", "\xff", "run-id"))
				logger := log.NewMockLogger(controller)
				logger.EXPECT().Warn("WHN: Unable to prepare workflow heartbeat notification", gomock.Any())
				workflowContext.logger = logger
			case "whn_not_supported":
				mutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{WorkflowTaskStartedEventId: 2})
			default:
				require.Empty(t, tc.prepareResult)
			}
			workflowContext.handleWorkflowHeartbeatNotification(context.Background(), shard, newEvents)

			buffered := capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationBufferedInput.Name())
			require.Len(t, buffered, len(tc.bufferedTypes))
			for i, inputType := range tc.bufferedTypes {
				require.Equal(t, inputType, buffered[i].Tags["event_type"])
				require.Equal(t, tests.GlobalNamespaceEntry.Name().String(), buffered[i].Tags["namespace"])
			}
			first := capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationEstimatedFirstBufferedInput.Name())
			if tc.firstType == "" {
				require.Empty(t, first)
			} else {
				require.Len(t, first, 1)
				require.Equal(t, tc.firstType, first[0].Tags["event_type"])
			}
			results := capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationResults.Name())
			if tc.prepareResult != "" {
				require.Len(t, results, 1)
				require.Equal(t, map[string]string{
					"namespace":  tests.GlobalNamespaceEntry.Name().String(),
					"event_type": tc.firstType,
					"result":     tc.prepareResult,
				}, results[0].Tags)
			} else {
				require.Empty(t, results)
			}
		})
	}
}

func TestHasPendingUpdateForWorkflowHeartbeatNotification(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name              string
		registry          update.Registry
		version           int64
		wantPendingUpdate bool
	}{
		{
			name:              "current registry has pending update",
			registry:          bufferedWorkflowHeartbeatNotificationUpdateRegistry{hasOutgoing: true},
			version:           1,
			wantPendingUpdate: true,
		},
		{
			name:     "current registry has no pending update",
			registry: bufferedWorkflowHeartbeatNotificationUpdateRegistry{},
			version:  1,
		},
		{
			name:     "stale registry with outgoing update",
			registry: bufferedWorkflowHeartbeatNotificationUpdateRegistry{hasOutgoing: true},
			version:  2,
		},
		{
			name: "no registry",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mutableState := historyi.NewMockMutableState(gomock.NewController(t))
			if tc.registry != nil {
				mutableState.EXPECT().GetCurrentVersion().Return(tc.version)
			}
			workflowContext := &ContextImpl{MutableState: mutableState, updateRegistry: tc.registry}
			require.Equal(t, tc.wantPendingUpdate, workflowContext.hasPendingUpdateForWorkflowHeartbeatNotification())
		})
	}
}

func TestWorkflowHeartbeatNotificationQueueContext(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	shard := historyi.NewMockShardContext(ctrl)
	shard.EXPECT().GetConfig().Return(&configs.Config{
		WorkflowHeartbeatNotificationRolloutPercent:  func(string) int { return 100 },
		WorkflowHeartbeatNotificationDispatchTimeout: func(string) time.Duration { return time.Minute },
	}).AnyTimes()
	shard.EXPECT().GetMetricsHandler().Return(metrics.NoopMetricsHandler).AnyTimes()
	shard.EXPECT().GetLogger().Return(log.NewNoopLogger()).AnyTimes()
	engine := historyi.NewMockEngine(ctrl)
	shard.EXPECT().GetEngine(gomock.Any()).Return(engine, nil)
	var task *tasks.MemoryImmediateTask
	engine.EXPECT().NotifyNewTasks(gomock.Any()).Do(func(batch map[tasks.Category][]tasks.Task) {
		task = batch[tasks.CategoryMemoryImmediate][0].(*tasks.MemoryImmediateTask)
	})
	started := make(chan context.Context, 1)
	shard.EXPECT().GetMatchingClient().Return(&whnBlockingMatchingClient{started: started}, nil)
	type contextKey struct{}
	key := contextKey{}
	requestCtx, requestCancel := context.WithCancel(context.WithValue(t.Context(), key, "request metadata"))
	requestCancel()
	SendWorkflowHeartbeatNotification(requestCtx, shard, &WorkflowHeartbeatNotification{
		workflowKey:   definition.NewWorkflowKey("namespace-id", "workflow-id", "run-id"),
		namespaceName: "namespace",
	})
	require.NotNil(t, task)
	queueCtx, queueCancel := context.WithCancel(t.Context())
	defer queueCancel()
	finished := make(chan struct{}, 1)
	go func() { task.Run(queueCtx); finished <- struct{}{} }()
	dispatchCtx := await.Rcv(t, started)
	require.NoError(t, dispatchCtx.Err())
	deadline, ok := dispatchCtx.Deadline()
	require.True(t, ok)
	require.WithinDuration(t, time.Now().Add(time.Minute), deadline, 10*time.Second)
	require.Equal(t, "request metadata", dispatchCtx.Value(key))
	queueCancel()
	await.Rcv(t, finished)
	require.ErrorIs(t, dispatchCtx.Err(), context.Canceled)
}

type whnBlockingMatchingClient struct {
	matchingservice.MatchingServiceClient
	started chan context.Context
}

func (c *whnBlockingMatchingClient) DispatchNexusTask(ctx context.Context, _ *matchingservice.DispatchNexusTaskRequest, _ ...grpc.CallOption) (*matchingservice.DispatchNexusTaskResponse, error) {
	c.started <- ctx
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestWorkflowHeartbeatNotificationUnavailableEngine(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	shard := historyi.NewMockShardContext(ctrl)
	shard.EXPECT().GetConfig().Return(&configs.Config{
		WorkflowHeartbeatNotificationRolloutPercent: func(string) int { return 100 },
	})
	shard.EXPECT().GetEngine(gomock.Any()).Return(nil, context.Canceled)
	shard.EXPECT().GetLogger().Return(log.NewNoopLogger())
	SendWorkflowHeartbeatNotification(t.Context(), shard, &WorkflowHeartbeatNotification{
		workflowKey:   definition.NewWorkflowKey("namespace-id", "workflow-id", "run-id"),
		namespaceName: "namespace",
	})
}
