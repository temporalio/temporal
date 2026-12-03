package workercommands

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	workerservicepb "go.temporal.io/api/nexusservices/workerservice/v1"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/tasks"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
)

func testWorkerCommandsTask() *tasks.WorkerCommandsTask {
	return &tasks.WorkerCommandsTask{
		WorkflowKey: definition.NewWorkflowKey("test-ns-id", "test-wf-id", "test-run-id"),
		Commands: []*workerpb.WorkerCommand{
			{Type: &workerpb.WorkerCommand_CancelActivity{
				CancelActivity: &workerpb.CancelActivityCommand{TaskToken: []byte("token1")},
			}},
		},
		Destination: "/temporal-sys/worker-commands/test-ns/key1",
	}
}

func requireMetricValue(t *testing.T, snap map[string][]*metricstest.CapturedRecording, expectedOutcome string) {
	t.Helper()
	recordings := snap[metrics.WorkerCommandsSent.Name()]
	require.Len(t, recordings, 1, "expected exactly 1 metric recording per command")
	require.Equal(t, expectedOutcome, recordings[0].Tags["outcome"])
	require.Equal(t, "test-namespace", recordings[0].Tags["namespace"])
	require.Equal(t, "cancel_activity", recordings[0].Tags["command_type"])
}

func TestExecute_FeatureFlagOff_DropsTask(t *testing.T) {
	d := &Dispatcher{
		config: &configs.Config{
			EnableCancelActivityWorkerCommand: func(string) bool { return false },
			WorkerCommandsDispatchTimeout:     func() time.Duration { return 10 * time.Second },
		},
		logger: log.NewNoopLogger(),
	}

	task := testWorkerCommandsTask()
	err := d.Execute(context.Background(), task, "test-namespace")
	require.NoError(t, err, "task should be silently dropped when feature flag is off")
}

func TestExecute_EmptyCommands_DropsTask(t *testing.T) {
	d := &Dispatcher{
		config: &configs.Config{
			EnableCancelActivityWorkerCommand: func(string) bool { return true },
			WorkerCommandsDispatchTimeout:     func() time.Duration { return 10 * time.Second },
		},
		logger: log.NewNoopLogger(),
	}

	task := testWorkerCommandsTask()
	task.Commands = nil
	err := d.Execute(context.Background(), task, "test-namespace")
	require.NoError(t, err, "task with no commands should be dropped")
}

func TestExecuteWorkflowTaskNotificationWithActivityCancellationDisabled(t *testing.T) {
	t.Parallel()
	client := matchingservicemock.NewMockMatchingServiceClient(gomock.NewController(t))
	dispatcher := &Dispatcher{
		matchingClient: client,
		config: &configs.Config{
			EnableCancelActivityWorkerCommand: func(string) bool { return false },
			WorkerCommandsDispatchTimeout:     func() time.Duration { return time.Second },
		},
		metricsHandler: metrics.NoopMetricsHandler,
		logger:         log.NewNoopLogger(),
	}
	notification := &workerpb.WorkerCommand{
		Type: &workerpb.WorkerCommand_WorkflowTaskNotification{
			WorkflowTaskNotification: &workerpb.WorkflowTaskNotification{
				TaskToken: []byte("workflow task"),
				Reason:    workerpb.WorkflowTaskNotification_REASON_EXTERNAL_WORK_PENDING,
			},
		},
	}
	task := testWorkerCommandsTask()
	task.Commands = append(task.Commands, notification)
	client.EXPECT().DispatchNexusTask(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *matchingservice.DispatchNexusTaskRequest, _ ...any) (*matchingservice.DispatchNexusTaskResponse, error) {
			var message workerservicepb.ExecuteCommandsRequest
			require.NoError(t, proto.Unmarshal(req.GetRequest().GetStartOperation().GetPayload().GetData(), &message))
			protorequire.ProtoEqual(t, &workerservicepb.ExecuteCommandsRequest{Commands: []*workerpb.WorkerCommand{notification}}, &message)
			return nil, errors.New("test dispatch failure")
		},
	)
	require.ErrorContains(t, dispatcher.Execute(t.Context(), task, "test-namespace"), "test dispatch failure")
}

func TestExecute_DispatchSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockClient := matchingservicemock.NewMockMatchingServiceClient(ctrl)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)

	d := &Dispatcher{
		matchingClient: mockClient,
		config: &configs.Config{
			EnableCancelActivityWorkerCommand: func(string) bool { return true },
			WorkerCommandsDispatchTimeout:     func() time.Duration { return 10 * time.Second },
		},
		metricsHandler: metricsHandler,
		logger:         log.NewNoopLogger(),
	}

	var capturedReq *matchingservice.DispatchNexusTaskRequest
	mockClient.EXPECT().DispatchNexusTask(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *matchingservice.DispatchNexusTaskRequest, _ ...any) (*matchingservice.DispatchNexusTaskResponse, error) {
			capturedReq = req
			return &matchingservice.DispatchNexusTaskResponse{
				Outcome: &matchingservice.DispatchNexusTaskResponse_Response{
					Response: &nexuspb.Response{
						Variant: &nexuspb.Response_StartOperation{
							StartOperation: &nexuspb.StartOperationResponse{
								Variant: &nexuspb.StartOperationResponse_SyncSuccess{
									SyncSuccess: &nexuspb.StartOperationResponse_Sync{},
								},
							},
						},
					},
				},
			}, nil
		})

	task := testWorkerCommandsTask()
	err := d.Execute(context.Background(), task, "test-namespace")
	require.NoError(t, err)

	require.NotNil(t, capturedReq)
	require.Equal(t, enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS, capturedReq.TaskQueue.Kind,
		"dispatch request must use TASK_QUEUE_KIND_WORKER_COMMANDS, not TASK_QUEUE_KIND_NORMAL")
	require.Equal(t, task.Destination, capturedReq.TaskQueue.Name)

	requireMetricValue(t, capture.Snapshot(), "success")
}

func TestExecute_DispatchRPCError(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockClient := matchingservicemock.NewMockMatchingServiceClient(ctrl)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)

	d := &Dispatcher{
		matchingClient: mockClient,
		config: &configs.Config{
			EnableCancelActivityWorkerCommand: func(string) bool { return true },
			WorkerCommandsDispatchTimeout:     func() time.Duration { return 10 * time.Second },
		},
		metricsHandler: metricsHandler,
		logger:         log.NewNoopLogger(),
	}

	mockClient.EXPECT().DispatchNexusTask(gomock.Any(), gomock.Any()).Return(
		nil, errors.New("connection refused"))

	task := testWorkerCommandsTask()
	err := d.Execute(context.Background(), task, "test-namespace")
	require.Error(t, err)
	require.Contains(t, err.Error(), "connection refused")

	requireMetricValue(t, capture.Snapshot(), "rpc_error")
}

func TestExecute_UpstreamTimeout(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockClient := matchingservicemock.NewMockMatchingServiceClient(ctrl)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)

	d := &Dispatcher{
		matchingClient: mockClient,
		config: &configs.Config{
			EnableCancelActivityWorkerCommand: func(string) bool { return true },
			WorkerCommandsDispatchTimeout:     func() time.Duration { return 10 * time.Second },
		},
		metricsHandler: metricsHandler,
		logger:         log.NewNoopLogger(),
	}

	mockClient.EXPECT().DispatchNexusTask(gomock.Any(), gomock.Any()).Return(
		&matchingservice.DispatchNexusTaskResponse{
			Outcome: &matchingservice.DispatchNexusTaskResponse_RequestTimeout{
				RequestTimeout: &matchingservice.DispatchNexusTaskResponse_Timeout{},
			},
		}, nil)

	task := testWorkerCommandsTask()
	err := d.Execute(context.Background(), task, "test-namespace")
	require.NoError(t, err, "upstream timeout should not be retried — worker is likely gone")

	requireMetricValue(t, capture.Snapshot(), "no_poller")
}

func TestHandleError_WorkerError_ReturnNil(t *testing.T) {
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)

	d := &Dispatcher{
		metricsHandler: metricsHandler,
		logger:         log.NewNoopLogger(),
	}

	// Worker-returned errors (ApplicationError, CanceledError) are permanent.
	workerErr := temporal.NewApplicationError("worker bug", "SomeType", nil)
	task := testWorkerCommandsTask()
	err := d.handleError(workerErr, task, "test-namespace")
	require.NoError(t, err, "worker-returned errors are permanent and should be swallowed")

	requireMetricValue(t, capture.Snapshot(), "worker_error")
}

func TestHandleError_UpstreamTimeout_ReturnNil(t *testing.T) {
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)

	d := &Dispatcher{
		metricsHandler: metricsHandler,
		logger:         log.NewNoopLogger(),
	}

	handlerErr := nexus.NewHandlerErrorf(nexus.HandlerErrorTypeUpstreamTimeout, "upstream timeout")
	task := testWorkerCommandsTask()
	err := d.handleError(handlerErr, task, "test-namespace")
	require.NoError(t, err, "upstream timeout should not be retried — worker is likely gone")

	requireMetricValue(t, capture.Snapshot(), "no_poller")
}

func TestHandleError_NonRetryableHandlerError_ReturnNil(t *testing.T) {
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)

	d := &Dispatcher{
		metricsHandler: metricsHandler,
		logger:         log.NewNoopLogger(),
	}

	handlerErr := nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "bad request")
	task := testWorkerCommandsTask()
	err := d.handleError(handlerErr, task, "test-namespace")
	require.NoError(t, err, "non-retryable handler errors should be swallowed")

	requireMetricValue(t, capture.Snapshot(), "non_retryable_error")
}

func TestHandleError_OtherHandlerError_ReturnRetryable(t *testing.T) {
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)

	d := &Dispatcher{
		metricsHandler: metricsHandler,
		logger:         log.NewNoopLogger(),
	}

	handlerErr := nexus.NewHandlerErrorf(nexus.HandlerErrorTypeInternal, "something broke")
	task := testWorkerCommandsTask()
	err := d.handleError(handlerErr, task, "test-namespace")
	require.Error(t, err, "transport errors should be retried")

	requireMetricValue(t, capture.Snapshot(), "transport_error")
}
