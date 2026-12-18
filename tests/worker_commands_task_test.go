package tests

import (
	"context"
	"flag"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	activitypb "go.temporal.io/api/activity/v1"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	workerservicepb "go.temporal.io/api/nexusservices/workerservice/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/taskpoller"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/service/history"
	"go.temporal.io/server/tests/testcore"
	"go.uber.org/fx"
	"google.golang.org/protobuf/types/known/durationpb"
)

type WorkerCommandsTaskSuite struct {
	parallelsuite.Suite[*WorkerCommandsTaskSuite]
}

func requireActivityOwner(t *testing.T, taskToken []byte, chasmOwned bool) {
	t.Helper()
	token, err := tasktoken.NewSerializer().Deserialize(taskToken)
	require.NoError(t, err)
	require.Equal(t, chasmOwned, len(token.GetComponentRef()) > 0, "unexpected Activity owner")
}

func TestWorkerCommandsTaskSuite(t *testing.T) {
	parallelsuite.Run(t, &WorkerCommandsTaskSuite{})
}

// TestDispatchCancelToWorker tests that when an activity cancellation is requested,
// the server dispatches an ActivityCommandTask to the worker's control queue via Nexus.
func (s *WorkerCommandsTaskSuite) TestDispatchCancelToWorker() {
	for _, testCase := range []struct {
		name               string
		withHandoffOptions bool
	}{
		{name: "WorkflowActivity"},
		{name: "ChasmWorkflowActivity", withHandoffOptions: true},
	} {
		s.Run(testCase.name, func(s *WorkerCommandsTaskSuite) {
			env := testcore.NewEnv(
				s.T(),
				testcore.WithDynamicConfig(dynamicconfig.EnableCancelActivityWorkerCommand, true),
				testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
				testcore.WithDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true),
			)

			var handoffOptions *activitypb.HandoffOptions
			if testCase.withHandoffOptions {
				handoffOptions = &activitypb.HandoffOptions{}
			}

			tv := env.Tv()
			poller := env.TaskPoller()

			// Get the control queue name from test vars
			controlQueueName := tv.ControlQueueName(env.Namespace().String())
			s.T().Logf("WorkerInstanceKey: %s", tv.WorkerInstanceKey())
			s.T().Logf("ControlQueueName: %s", controlQueueName)

			// Start the workflow
			startResp, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
				RequestId:                tv.Any().String(),
				Namespace:                env.Namespace().String(),
				WorkflowId:               tv.WorkflowID(),
				WorkflowType:             tv.WorkflowType(),
				TaskQueue:                tv.TaskQueue(),
				WorkflowExecutionTimeout: durationpb.New(60 * time.Second),
				WorkflowTaskTimeout:      durationpb.New(10 * time.Second),
			})
			s.NoError(err)
			s.T().Logf("Started workflow: %s/%s", tv.WorkflowID(), startResp.RunId)

			// Poll and complete first workflow task - schedule the activity
			_, err = poller.PollAndHandleWorkflowTask(tv,
				func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					return &workflowservice.RespondWorkflowTaskCompletedRequest{
						Commands: []*commandpb.Command{
							{
								CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
								Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
									ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
										ActivityId:             tv.ActivityID(),
										ActivityType:           tv.ActivityType(),
										TaskQueue:              tv.TaskQueue(),
										ScheduleToCloseTimeout: durationpb.New(60 * time.Second),
										StartToCloseTimeout:    durationpb.New(60 * time.Second),
										HandoffOptions:         handoffOptions,
									},
								},
							},
						},
					}, nil
				})
			s.NoError(err)
			s.T().Log("Scheduled activity")

			// Poll for activity task and start running the activity.
			activityPollResp, err := env.FrontendClient().PollActivityTaskQueue(s.Context(), &workflowservice.PollActivityTaskQueueRequest{
				Namespace:              env.Namespace().String(),
				TaskQueue:              tv.TaskQueue(),
				Identity:               tv.WorkerIdentity(),
				WorkerInstanceKey:      tv.WorkerInstanceKey(),
				WorkerControlTaskQueue: controlQueueName,
			})
			s.NoError(err)
			s.NotNil(activityPollResp)
			s.NotEmpty(activityPollResp.TaskToken)
			requireActivityOwner(s.T(), activityPollResp.GetTaskToken(), testCase.withHandoffOptions)
			s.T().Log("Activity started with WorkerInstanceKey")

			// Request workflow cancellation
			s.T().Log("Requesting workflow cancellation...")
			_, err = env.FrontendClient().RequestCancelWorkflowExecution(s.Context(), &workflowservice.RequestCancelWorkflowExecutionRequest{
				Namespace: env.Namespace().String(),
				WorkflowExecution: &commonpb.WorkflowExecution{
					WorkflowId: tv.WorkflowID(),
					RunId:      startResp.RunId,
				},
			})
			s.NoError(err)

			// Simulate what the SDK does when a workflow is cancelled.
			// Poll and complete the workflow task with RequestCancelActivityTask command.
			// This sets CancelRequested=true and triggers the dispatch of ActivityCommandTask.
			_, err = poller.PollAndHandleWorkflowTask(tv,
				func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					// Find the scheduled event ID
					var scheduledEventID int64
					for _, event := range task.History.Events {
						if event.EventType == enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED {
							scheduledEventID = event.EventId
							break
						}
					}
					return &workflowservice.RespondWorkflowTaskCompletedRequest{
						Commands: []*commandpb.Command{
							{
								CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
								Attributes: &commandpb.Command_RequestCancelActivityTaskCommandAttributes{
									RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{
										ScheduledEventId: scheduledEventID,
									},
								},
							},
						},
					}, nil
				})
			s.NoError(err)
			s.T().Log("Workflow task completed with RequestCancelActivityTask command")

			// Poll Nexus control queue until we receive the notification request
			var nexusPollResp *workflowservice.PollNexusTaskQueueResponse
			s.Await(func(s *WorkerCommandsTaskSuite) {
				pollCtx, pollCancel := context.WithTimeout(s.Context(), 5*time.Second)
				defer pollCancel()
				resp, err := env.FrontendClient().PollNexusTaskQueue(pollCtx, &workflowservice.PollNexusTaskQueueRequest{
					Namespace: env.Namespace().String(),
					TaskQueue: &taskqueuepb.TaskQueue{Name: controlQueueName, Kind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS},
					Identity:  tv.WorkerIdentity(),
				})
				s.NoError(err)
				s.NotNil(resp)
				s.NotNil(resp.Request)
				nexusPollResp = resp
			}, await.Timeout(120*time.Second), await.PollFixed(100*time.Millisecond), await.Messagef("Timed out waiting for Nexus task"))

			// Verify we received the notification request on the control queue
			s.NotNil(nexusPollResp.Request, "Expected to receive Nexus request on control queue")

			startOp := nexusPollResp.Request.GetStartOperation()
			s.NotNil(startOp, "Expected StartOperation in Nexus request")
			s.Equal("temporal.api.nexusservices.workerservice.v1.WorkerService", startOp.Service, "Expected WorkerService")
			s.Equal("ExecuteCommands", startOp.Operation, "Expected ExecuteCommands operation")

			// Verify the payload contains the expected CancelActivity command with a task token
			// that matches the one sent to the worker when the activity started.
			s.NotNil(startOp.Payload, "Expected payload in StartOperation request")
			var executeReq workerservicepb.ExecuteCommandsRequest
			err = payload.Decode(startOp.Payload, &executeReq)
			s.NoError(err, "Failed to decode ExecuteCommandsRequest from payload")
			s.Len(executeReq.Commands, 1, "Expected exactly 1 command")
			cancelCmd := executeReq.Commands[0].GetCancelActivity()
			s.NotNil(cancelCmd, "Expected CancelActivity command")
			s.NotEmpty(cancelCmd.TaskToken, "Expected non-empty task token in CancelActivity command")
			// The cancel command's task token must match the one from the activity poll response.
			// The SDK uses exact task token bytes to look up and cancel running activities.
			s.Equal(activityPollResp.TaskToken, cancelCmd.TaskToken,
				"Cancel command task token must match the activity's original task token")
			s.T().Log("SUCCESS: Received ExecuteCommands Nexus request on control queue with matching CancelActivity task token")
		})
	}
}

// TestDispatchCancelOnWorkflowTermination tests that when a workflow is terminated,
// the server proactively dispatches cancel commands for in-flight activities
// that have a worker control queue. The activity is given a long timeout to
// ensure it is still in-flight when the workflow is terminated.
func (s *WorkerCommandsTaskSuite) TestDispatchCancelOnWorkflowTermination() {
	for _, testCase := range []struct {
		name               string
		withHandoffOptions bool
		handoffRetry       bool
	}{
		{name: "WorkflowActivity"},
		{name: "ChasmWorkflowActivity", withHandoffOptions: true},
		{name: "ChasmWorkflowActivityAfterHandoffRetry", withHandoffOptions: true, handoffRetry: true},
	} {
		s.Run(testCase.name, func(s *WorkerCommandsTaskSuite) {
			env := testcore.NewEnv(
				s.T(),
				testcore.WithDynamicConfig(dynamicconfig.EnableCancelActivityWorkerCommand, true),
				testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
				testcore.WithDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true),
			)
			tv := env.Tv()
			poller := env.TaskPoller()

			controlQueueName := tv.ControlQueueName(env.Namespace().String())

			// Start the workflow
			_, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
				RequestId:                tv.Any().String(),
				Namespace:                env.Namespace().String(),
				WorkflowId:               tv.WorkflowID(),
				WorkflowType:             tv.WorkflowType(),
				TaskQueue:                tv.TaskQueue(),
				WorkflowExecutionTimeout: durationpb.New(60 * time.Second),
				WorkflowTaskTimeout:      durationpb.New(10 * time.Second),
			})
			s.NoError(err)

			var handoffOptions *activitypb.HandoffOptions
			if testCase.withHandoffOptions {
				handoffOptions = &activitypb.HandoffOptions{}
			}

			// Schedule the activity
			_, err = poller.PollAndHandleWorkflowTask(tv,
				func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					return &workflowservice.RespondWorkflowTaskCompletedRequest{
						Commands: []*commandpb.Command{
							{
								CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
								Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
									ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
										ActivityId:   tv.ActivityID(),
										ActivityType: tv.ActivityType(),
										TaskQueue:    tv.TaskQueue(),
										// Long timeout to ensure the activity is still in-flight when the workflow is terminated.
										ScheduleToCloseTimeout: durationpb.New(5 * time.Minute),
										StartToCloseTimeout:    durationpb.New(5 * time.Minute),
										HandoffOptions:         handoffOptions,
									},
								},
							},
						},
					}, nil
				})
			s.NoError(err)

			// Poll for activity task and start it with a worker control queue
			activityPollRequest := &workflowservice.PollActivityTaskQueueRequest{
				Namespace:              env.Namespace().String(),
				TaskQueue:              tv.TaskQueue(),
				Identity:               tv.WorkerIdentity(),
				WorkerInstanceKey:      tv.WorkerInstanceKey(),
				WorkerControlTaskQueue: controlQueueName,
			}
			activityPollResp, err := env.FrontendClient().PollActivityTaskQueue(s.Context(), activityPollRequest)
			s.NoError(err)
			s.NotNil(activityPollResp)
			s.NotEmpty(activityPollResp.TaskToken)
			requireActivityOwner(s.T(), activityPollResp.GetTaskToken(), testCase.withHandoffOptions)

			if testCase.handoffRetry {
				staleTaskToken := activityPollResp.GetTaskToken()
				_, err = env.FrontendClient().RespondActivityTaskFailed(
					s.Context(),
					&workflowservice.RespondActivityTaskFailedRequest{
						Namespace: env.Namespace().String(),
						TaskToken: staleTaskToken,
						Failure: &failurepb.Failure{
							Message: "retry before handoff",
							FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
								ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{},
							},
						},
					},
				)
				s.NoError(err)

				activityPollResp, err = env.FrontendClient().PollActivityTaskQueue(s.Context(), activityPollRequest)
				s.NoError(err)
				requireActivityOwner(s.T(), activityPollResp.GetTaskToken(), testCase.withHandoffOptions)
				s.EqualValues(1, activityPollResp.GetAttempt())
				s.EqualValues(2, activityPollResp.GetHandoffAttempt())
				s.NotEqual(staleTaskToken, activityPollResp.GetTaskToken())
			}

			// Terminate the workflow directly (no cancellation request, no workflow task)
			_, err = env.FrontendClient().TerminateWorkflowExecution(s.Context(), &workflowservice.TerminateWorkflowExecutionRequest{
				Namespace:         env.Namespace().String(),
				WorkflowExecution: activityPollResp.WorkflowExecution,
				Reason:            "test termination",
			})
			s.NoError(err)

			// Poll Nexus control queue - should receive cancel command for the in-flight activity
			var nexusPollResp *workflowservice.PollNexusTaskQueueResponse
			s.Await(func(s *WorkerCommandsTaskSuite) {
				pollCtx, pollCancel := context.WithTimeout(s.Context(), 5*time.Second)
				defer pollCancel()
				resp, err := env.FrontendClient().PollNexusTaskQueue(pollCtx, &workflowservice.PollNexusTaskQueueRequest{
					Namespace: env.Namespace().String(),
					TaskQueue: &taskqueuepb.TaskQueue{Name: controlQueueName, Kind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS},
					Identity:  tv.WorkerIdentity(),
				})
				s.NoError(err)
				s.NotNil(resp)
				s.NotNil(resp.Request)
				nexusPollResp = resp
			}, await.Timeout(120*time.Second), await.PollFixed(100*time.Millisecond), await.Messagef("Timed out waiting for cancel command on control queue after termination"))

			// Verify the cancel command
			startOp := nexusPollResp.Request.GetStartOperation()
			s.NotNil(startOp, "Expected StartOperation in Nexus request")
			s.Equal("temporal.api.nexusservices.workerservice.v1.WorkerService", startOp.Service)
			s.Equal("ExecuteCommands", startOp.Operation)

			var executeReq workerservicepb.ExecuteCommandsRequest
			err = payload.Decode(startOp.Payload, &executeReq)
			s.NoError(err)
			s.Len(executeReq.Commands, 1, "Expected exactly 1 command")
			cancelCmd := executeReq.Commands[0].GetCancelActivity()
			s.NotNil(cancelCmd, "Expected CancelActivity command")
			s.Equal(activityPollResp.TaskToken, cancelCmd.TaskToken,
				"Cancel command task token must match the activity's original task token")
			_, err = env.FrontendClient().RespondActivityTaskCompleted(s.Context(), &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: activityPollResp.GetTaskToken(),
			})
			s.ErrorAs(err, new(*serviceerror.NotFound), "a terminated workflow must reject the old activity token")
			history, err := env.FrontendClient().GetWorkflowExecutionHistory(s.Context(), &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace().String(), Execution: activityPollResp.GetWorkflowExecution(),
			})
			s.Require().NoError(err)
			s.Require().NotEmpty(history.GetHistory().GetEvents())
			for _, event := range history.GetHistory().GetEvents() {
				s.Require().NotContains([]enumspb.EventType{
					enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED,
					enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED, enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
				}, event.GetEventType(), "workflow closure must not synthesize an activity terminal event")
			}
			s.T().Log("SUCCESS: Received cancel command on control queue after workflow termination")
		})
	}
}

// TestDispatchCancelOnWorkflowReset tests that when a workflow is reset,
// the old run is terminated and cancel commands are dispatched for its in-flight activities.
// The activity is given a long timeout to ensure it is still in-flight when the workflow is reset.
// Note: reset internally calls TerminateWorkflow, so this exercises the same code path as
// TestDispatchCancelOnWorkflowTermination — it verifies the plumbing rather than a distinct branch.
func (s *WorkerCommandsTaskSuite) TestDispatchCancelOnWorkflowReset() {
	env := testcore.NewEnv(s.T(), testcore.WithDynamicConfig(dynamicconfig.EnableCancelActivityWorkerCommand, true))
	tv := env.Tv()
	poller := env.TaskPoller()

	controlQueueName := tv.ControlQueueName(env.Namespace().String())

	// Start the workflow
	startResp, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
		RequestId:                tv.Any().String(),
		Namespace:                env.Namespace().String(),
		WorkflowId:               tv.WorkflowID(),
		WorkflowType:             tv.WorkflowType(),
		TaskQueue:                tv.TaskQueue(),
		WorkflowExecutionTimeout: durationpb.New(60 * time.Second),
		WorkflowTaskTimeout:      durationpb.New(10 * time.Second),
	})
	s.NoError(err)

	// Schedule the activity
	_, err = poller.PollAndHandleWorkflowTask(tv,
		func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
			return &workflowservice.RespondWorkflowTaskCompletedRequest{
				Commands: []*commandpb.Command{
					{
						CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
						Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
							ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
								ActivityId:   tv.ActivityID(),
								ActivityType: tv.ActivityType(),
								TaskQueue:    tv.TaskQueue(),
								// Long timeout to ensure the activity is still in-flight when the workflow is reset.
								ScheduleToCloseTimeout: durationpb.New(5 * time.Minute),
								StartToCloseTimeout:    durationpb.New(5 * time.Minute),
							},
						},
					},
				},
			}, nil
		})
	s.NoError(err)

	// Poll for activity task and start it with a worker control queue
	activityPollResp, err := env.FrontendClient().PollActivityTaskQueue(s.Context(), &workflowservice.PollActivityTaskQueueRequest{
		Namespace:              env.Namespace().String(),
		TaskQueue:              tv.TaskQueue(),
		Identity:               tv.WorkerIdentity(),
		WorkerInstanceKey:      tv.WorkerInstanceKey(),
		WorkerControlTaskQueue: controlQueueName,
	})
	s.NoError(err)
	s.NotNil(activityPollResp)
	s.NotEmpty(activityPollResp.TaskToken)

	// Find the WFT completed event ID for the reset point
	histResp, err := env.FrontendClient().GetWorkflowExecutionHistory(s.Context(), &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: env.Namespace().String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: tv.WorkflowID(),
			RunId:      startResp.RunId,
		},
	})
	s.NoError(err)
	var wftCompletedEventID int64
	for _, event := range histResp.History.Events {
		if event.EventType == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			wftCompletedEventID = event.EventId
			break
		}
	}
	s.NotZero(wftCompletedEventID)

	// Reset the workflow — this terminates the current run
	_, err = env.FrontendClient().ResetWorkflowExecution(s.Context(), &workflowservice.ResetWorkflowExecutionRequest{
		Namespace: env.Namespace().String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: tv.WorkflowID(),
			RunId:      startResp.RunId,
		},
		Reason:                    "test reset",
		RequestId:                 uuid.NewString(),
		WorkflowTaskFinishEventId: wftCompletedEventID,
	})
	s.NoError(err)

	// Poll Nexus control queue - should receive cancel command for the in-flight activity
	var nexusPollResp *workflowservice.PollNexusTaskQueueResponse
	s.Await(func(s *WorkerCommandsTaskSuite) {
		pollCtx, pollCancel := context.WithTimeout(s.Context(), 5*time.Second)
		defer pollCancel()
		resp, err := env.FrontendClient().PollNexusTaskQueue(pollCtx, &workflowservice.PollNexusTaskQueueRequest{
			Namespace: env.Namespace().String(),
			TaskQueue: &taskqueuepb.TaskQueue{Name: controlQueueName, Kind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS},
			Identity:  tv.WorkerIdentity(),
		})
		s.NoError(err)
		s.NotNil(resp)
		s.NotNil(resp.Request)
		nexusPollResp = resp
	}, await.Timeout(120*time.Second), await.Messagef("Timed out waiting for cancel command on control queue after reset"))

	// Verify the cancel command
	startOp := nexusPollResp.Request.GetStartOperation()
	s.NotNil(startOp, "Expected StartOperation in Nexus request")
	s.Equal("temporal.api.nexusservices.workerservice.v1.WorkerService", startOp.Service)
	s.Equal("ExecuteCommands", startOp.Operation)

	var executeReq workerservicepb.ExecuteCommandsRequest
	err = payload.Decode(startOp.Payload, &executeReq)
	s.NoError(err)
	s.Len(executeReq.Commands, 1, "Expected exactly 1 command")
	cancelCmd := executeReq.Commands[0].GetCancelActivity()
	s.NotNil(cancelCmd, "Expected CancelActivity command")
	s.Equal(activityPollResp.TaskToken, cancelCmd.TaskToken,
		"Cancel command task token must match the activity's original task token")
	s.T().Log("SUCCESS: Received cancel command on control queue after workflow reset")
}

// TestDispatchCancelOnWorkflowClosure checks active worker commands for several closure paths.
func (s *WorkerCommandsTaskSuite) TestDispatchCancelOnWorkflowClosure() {
	for _, tc := range []struct {
		name     string
		handoff  bool
		complete bool
		cancel   bool
		retry    bool
	}{{name: "MutableStateTimeout"}, {name: "ChasmTimeout", handoff: true},
		{name: "MutableStateCompletion", complete: true}, {name: "ChasmCompletion", handoff: true, complete: true},
		{name: "MutableStateCancellation", cancel: true}, {name: "ChasmCancellation", handoff: true, cancel: true},
		{name: "MutableStateRetry", retry: true}, {name: "ChasmRetry", handoff: true, retry: true}} {
		s.Run(tc.name, func(s *WorkerCommandsTaskSuite) {
			var controlledClock *workflowClosureClock
			if !tc.complete && !tc.cancel && !tc.retry {
				t := s.T()
				childName := os.Getenv(workflowClosureClockSubprocess)
				if childName == "" {
					runWorkflowClosureClockSubprocess(t)
					return
				}
				require.Equal(t, t.Name(), childName)
				controlledClock = &workflowClosureClock{}
				// The child process owns its History module and runs only this timeout case.
				originalModule := history.Module
				history.Module = fx.Options(originalModule, fx.Decorate(func() clock.TimeSource { return controlledClock }))
				t.Cleanup(func() { history.Module = originalModule })
			}
			env := testcore.NewEnv(s.T(),
				testcore.WithDynamicConfig(dynamicconfig.EnableCancelActivityWorkerCommand, true),
				testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
				testcore.WithDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true),
			)
			var handoffOptions *activitypb.HandoffOptions
			if tc.handoff {
				handoffOptions = &activitypb.HandoffOptions{}
			}
			tv := env.Tv()
			poller := env.TaskPoller()

			controlQueueName := tv.ControlQueueName(env.Namespace().String())

			var retryRunID string
			var workflowDeadline time.Time
			workflowTimeout := 3 * time.Second
			if tc.complete || tc.cancel || tc.retry {
				workflowTimeout = time.Minute
			}
			var retryPolicy *commonpb.RetryPolicy
			if tc.retry {
				retryPolicy = &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 2}
			}
			if controlledClock != nil {
				// Keep this Workflow's Matching tasks available while the History clock is frozen.
				// This changes the queue lifetime without changing the timers stored in History.
				taskLifetimeOverride := env.InjectFailpoint(grpcfaults.UnaryCall.Before())
				taskLifetimeOverride.CallWith(func(_ context.Context, request any) error {
					switch req := request.(type) {
					case *matchingservice.AddWorkflowTaskRequest:
						if req.GetExecution().GetWorkflowId() == tv.WorkflowID() {
							req.ScheduleToStartTimeout = durationpb.New(time.Hour)
						}
					case *matchingservice.AddActivityTaskRequest:
						if req.GetExecution().GetWorkflowId() == tv.WorkflowID() {
							req.ScheduleToStartTimeout = durationpb.New(time.Hour)
						}
					default:
						return nil
					}
					return nil
				})
				controlledClock.freeze()
			}
			startResp, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
				RequestId:                tv.Any().String(),
				Namespace:                env.Namespace().String(),
				WorkflowId:               tv.WorkflowID(),
				WorkflowType:             tv.WorkflowType(),
				TaskQueue:                tv.TaskQueue(),
				WorkflowExecutionTimeout: durationpb.New(workflowTimeout),
				WorkflowTaskTimeout:      durationpb.New(10 * time.Second),
				RetryPolicy:              retryPolicy,
			})
			s.NoError(err)

			if controlledClock != nil {
				description, err := env.AdminClient().DescribeMutableState(s.Context(), &adminservice.DescribeMutableStateRequest{
					Namespace: env.Namespace().String(),
					Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: startResp.GetRunId()},
				})
				s.Require().NoError(err)
				expiration := description.GetDatabaseMutableState().GetExecutionInfo().GetWorkflowRunExpirationTime()
				s.Require().NotNil(expiration)
				workflowDeadline = expiration.AsTime()
				// The capped Activity timeouts must expire after the Workflow.
				setupTime := workflowDeadline.Add(-time.Second)
				s.Require().True(controlledClock.advanceTo(setupTime), "setup clock must advance forward to %v", setupTime)
			}
			// Schedule the activity
			_, err = poller.PollAndHandleWorkflowTask(tv,
				func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					return &workflowservice.RespondWorkflowTaskCompletedRequest{
						Commands: []*commandpb.Command{
							{
								CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
								Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
									ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
										ActivityId:   tv.ActivityID(),
										ActivityType: tv.ActivityType(),
										TaskQueue:    tv.TaskQueue(),
										// Activity timeouts are capped to the Workflow Run timeout.
										ScheduleToCloseTimeout: durationpb.New(5 * time.Minute),
										StartToCloseTimeout:    durationpb.New(5 * time.Minute),
										HandoffOptions:         handoffOptions,
									},
								},
							},
						},
					}, nil
				})
			s.NoError(err)

			// Poll for activity task and start it with a worker control queue
			activityPollResp, err := env.FrontendClient().PollActivityTaskQueue(s.Context(), &workflowservice.PollActivityTaskQueueRequest{
				Namespace:              env.Namespace().String(),
				TaskQueue:              tv.TaskQueue(),
				Identity:               tv.WorkerIdentity(),
				WorkerInstanceKey:      tv.WorkerInstanceKey(),
				WorkerControlTaskQueue: controlQueueName,
			})
			s.NoError(err)
			s.NotNil(activityPollResp)
			s.NotEmpty(activityPollResp.TaskToken)
			requireActivityOwner(s.T(), activityPollResp.GetTaskToken(), tc.handoff)
			if controlledClock != nil {
				started := activityPollResp.GetStartedTime()
				s.Require().NotNil(started)
				s.Require().True(started.AsTime().Before(workflowDeadline), "Activity start %v must precede Workflow expiration %v", started.AsTime(), workflowDeadline)
				controlledClock.resume()
			}
			if tc.complete {
				_, err = env.FrontendClient().SignalWorkflowExecution(s.Context(), &workflowservice.SignalWorkflowExecutionRequest{
					Namespace: env.Namespace().String(), WorkflowExecution: activityPollResp.GetWorkflowExecution(), SignalName: "complete",
				})
				s.Require().NoError(err)
				_, err = poller.PollAndHandleWorkflowTask(tv, func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: []*commandpb.Command{{
						CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
						Attributes:  &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{}},
					}}}, nil
				})
				s.Require().NoError(err)
			}
			if tc.cancel {
				_, err = env.FrontendClient().RequestCancelWorkflowExecution(s.Context(), &workflowservice.RequestCancelWorkflowExecutionRequest{
					Namespace: env.Namespace().String(), WorkflowExecution: activityPollResp.GetWorkflowExecution(), RequestId: tv.RequestID(),
				})
				s.Require().NoError(err)
				_, err = poller.PollAndHandleWorkflowTask(tv, func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: []*commandpb.Command{{
						CommandType: enumspb.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
						Attributes:  &commandpb.Command_CancelWorkflowExecutionCommandAttributes{CancelWorkflowExecutionCommandAttributes: &commandpb.CancelWorkflowExecutionCommandAttributes{}},
					}}}, nil
				})
				s.Require().NoError(err)
			}
			if tc.retry {
				_, err = env.FrontendClient().SignalWorkflowExecution(s.Context(), &workflowservice.SignalWorkflowExecutionRequest{
					Namespace: env.Namespace().String(), WorkflowExecution: activityPollResp.GetWorkflowExecution(), SignalName: "retry",
				})
				s.Require().NoError(err)
				_, err = poller.PollAndHandleWorkflowTask(tv, func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: []*commandpb.Command{{
						CommandType: enumspb.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
						Attributes: &commandpb.Command_FailWorkflowExecutionCommandAttributes{FailWorkflowExecutionCommandAttributes: &commandpb.FailWorkflowExecutionCommandAttributes{
							Failure: &failurepb.Failure{Message: "retry workflow", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{}}},
						}},
					}}}, nil
				})
				s.Require().NoError(err)
				history, err := env.FrontendClient().GetWorkflowExecutionHistory(s.Context(), &workflowservice.GetWorkflowExecutionHistoryRequest{
					Namespace: env.Namespace().String(), Execution: activityPollResp.GetWorkflowExecution(),
				})
				s.Require().NoError(err)
				var nextRunID string
				for _, event := range history.GetHistory().GetEvents() {
					if event.GetWorkflowExecutionFailedEventAttributes() != nil {
						nextRunID = event.GetWorkflowExecutionFailedEventAttributes().GetNewExecutionRunId()
					}
				}
				s.Require().NotEmpty(nextRunID, "workflow failure must produce a retry run")
				retryRunID = nextRunID
				_, err = poller.PollAndHandleWorkflowTask(tv, func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: []*commandpb.Command{{
						CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
						Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
							ActivityId: tv.ActivityID(), ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
							StartToCloseTimeout: durationpb.New(time.Minute), HandoffOptions: handoffOptions,
						}},
					}}}, nil
				})
				s.Require().NoError(err)
			}

			// Both closure paths must dispatch a cancel command to the active worker.
			var nexusPollResp *workflowservice.PollNexusTaskQueueResponse
			s.Await(func(s *WorkerCommandsTaskSuite) {
				pollCtx, pollCancel := context.WithTimeout(s.Context(), 5*time.Second)
				defer pollCancel()
				resp, err := env.FrontendClient().PollNexusTaskQueue(pollCtx, &workflowservice.PollNexusTaskQueueRequest{
					Namespace: env.Namespace().String(),
					TaskQueue: &taskqueuepb.TaskQueue{Name: controlQueueName, Kind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS},
					Identity:  tv.WorkerIdentity(),
				})
				s.NoError(err)
				s.NotNil(resp)
				s.NotNil(resp.Request)
				nexusPollResp = resp
			}, await.Timeout(120*time.Second), await.PollFixed(100*time.Millisecond), await.Messagef("Timed out waiting for cancel command on control queue after workflow timeout"))

			// Verify the cancel command
			startOp := nexusPollResp.Request.GetStartOperation()
			s.NotNil(startOp, "Expected StartOperation in Nexus request")
			s.Equal("temporal.api.nexusservices.workerservice.v1.WorkerService", startOp.Service)
			s.Equal("ExecuteCommands", startOp.Operation)

			var executeReq workerservicepb.ExecuteCommandsRequest
			err = payload.Decode(startOp.Payload, &executeReq)
			s.NoError(err)
			s.Len(executeReq.Commands, 1, "Expected exactly 1 command")
			cancelCmd := executeReq.Commands[0].GetCancelActivity()
			s.NotNil(cancelCmd, "Expected CancelActivity command")
			s.Equal(activityPollResp.TaskToken, cancelCmd.TaskToken,
				"Cancel command task token must match the activity's original task token")
			_, err = env.FrontendClient().RespondActivityTaskCompleted(s.Context(), &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: activityPollResp.GetTaskToken(),
			})
			s.ErrorAs(err, new(*serviceerror.NotFound), "a closed workflow must reject the old activity token")
			history, err := env.FrontendClient().GetWorkflowExecutionHistory(s.Context(), &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace().String(), Execution: activityPollResp.GetWorkflowExecution(),
			})
			s.Require().NoError(err)
			events := history.GetHistory().GetEvents()
			s.Require().NotEmpty(events)
			if controlledClock != nil {
				timeoutEvent := events[len(events)-1]
				s.Require().Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT, timeoutEvent.GetEventType())
			}
			for _, event := range events {
				s.NotContains([]enumspb.EventType{
					enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED,
					enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED, enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
				}, event.GetEventType(), "workflow closure must not synthesize an activity terminal event")
			}
			if tc.retry {
				description, err := env.FrontendClient().DescribeWorkflowExecution(s.Context(), &workflowservice.DescribeWorkflowExecutionRequest{
					Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: retryRunID},
				})
				s.Require().NoError(err)
				s.Require().Len(description.GetPendingActivities(), 1, "the old token must not complete the new run's activity")
				s.Equal(tv.ActivityID(), description.GetPendingActivities()[0].GetActivityId())
			}
		})
	}
}

const workflowClosureClockSubprocess = "TEMPORAL_WORKFLOW_CLOSURE_CLOCK_SUBPROCESS"

func runWorkflowClosureClockSubprocess(t *testing.T) {
	t.Helper()
	parts := strings.Split(t.Name(), "/")
	for i, part := range parts {
		parts[i] = "^" + regexp.QuoteMeta(part) + "$"
	}
	args := []string{"-test.run=" + strings.Join(parts, "/"), "-test.v"}
	if deadline, ok := t.Deadline(); ok {
		args = append(args, "-test.timeout="+time.Until(deadline).String())
	}
	if testing.Short() {
		args = append(args, "-test.short")
	}
	flag.Visit(func(f *flag.Flag) {
		if !strings.HasPrefix(f.Name, "test.") || f.Name == "test.gocoverdir" {
			args = append(args, "-"+f.Name+"="+f.Value.String())
		}
	})
	cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
	cmd.Env = append(os.Environ(), workflowClosureClockSubprocess+"="+t.Name())
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "isolated Workflow timeout test output:\n%s", out)
	if strings.Contains(string(out), "--- SKIP: "+t.Name()+" ") {
		t.Skipf("isolated Workflow timeout test skipped:\n%s", out)
	}
	require.Contains(t, string(out), "--- PASS: "+t.Name()+" ", "isolated Workflow timeout test output:\n%s", out)
}

// workflowClosureClock freezes History timestamps during setup while real timers remain active.
type workflowClosureClock struct {
	clock.RealTimeSource
	mu        sync.Mutex
	frozenAt  time.Time
	resumedAt time.Time
}

func (c *workflowClosureClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.frozenAt.IsZero() {
		return c.RealTimeSource.Now()
	}
	if c.resumedAt.IsZero() {
		return c.frozenAt
	}
	return c.frozenAt.Add(time.Since(c.resumedAt))
}

func (c *workflowClosureClock) Since(t time.Time) time.Duration {
	return c.Now().Sub(t)
}

func (c *workflowClosureClock) freeze() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozenAt = c.RealTimeSource.Now()
}

func (c *workflowClosureClock) advanceTo(t time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !t.After(c.frozenAt) {
		return false
	}
	c.frozenAt = t
	return true
}

func (c *workflowClosureClock) resume() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.resumedAt = time.Now()
}

// TestDispatchCancelOnContinueAsNew tests that when a workflow continues-as-new,
// cancel commands are dispatched for in-flight activities from the old run.
// CaN creates a fresh mutable state — pending activities are abandoned, same as terminate.
func (s *WorkerCommandsTaskSuite) TestDispatchCancelOnContinueAsNew() {
	for _, tc := range []struct {
		name    string
		handoff bool
	}{{name: "MutableState"}, {name: "Chasm", handoff: true}} {
		s.Run(tc.name, func(s *WorkerCommandsTaskSuite) {
			env := testcore.NewEnv(s.T(),
				testcore.WithDynamicConfig(dynamicconfig.EnableCancelActivityWorkerCommand, true),
				testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
				testcore.WithDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true),
			)
			var handoffOptions *activitypb.HandoffOptions
			if tc.handoff {
				handoffOptions = &activitypb.HandoffOptions{}
			}
			tv := env.Tv()
			poller := env.TaskPoller()

			controlQueueName := tv.ControlQueueName(env.Namespace().String())

			// Start the workflow
			_, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
				RequestId:                tv.Any().String(),
				Namespace:                env.Namespace().String(),
				WorkflowId:               tv.WorkflowID(),
				WorkflowType:             tv.WorkflowType(),
				TaskQueue:                tv.TaskQueue(),
				WorkflowExecutionTimeout: durationpb.New(60 * time.Second),
				WorkflowTaskTimeout:      durationpb.New(10 * time.Second),
			})
			s.NoError(err)

			// Schedule the activity
			_, err = poller.PollAndHandleWorkflowTask(tv,
				func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					return &workflowservice.RespondWorkflowTaskCompletedRequest{
						Commands: []*commandpb.Command{
							{
								CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
								Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
									ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
										ActivityId:   tv.ActivityID(),
										ActivityType: tv.ActivityType(),
										TaskQueue:    tv.TaskQueue(),
										// Long timeout to ensure the activity is still in-flight when CaN happens.
										ScheduleToCloseTimeout: durationpb.New(5 * time.Minute),
										StartToCloseTimeout:    durationpb.New(5 * time.Minute),
										HandoffOptions:         handoffOptions,
									},
								},
							},
						},
					}, nil
				})
			s.NoError(err)

			// Poll for activity task and start it with a worker control queue
			activityPollResp, err := env.FrontendClient().PollActivityTaskQueue(s.Context(), &workflowservice.PollActivityTaskQueueRequest{
				Namespace:              env.Namespace().String(),
				TaskQueue:              tv.TaskQueue(),
				Identity:               tv.WorkerIdentity(),
				WorkerInstanceKey:      tv.WorkerInstanceKey(),
				WorkerControlTaskQueue: controlQueueName,
			})
			s.NoError(err)
			s.NotNil(activityPollResp)
			s.NotEmpty(activityPollResp.TaskToken)
			requireActivityOwner(s.T(), activityPollResp.GetTaskToken(), tc.handoff)

			// Signal the workflow to trigger a new workflow task
			_, err = env.FrontendClient().SignalWorkflowExecution(s.Context(), &workflowservice.SignalWorkflowExecutionRequest{
				Namespace:         env.Namespace().String(),
				WorkflowExecution: activityPollResp.WorkflowExecution,
				SignalName:        "trigger-can",
				Identity:          tv.WorkerIdentity(),
			})
			s.NoError(err)

			// Handle the workflow task by issuing ContinueAsNew
			_, err = poller.PollAndHandleWorkflowTask(tv,
				func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					return &workflowservice.RespondWorkflowTaskCompletedRequest{
						Commands: []*commandpb.Command{
							{
								CommandType: enumspb.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
								Attributes: &commandpb.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
									ContinueAsNewWorkflowExecutionCommandAttributes: &commandpb.ContinueAsNewWorkflowExecutionCommandAttributes{
										WorkflowType:        tv.WorkflowType(),
										TaskQueue:           tv.TaskQueue(),
										WorkflowTaskTimeout: durationpb.New(10 * time.Second),
										WorkflowRunTimeout:  durationpb.New(60 * time.Second),
									},
								},
							},
						},
					}, nil
				})
			s.NoError(err)

			_, err = env.FrontendClient().RespondActivityTaskCompleted(s.Context(), &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: activityPollResp.GetTaskToken(),
			})
			s.ErrorAs(err, new(*serviceerror.NotFound), "the old run's token must not complete an activity after continue-as-new")
			history, err := env.FrontendClient().GetWorkflowExecutionHistory(s.Context(), &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace().String(), Execution: activityPollResp.GetWorkflowExecution(),
			})
			s.Require().NoError(err)
			s.Require().NotEmpty(history.GetHistory().GetEvents())
			continuedAsNew := false
			for _, event := range history.GetHistory().GetEvents() {
				continuedAsNew = continuedAsNew || event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW
				s.NotContains([]enumspb.EventType{
					enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED,
					enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED, enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
				}, event.GetEventType(), "workflow closure must not synthesize an activity terminal event")
			}
			s.True(continuedAsNew)

			// Poll Nexus control queue - should receive cancel command for the in-flight activity
			var nexusPollResp *workflowservice.PollNexusTaskQueueResponse
			s.Await(func(s *WorkerCommandsTaskSuite) {
				pollCtx, pollCancel := context.WithTimeout(s.Context(), 5*time.Second)
				defer pollCancel()
				resp, err := env.FrontendClient().PollNexusTaskQueue(pollCtx, &workflowservice.PollNexusTaskQueueRequest{
					Namespace: env.Namespace().String(),
					TaskQueue: &taskqueuepb.TaskQueue{Name: controlQueueName, Kind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS},
					Identity:  tv.WorkerIdentity(),
				})
				s.NoError(err)
				s.NotNil(resp)
				s.NotNil(resp.Request)
				nexusPollResp = resp
			}, await.Timeout(120*time.Second), await.PollFixed(100*time.Millisecond), await.Messagef("Timed out waiting for cancel command on control queue after continue-as-new"))

			// Verify the cancel command
			startOp := nexusPollResp.Request.GetStartOperation()
			s.NotNil(startOp, "Expected StartOperation in Nexus request")
			s.Equal("temporal.api.nexusservices.workerservice.v1.WorkerService", startOp.Service)
			s.Equal("ExecuteCommands", startOp.Operation)

			var executeReq workerservicepb.ExecuteCommandsRequest
			err = payload.Decode(startOp.Payload, &executeReq)
			s.NoError(err)
			s.Len(executeReq.Commands, 1, "Expected exactly 1 command")
			cancelCmd := executeReq.Commands[0].GetCancelActivity()
			s.NotNil(cancelCmd, "Expected CancelActivity command")
			s.Equal(activityPollResp.TaskToken, cancelCmd.TaskToken,
				"Cancel command task token must match the activity's original task token")
			s.T().Log("SUCCESS: Received cancel command on control queue after continue-as-new")
		})
	}
}

// TestDispatchCancelToWorkerWithEagerActivity tests that worker commands work correctly
// for eagerly dispatched activities. Eager activities are started inline during
// RespondWorkflowTaskCompleted (bypassing matching/RecordActivityTaskStarted), so the
// server must set StartedClock in the eager path for worker commands to be dispatched.
func (s *WorkerCommandsTaskSuite) TestDispatchCancelToWorkerWithEagerActivity() {
	env := testcore.NewEnv(s.T(),
		testcore.WithDynamicConfig(dynamicconfig.EnableCancelActivityWorkerCommand, true),
		testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerExecution, true),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	tv := env.Tv()
	poller := env.TaskPoller()

	controlQueueName := tv.ControlQueueName(env.Namespace().String())

	// Start the workflow
	startResp, err := env.FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		RequestId:                tv.Any().String(),
		Namespace:                env.Namespace().String(),
		WorkflowId:               tv.WorkflowID(),
		WorkflowType:             tv.WorkflowType(),
		TaskQueue:                tv.TaskQueue(),
		WorkflowExecutionTimeout: durationpb.New(60 * time.Second),
		WorkflowTaskTimeout:      durationpb.New(10 * time.Second),
	})
	s.NoError(err)

	// Poll and complete first workflow task - schedule an eager activity.
	// WorkerControlTaskQueue is set on the WFT completion request (not the activity poll)
	// because for eager dispatch the activity is returned inline.
	wftResp, err := poller.PollAndHandleWorkflowTask(tv,
		func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
			return &workflowservice.RespondWorkflowTaskCompletedRequest{
				WorkerControlTaskQueue: controlQueueName,
				Commands: []*commandpb.Command{
					{
						CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
						Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
							ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
								ActivityId:             tv.ActivityID(),
								ActivityType:           tv.ActivityType(),
								TaskQueue:              tv.TaskQueue(),
								ScheduleToCloseTimeout: durationpb.New(60 * time.Second),
								StartToCloseTimeout:    durationpb.New(60 * time.Second),
								RequestEagerExecution:  true,
							},
						},
					},
				},
			}, nil
		},
	)
	s.NoError(err)
	s.NotEmpty(wftResp.GetActivityTasks(), "Expected eager activity task in WFT completion response")
	eagerActivityTaskToken := wftResp.GetActivityTasks()[0].TaskToken
	s.NotEmpty(eagerActivityTaskToken, "Expected task token from eager activity")
	s.T().Log("Activity eagerly dispatched")

	// Request workflow cancellation
	_, err = env.FrontendClient().RequestCancelWorkflowExecution(ctx, &workflowservice.RequestCancelWorkflowExecutionRequest{
		Namespace: env.Namespace().String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: tv.WorkflowID(),
			RunId:      startResp.RunId,
		},
	})
	s.NoError(err)

	// Poll and complete the workflow task with RequestCancelActivityTask command.
	_, err = poller.PollAndHandleWorkflowTask(tv,
		func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
			var scheduledEventID int64
			for _, event := range task.History.Events {
				if event.EventType == enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED {
					scheduledEventID = event.EventId
					break
				}
			}
			return &workflowservice.RespondWorkflowTaskCompletedRequest{
				Commands: []*commandpb.Command{
					{
						CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
						Attributes: &commandpb.Command_RequestCancelActivityTaskCommandAttributes{
							RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{
								ScheduledEventId: scheduledEventID,
							},
						},
					},
				},
			}, nil
		})
	s.NoError(err)
	s.T().Log("Workflow task completed with RequestCancelActivityTask command")

	// Poll Nexus control queue - cancel command should be dispatched because
	// StartedClock is set for the eager activity.
	var nexusPollResp *workflowservice.PollNexusTaskQueueResponse
	s.AwaitTrue(func() bool {
		pollCtx, pollCancel := context.WithTimeout(ctx, 5*time.Second)
		defer pollCancel()
		resp, err := env.FrontendClient().PollNexusTaskQueue(pollCtx, &workflowservice.PollNexusTaskQueueRequest{
			Namespace: env.Namespace().String(),
			TaskQueue: &taskqueuepb.TaskQueue{Name: controlQueueName, Kind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS},
			Identity:  tv.WorkerIdentity(),
		})
		if err == nil && resp != nil && resp.Request != nil {
			nexusPollResp = resp
			return true
		}
		return false
	}, await.Timeout(120*time.Second), await.Messagef("Timed out waiting for cancel command on control queue"))

	// Verify the cancel command
	startOp := nexusPollResp.Request.GetStartOperation()
	s.NotNil(startOp)
	s.Equal("temporal.api.nexusservices.workerservice.v1.WorkerService", startOp.Service)
	s.Equal("ExecuteCommands", startOp.Operation)

	var executeReq workerservicepb.ExecuteCommandsRequest
	err = payload.Decode(startOp.Payload, &executeReq)
	s.NoError(err)
	s.Len(executeReq.Commands, 1)
	cancelCmd := executeReq.Commands[0].GetCancelActivity()
	s.NotNil(cancelCmd, "Expected CancelActivity command")
	s.Equal(eagerActivityTaskToken, cancelCmd.TaskToken,
		"Cancel command task token must match the eager activity's task token")
	s.T().Log("SUCCESS: Received cancel command on control queue for eagerly dispatched activity")
}

// TestPollWorkerCommandsWithDeploymentOptions verifies that cancel commands are delivered
// when the worker commands poller has DeploymentOptions set in versioned mode, and that
// the worker commands TQ is NOT registered in the deployment version.
func (s *WorkerCommandsTaskSuite) TestPollWorkerCommandsWithDeploymentOptions() {
	env := testcore.NewEnv(s.T(),
		testcore.WithWorkerService("deployment version registration"),
		testcore.WithDynamicConfig(dynamicconfig.EnableCancelActivityWorkerCommand, true),
		testcore.WithDynamicConfig(dynamicconfig.EnableDeploymentVersions, true),
		testcore.WithDynamicConfig(dynamicconfig.FrontendEnableWorkerVersioningWorkflowAPIs, true),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 1),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 1),
	)
	tv := env.Tv().
		WithTaskQueue("worker-commands-tq").
		WithDeploymentSeries("worker-commands-deployment").
		WithBuildID("worker-commands-build")
	poller := env.TaskPoller()
	controlQueueName := tv.ControlQueueName(env.Namespace().String())
	deploymentOptions := tv.WorkerDeploymentOptions(true)

	// Poll workflow TQ with deployment options to register the deployment version.
	wfPollCtx, wfPollCancel := context.WithCancel(s.Context())
	defer wfPollCancel()
	go func() {
		_, _ = env.FrontendClient().PollWorkflowTaskQueue(wfPollCtx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace:         env.Namespace().String(),
			TaskQueue:         tv.TaskQueue(),
			Identity:          tv.WorkerIdentity(),
			DeploymentOptions: deploymentOptions,
		})
	}()

	// Wait for the deployment version to be created.
	s.Await(func(s *WorkerCommandsTaskSuite) {
		resp, err := env.FrontendClient().DescribeWorkerDeploymentVersion(s.Context(), &workflowservice.DescribeWorkerDeploymentVersionRequest{
			Namespace:         env.Namespace().String(),
			DeploymentVersion: tv.ExternalDeploymentVersion(),
		})
		s.NoError(err)
		s.NotNil(resp)
	}, await.Timeout(30*time.Second), await.PollBackoff(500*time.Millisecond), await.Messagef("Timed out waiting for deployment version to be created"))
	wfPollCancel()

	activityPollResp := s.startWorkflowAndCancelActivity(env, tv, poller, controlQueueName)

	// Poll Nexus control queue with DeploymentOptions — should receive cancel command.
	var nexusPollResp *workflowservice.PollNexusTaskQueueResponse
	s.Await(func(s *WorkerCommandsTaskSuite) {
		pollCtx, pollCancel := context.WithTimeout(s.Context(), 5*time.Second)
		defer pollCancel()
		resp, err := env.FrontendClient().PollNexusTaskQueue(pollCtx, &workflowservice.PollNexusTaskQueueRequest{
			Namespace:         env.Namespace().String(),
			TaskQueue:         &taskqueuepb.TaskQueue{Name: controlQueueName, Kind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS},
			Identity:          tv.WorkerIdentity(),
			DeploymentOptions: deploymentOptions,
		})
		s.NoError(err)
		s.NotNil(resp)
		s.NotNil(resp.Request)
		nexusPollResp = resp
	}, await.Timeout(120*time.Second), await.Messagef("Timed out waiting for cancel command"))

	s.verifyCancelCommand(nexusPollResp, activityPollResp.TaskToken)

	// Verify the normal TQ is registered but the worker commands TQ is not.
	descResp, err := env.FrontendClient().DescribeWorkerDeploymentVersion(s.Context(), &workflowservice.DescribeWorkerDeploymentVersionRequest{
		Namespace:         env.Namespace().String(),
		DeploymentVersion: tv.ExternalDeploymentVersion(),
	})
	s.NoError(err)
	tqNames := make([]string, 0, len(descResp.GetVersionTaskQueues()))
	for _, tq := range descResp.GetVersionTaskQueues() {
		tqNames = append(tqNames, tq.GetName())
	}
	s.Contains(tqNames, tv.TaskQueue().GetName(), "normal TQ should be registered in the deployment version")
	s.NotContains(tqNames, controlQueueName, "worker commands TQ should NOT be registered in the deployment version")
}

// TestPollWorkerCommandsWithWorkerVersionCapabilities verifies that cancel commands are
// delivered when the worker commands poller has UseVersioning=true (old versioning API).
// EnableDeploymentVersions is disabled to skip deployment workflow registration in the
// physical queue layer, which is orthogonal to the versioning skip in the partition manager.
func (s *WorkerCommandsTaskSuite) TestPollWorkerCommandsWithWorkerVersionCapabilities() {
	env := testcore.NewEnv(s.T(),
		testcore.WithDynamicConfig(dynamicconfig.EnableCancelActivityWorkerCommand, true),
		testcore.WithDynamicConfig(dynamicconfig.EnableDeploymentVersions, false),
	)
	tv := env.Tv()
	poller := env.TaskPoller()
	controlQueueName := tv.ControlQueueName(env.Namespace().String())

	activityPollResp := s.startWorkflowAndCancelActivity(env, tv, poller, controlQueueName)

	// Poll Nexus control queue with WorkerVersionCapabilities — should receive cancel command.
	var nexusPollResp *workflowservice.PollNexusTaskQueueResponse
	s.Await(func(s *WorkerCommandsTaskSuite) {
		pollCtx, pollCancel := context.WithTimeout(s.Context(), 5*time.Second)
		defer pollCancel()
		resp, err := env.FrontendClient().PollNexusTaskQueue(pollCtx, &workflowservice.PollNexusTaskQueueRequest{
			Namespace: env.Namespace().String(),
			TaskQueue: &taskqueuepb.TaskQueue{Name: controlQueueName, Kind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS},
			Identity:  tv.WorkerIdentity(),
			WorkerVersionCapabilities: &commonpb.WorkerVersionCapabilities{
				BuildId:       "test-build-1",
				UseVersioning: true,
			},
		})
		s.NoError(err)
		s.NotNil(resp)
		s.NotNil(resp.Request)
		nexusPollResp = resp
	}, await.Timeout(120*time.Second), await.Messagef("Timed out waiting for cancel command"))

	s.verifyCancelCommand(nexusPollResp, activityPollResp.TaskToken)
}

// startWorkflowAndCancelActivity starts a workflow, schedules and starts an activity,
// then requests cancellation. Returns the activity poll response (for task token matching).
func (s *WorkerCommandsTaskSuite) startWorkflowAndCancelActivity(
	env *testcore.TestEnv,
	tv *testvars.TestVars,
	poller *taskpoller.TaskPoller,
	controlQueueName string,
) *workflowservice.PollActivityTaskQueueResponse {
	// Start workflow
	startResp, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
		RequestId:                tv.Any().String(),
		Namespace:                env.Namespace().String(),
		WorkflowId:               tv.WorkflowID(),
		WorkflowType:             tv.WorkflowType(),
		TaskQueue:                tv.TaskQueue(),
		WorkflowExecutionTimeout: durationpb.New(60 * time.Second),
		WorkflowTaskTimeout:      durationpb.New(10 * time.Second),
	})
	s.NoError(err)
	_ = startResp

	// Schedule activity
	_, err = poller.PollAndHandleWorkflowTask(tv,
		func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
			return &workflowservice.RespondWorkflowTaskCompletedRequest{
				Commands: []*commandpb.Command{
					{
						CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
						Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
							ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
								ActivityId:             tv.ActivityID(),
								ActivityType:           tv.ActivityType(),
								TaskQueue:              tv.TaskQueue(),
								ScheduleToCloseTimeout: durationpb.New(60 * time.Second),
								StartToCloseTimeout:    durationpb.New(60 * time.Second),
							},
						},
					},
				},
			}, nil
		})
	s.NoError(err)

	// Poll and start activity with control queue
	activityPollResp, err := env.FrontendClient().PollActivityTaskQueue(s.Context(), &workflowservice.PollActivityTaskQueueRequest{
		Namespace:              env.Namespace().String(),
		TaskQueue:              tv.TaskQueue(),
		Identity:               tv.WorkerIdentity(),
		WorkerInstanceKey:      tv.WorkerInstanceKey(),
		WorkerControlTaskQueue: controlQueueName,
	})
	s.NoError(err)
	s.NotEmpty(activityPollResp.TaskToken)

	// Request workflow cancellation
	_, err = env.FrontendClient().RequestCancelWorkflowExecution(s.Context(), &workflowservice.RequestCancelWorkflowExecutionRequest{
		Namespace:         env.Namespace().String(),
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID()},
	})
	s.NoError(err)

	// Complete workflow task with cancel activity command
	_, err = poller.PollAndHandleWorkflowTask(tv,
		func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
			var scheduledEventID int64
			for _, event := range task.History.Events {
				if event.EventType == enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED {
					scheduledEventID = event.EventId
					break
				}
			}
			return &workflowservice.RespondWorkflowTaskCompletedRequest{
				Commands: []*commandpb.Command{
					{
						CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
						Attributes: &commandpb.Command_RequestCancelActivityTaskCommandAttributes{
							RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{
								ScheduledEventId: scheduledEventID,
							},
						},
					},
				},
			}, nil
		})
	s.NoError(err)

	return activityPollResp
}

// verifyCancelCommand asserts that the Nexus poll response contains a CancelActivity command
// with a task token matching the original activity poll.
func (s *WorkerCommandsTaskSuite) verifyCancelCommand(
	nexusPollResp *workflowservice.PollNexusTaskQueueResponse,
	expectedTaskToken []byte,
) {
	startOp := nexusPollResp.Request.GetStartOperation()
	s.NotNil(startOp)
	s.Equal("temporal.api.nexusservices.workerservice.v1.WorkerService", startOp.Service)
	s.Equal("ExecuteCommands", startOp.Operation)

	var executeReq workerservicepb.ExecuteCommandsRequest
	err := payload.Decode(startOp.Payload, &executeReq)
	s.NoError(err)
	s.Len(executeReq.Commands, 1)
	cancelCmd := executeReq.Commands[0].GetCancelActivity()
	s.NotNil(cancelCmd)
	s.Equal(expectedTaskToken, cancelCmd.TaskToken)
}
