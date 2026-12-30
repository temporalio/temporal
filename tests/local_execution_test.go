package tests

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/testx/testcontext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type localExecutionSuite struct {
	parallelsuite.Suite[*localExecutionSuite]
}

func TestLocalExecution(t *testing.T) {
	parallelsuite.Run(t, &localExecutionSuite{})
}

func (s *localExecutionSuite) TestCompletesInCommandOrder() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t)
	result := payloads.EncodeString("found")
	request := localExecutionCompletion(env, task,
		scheduleActivityForLocalExecution(queue),
		completeActivityForLocalExecution("activity", result),
		&commandpb.Command{
			CommandType:     enumspb.COMMAND_TYPE_RECORD_MARKER,
			ActivationIndex: proto.Int32(0),
			Attributes: &commandpb.Command_RecordMarkerCommandAttributes{
				RecordMarkerCommandAttributes: &commandpb.RecordMarkerCommandAttributes{MarkerName: "between-local-steps"},
			},
		},
		startLocalExecutionTimer(time.Nanosecond),
		&commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_LOCAL_EXECUTION_TIMER_FIRED, ActivationIndex: proto.Int32(1),
			Attributes: &commandpb.Command_LocalExecutionTimerFiredCommandAttributes{
				LocalExecutionTimerFiredCommandAttributes: &commandpb.LocalExecutionTimerFiredCommandAttributes{
					FireTimeOffset: durationpb.New(time.Nanosecond), TimerId: "timer",
				},
			},
		},
		completeLocalExecutionWorkflow(),
	)
	request.SdkMetadata = &sdkpb.WorkflowTaskCompletedMetadata{
		LocalExecutionActivations: []*sdkpb.WorkflowTaskCompletedMetadata_LocalExecutionActivation{
			{WorkflowTime: task.GetStartedTime()},
			{WorkflowTime: timestamppb.New(task.GetStartedTime().AsTime().Add(time.Nanosecond))},
		},
	}
	response, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.NoError(t, err)
	require.Empty(t, response.GetActivityTasks())
	require.Empty(t, response.GetAdoptedActivityTasks())

	events := localExecutionHistory(t, env, execution)
	require.Equal(t, []enumspb.EventType{
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
		enumspb.EVENT_TYPE_MARKER_RECORDED,
		enumspb.EVENT_TYPE_TIMER_STARTED,
		enumspb.EVENT_TYPE_TIMER_FIRED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
	}, localExecutionEventTypes(events))
	resultEvent := events[6].GetActivityTaskCompletedEventAttributes()
	require.Equal(t, events[5].GetEventId(), resultEvent.GetStartedEventId())
	require.True(t, result.Equal(resultEvent.GetResult()))
	protorequire.ProtoEqual(t, request.GetSdkMetadata(), events[3].GetWorkflowTaskCompletedEventAttributes().GetSdkMetadata())
	for i, event := range events {
		switch i {
		case 6:
			require.Equal(t, proto.Int32(0), event.ActivationIndex)
		case 9:
			require.Equal(t, proto.Int32(1), event.ActivationIndex)
		default:
			require.Nil(t, event.ActivationIndex)
		}
	}
}

func (s *localExecutionSuite) TestStoresOpaqueSDKMetadata() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t)
	outcome := completeActivityForLocalExecution("activity", payloads.EncodeString("found"))
	outcome.ActivationIndex = proto.Int32(7)
	request := localExecutionCompletion(env, task,
		scheduleActivityForLocalExecution(queue), outcome, completeLocalExecutionWorkflow())
	request.SdkMetadata = &sdkpb.WorkflowTaskCompletedMetadata{
		CoreUsedFlags: []uint32{42},
		LocalExecutionActivations: []*sdkpb.WorkflowTaskCompletedMetadata_LocalExecutionActivation{
			{WorkflowTime: timestamppb.New(task.GetStartedTime().AsTime().Add(-time.Second))},
		},
	}
	_, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.NoError(t, err)

	events := localExecutionHistory(t, env, execution)
	protorequire.ProtoEqual(t, request.GetSdkMetadata(), events[3].GetWorkflowTaskCompletedEventAttributes().GetSdkMetadata())
	require.Equal(t, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, events[6].GetEventType())
	require.Equal(t, outcome.ActivationIndex, events[6].ActivationIndex)
}

func (s *localExecutionSuite) TestCancelsInSameTask() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t)
	request := localExecutionCompletion(env, task,
		startLocalExecutionTimer(time.Hour),
		scheduleActivityForLocalExecution(queue),
		cancelLocalExecutionTimer(),
		requestLocalExecutionActivityCancellation("activity"),
		&commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_LOCAL_EXECUTION_ACTIVITY_RESOLVED, ActivationIndex: proto.Int32(0),
			Attributes: &commandpb.Command_LocalExecutionActivityResolvedCommandAttributes{
				LocalExecutionActivityResolvedCommandAttributes: &commandpb.LocalExecutionActivityResolvedCommandAttributes{
					ActivityId: "activity", LastAttempt: localExecutionAttempt(1), ResolutionTimeOffset: durationpb.New(0),
					Outcome: failedLocalExecutionOutcome(&failurepb.Failure{FailureInfo: &failurepb.Failure_CanceledFailureInfo{
						CanceledFailureInfo: &failurepb.CanceledFailureInfo{},
					}}, enumspb.RETRY_STATE_UNSPECIFIED),
				},
			},
		},
		completeLocalExecutionWorkflow(),
	)
	request.SdkMetadata = &sdkpb.WorkflowTaskCompletedMetadata{
		LocalExecutionActivations: []*sdkpb.WorkflowTaskCompletedMetadata_LocalExecutionActivation{{WorkflowTime: task.GetStartedTime()}},
	}
	response, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.NoError(t, err)
	require.Empty(t, response.GetAdoptedActivityTasks())
	events := localExecutionHistory(t, env, execution)
	types := localExecutionEventTypes(events)
	require.Contains(t, types, enumspb.EVENT_TYPE_TIMER_CANCELED)
	require.NotContains(t, types, enumspb.EVENT_TYPE_TIMER_FIRED)
	cancelRequested := events[len(events)-4]
	canceled := events[len(events)-2]
	require.Equal(t, enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED, cancelRequested.GetEventType())
	require.Equal(t, cancelRequested.GetEventId(), canceled.GetActivityTaskCanceledEventAttributes().GetLatestCancelRequestedEventId())
	require.Equal(t, proto.Int32(0), canceled.ActivationIndex)
	for _, event := range events {
		if event.GetEventType() == enumspb.EVENT_TYPE_TIMER_CANCELED {
			require.Nil(t, event.ActivationIndex)
		}
	}
}

func (s *localExecutionSuite) TestRecordsCancellationAfterLocalActivityCompletes() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t)
	outcome := completeActivityForLocalExecution("activity", payloads.EncodeString("done"))
	outcome.ActivationIndex = nil
	request := localExecutionCompletion(env, task,
		scheduleActivityForLocalExecution(queue),
		outcome,
		requestLocalExecutionActivityCancellation("activity"),
	)
	response, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.NoError(t, err)
	require.Empty(t, response.GetAdoptedActivityTasks())

	events := localExecutionHistory(t, env, execution)
	require.GreaterOrEqual(t, len(events), 8)
	complete := events[6].GetActivityTaskCompletedEventAttributes()
	cancel := events[7].GetActivityTaskCancelRequestedEventAttributes()
	require.NotNil(t, complete)
	require.NotNil(t, cancel)
	require.Equal(t, complete.GetScheduledEventId(), cancel.GetScheduledEventId())
}

func (s *localExecutionSuite) TestAdoptsAndCancelsLater() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t)
	attempt := localExecutionAttempt(1)
	attempt.LastHeartbeatTimeOffset = durationpb.New(0)
	details := payloads.EncodeString("progress")
	attempt.LastHeartbeatDetails = details
	request := localExecutionCompletion(env, task,
		scheduleRunningActivityForLocalExecution(queue, attempt), startLocalExecutionTimer(time.Hour))
	request.ForceCreateNewWorkflowTask = true
	request.ReturnNewWorkflowTask = true
	response, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.NoError(t, err)
	require.Len(t, response.GetAdoptedActivityTasks(), 1)
	require.Empty(t, response.GetActivityTasks())
	adopted := response.GetAdoptedActivityTasks()[0]

	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
	desc, err := env.FrontendClient().DescribeWorkflowExecution(testcontext.For(t), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	require.Len(t, desc.GetPendingActivities(), 1)
	require.True(t, details.Equal(desc.GetPendingActivities()[0].GetHeartbeatDetails()))

	nextTask := response.GetWorkflowTask()
	require.NotNil(t, nextTask)
	require.True(t, nextTask.GetLocalWorkflowExecution())
	events := localExecutionHistory(t, env, execution)
	scheduled := events[4]
	require.Equal(t, enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, scheduled.GetEventType())
	require.Equal(t, task.GetStartedTime().AsTime(), events[5].GetEventTime().AsTime())
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), localExecutionCompletion(env, nextTask,
		&commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
			Attributes: &commandpb.Command_RequestCancelActivityTaskCommandAttributes{
				RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{
					ScheduledEventId: scheduled.GetEventId(),
				},
			},
		},
		&commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_CANCEL_TIMER,
			Attributes: &commandpb.Command_CancelTimerCommandAttributes{
				CancelTimerCommandAttributes: &commandpb.CancelTimerCommandAttributes{TimerId: "timer"},
			},
		},
	))
	require.NoError(t, err)
	heartbeat, err := env.FrontendClient().RecordActivityTaskHeartbeat(testcontext.For(t), &workflowservice.RecordActivityTaskHeartbeatRequest{
		Namespace: env.Namespace().String(), TaskToken: adopted.GetTaskToken(), ResourceId: execution.GetWorkflowId(),
	})
	require.NoError(t, err)
	require.True(t, heartbeat.GetCancelRequested())
	_, err = env.FrontendClient().RespondActivityTaskCanceled(testcontext.For(t), &workflowservice.RespondActivityTaskCanceledRequest{
		Namespace: env.Namespace().String(), TaskToken: adopted.GetTaskToken(), ResourceId: execution.GetWorkflowId(),
	})
	require.NoError(t, err)
	types := localExecutionEventTypes(localExecutionHistory(t, env, execution))
	require.Contains(t, types, enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED)
	require.Contains(t, types, enumspb.EVENT_TYPE_TIMER_CANCELED)
}

func (s *localExecutionSuite) TestHandsOffRunningActivityWithCancellationRequested() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t)
	request := localExecutionCompletion(env, task,
		scheduleRunningActivityForLocalExecution(queue, localExecutionAttempt(5)), requestLocalExecutionActivityCancellation("activity"))
	response, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.NoError(t, err)
	require.Len(t, response.GetAdoptedActivityTasks(), 1)
	heartbeat, err := env.FrontendClient().RecordActivityTaskHeartbeat(testcontext.For(t), &workflowservice.RecordActivityTaskHeartbeatRequest{
		Namespace:  env.Namespace().String(),
		TaskToken:  response.GetAdoptedActivityTasks()[0].GetTaskToken(),
		ResourceId: execution.GetWorkflowId(),
	})
	require.NoError(t, err)
	require.True(t, heartbeat.GetCancelRequested())
}

func (s *localExecutionSuite) TestCancelCommandCannotTargetAnAdoptedActivity() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t)
	request := localExecutionCompletion(env, task, scheduleRunningActivityForLocalExecution(queue, localExecutionAttempt(1)))
	request.ForceCreateNewWorkflowTask = true
	request.ReturnNewWorkflowTask = true
	response, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.NoError(t, err)
	require.Len(t, response.GetAdoptedActivityTasks(), 1)
	nextTask := response.GetWorkflowTask()
	require.NotEmpty(t, nextTask.GetTaskToken())

	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t),
		localExecutionCompletion(env, nextTask, requestLocalExecutionActivityCancellation("activity")))
	require.ErrorContains(t, err, "does not reference a schedule for local execution in this completion")

	heartbeat, err := env.FrontendClient().RecordActivityTaskHeartbeat(testcontext.For(t), &workflowservice.RecordActivityTaskHeartbeatRequest{
		Namespace:  env.Namespace().String(),
		TaskToken:  response.GetAdoptedActivityTasks()[0].GetTaskToken(),
		ResourceId: execution.GetWorkflowId(),
	})
	require.NoError(t, err)
	require.False(t, heartbeat.GetCancelRequested())
}

func (s *localExecutionSuite) TestPreservesRetry() {
	for _, tc := range []struct {
		name  string
		local bool
	}{
		{name: "adopt the locally started retry", local: true},
		{name: "schedule the retry on the server"},
	} {
		s.Run(tc.name, func(s *localExecutionSuite) {
			t := s.T()
			env, queue, execution, task := startLocalExecutionWorkflow(t)
			schedule := scheduleActivityForLocalExecution(queue)
			schedule.GetLocalExecutionActivityScheduledCommandAttributes().GetActivity().RetryPolicy = &commonpb.RetryPolicy{
				InitialInterval: durationpb.New(time.Nanosecond), BackoffCoefficient: 2, MaximumAttempts: 5,
			}
			failure := &failurepb.Failure{Message: "retry me", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
				ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{},
			}}
			attrs := schedule.GetLocalExecutionActivityScheduledCommandAttributes()
			if tc.local {
				attempt := localExecutionAttempt(5)
				attempt.PreviousAttemptFailure = failure
				attrs.Handoff = runningLocalExecutionHandoff(attempt)
			} else {
				attrs.Handoff = retryLocalExecutionHandoff(&commandpb.LocalExecutionActivityHandoff_RetryBackoff{
					LastAttempt: 4, FailureTimeOffset: durationpb.New(0), Failure: failure,
				})
			}
			request := localExecutionCompletion(env, task, schedule)
			result, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
			require.NoError(t, err)
			var token []byte
			if tc.local {
				require.Len(t, result.GetAdoptedActivityTasks(), 1)
				token = result.GetAdoptedActivityTasks()[0].GetTaskToken()
			} else {
				require.Empty(t, result.GetAdoptedActivityTasks())
				next, err := env.FrontendClient().PollActivityTaskQueue(testcontext.For(t), &workflowservice.PollActivityTaskQueueRequest{
					Namespace: env.Namespace().String(), TaskQueue: queue, Identity: "mock-sdk",
				})
				require.NoError(t, err)
				require.EqualValues(t, 5, next.GetAttempt())
				require.Equal(t, task.GetStartedTime().AsTime().Add(8*time.Nanosecond), next.GetCurrentAttemptScheduledTime().AsTime())
				token = next.GetTaskToken()
			}
			_, err = env.FrontendClient().RespondActivityTaskCompleted(testcontext.For(t), &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: token, ResourceId: execution.GetWorkflowId(),
			})
			require.NoError(t, err)
			events := localExecutionHistory(t, env, execution)
			require.NotContains(t, localExecutionEventTypes(events), enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED)
			started := events[5].GetActivityTaskStartedEventAttributes()
			require.EqualValues(t, 5, started.GetAttempt())
			require.Equal(t, failure.GetMessage(), started.GetLastFailure().GetMessage())
		})
	}
}

func (s *localExecutionSuite) TestReportsTerminalFailureWithoutRetryCommands() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t)
	schedule := scheduleActivityForLocalExecution(queue)
	schedule.GetLocalExecutionActivityScheduledCommandAttributes().GetActivity().RetryPolicy = &commonpb.RetryPolicy{MaximumAttempts: 5}
	const startOffset = time.Nanosecond
	const outcomeOffset = 2 * time.Nanosecond
	attempt := localExecutionAttempt(5)
	attempt.StartTimeOffset = durationpb.New(startOffset)
	request := localExecutionCompletion(env, task, schedule,
		failActivityForLocalExecution(&commandpb.LocalExecutionActivityResolvedCommandAttributes{
			ActivityId: "activity", LastAttempt: attempt, ResolutionTimeOffset: durationpb.New(outcomeOffset),
			Outcome: failedLocalExecutionOutcome(&failurepb.Failure{Message: "attempts exhausted"}, enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED),
		}),
	)
	request.ReturnNewWorkflowTask = true
	response, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.NoError(t, err)
	require.Empty(t, response.GetAdoptedActivityTasks())

	events := localExecutionHistory(t, env, execution)
	require.NotEmpty(t, response.GetWorkflowTask().GetTaskToken())
	started, failed := events[5], events[6]
	taskStart := task.GetStartedTime().AsTime()
	require.Nil(t, failed.ActivationIndex)
	require.Equal(t, taskStart.Add(startOffset), started.GetEventTime().AsTime())
	require.Equal(t, taskStart.Add(outcomeOffset), failed.GetEventTime().AsTime())
	require.EqualValues(t, 5, started.GetActivityTaskStartedEventAttributes().GetAttempt())
	require.Equal(t, started.GetEventId(), failed.GetActivityTaskFailedEventAttributes().GetStartedEventId())
	require.Equal(t, enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED, failed.GetActivityTaskFailedEventAttributes().GetRetryState())
}

func (s *localExecutionSuite) TestReportsTerminalTimeoutOnNextWorkflowTask() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t)
	const timeout = time.Nanosecond
	const timeoutType = enumspb.TIMEOUT_TYPE_START_TO_CLOSE
	schedule := scheduleActivityForLocalExecution(queue)
	schedule.GetLocalExecutionActivityScheduledCommandAttributes().GetActivity().StartToCloseTimeout = durationpb.New(timeout)
	request := localExecutionCompletion(env, task, schedule,
		failActivityForLocalExecution(&commandpb.LocalExecutionActivityResolvedCommandAttributes{
			ActivityId: "activity", LastAttempt: localExecutionAttempt(1), ResolutionTimeOffset: durationpb.New(timeout),
			Outcome: failedLocalExecutionOutcome(&failurepb.Failure{FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
				TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{TimeoutType: timeoutType},
			}}, enumspb.RETRY_STATE_TIMEOUT),
		}),
	)
	request.ReturnNewWorkflowTask = true
	response, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.NoError(t, err)
	require.Empty(t, response.GetAdoptedActivityTasks())
	require.NotEmpty(t, response.GetWorkflowTask().GetTaskToken())

	events := localExecutionHistory(t, env, execution)
	require.GreaterOrEqual(t, len(events), 7)
	timeoutEvent := events[6].GetActivityTaskTimedOutEventAttributes()
	require.NotNil(t, timeoutEvent)
	require.Equal(t, timeoutType, timeoutEvent.GetFailure().GetTimeoutFailureInfo().GetTimeoutType())
	require.Equal(t, enumspb.RETRY_STATE_TIMEOUT, timeoutEvent.GetRetryState())
}

func (s *localExecutionSuite) TestRejectsOversizedResultWithoutTerminatingWorkflow() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t,
		testcore.WithDynamicConfig(dynamicconfig.BlobSizeLimitWarn, 1024),
		testcore.WithDynamicConfig(dynamicconfig.BlobSizeLimitError, 1024),
	)
	outcome := completeActivityForLocalExecution("activity", payloads.EncodeString(strings.Repeat("x", 2048)))
	request := localExecutionCompletion(env, task, scheduleActivityForLocalExecution(queue), outcome)
	request.SdkMetadata = &sdkpb.WorkflowTaskCompletedMetadata{
		LocalExecutionActivations: []*sdkpb.WorkflowTaskCompletedMetadata_LocalExecutionActivation{
			{WorkflowTime: task.GetStartedTime()},
		},
	}
	_, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))

	events := localExecutionHistory(t, env, execution)
	require.Equal(t, []enumspb.EventType{
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED,
	}, localExecutionEventTypes(events)[:4])
	require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_PAYLOADS_TOO_LARGE, events[3].GetWorkflowTaskFailedEventAttributes().GetCause())
	require.NotContains(t, localExecutionEventTypes(events), enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED)
	require.NotContains(t, localExecutionEventTypes(events), enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED)
}

func (s *localExecutionSuite) TestOversizedHandoffHeartbeatFailsOnlyActivity() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t,
		testcore.WithDynamicConfig(dynamicconfig.BlobSizeLimitWarn, 1024),
		testcore.WithDynamicConfig(dynamicconfig.BlobSizeLimitError, 1024),
	)
	attempt := localExecutionAttempt(1)
	attempt.LastHeartbeatTimeOffset = durationpb.New(0)
	attempt.LastHeartbeatDetails = payloads.EncodeString(strings.Repeat("x", 2048))
	request := localExecutionCompletion(env, task, scheduleRunningActivityForLocalExecution(queue, attempt))
	request.ReturnNewWorkflowTask = true
	response, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.NoError(t, err)
	require.Empty(t, response.GetAdoptedActivityTasks())
	require.NotNil(t, response.GetWorkflowTask())

	events := localExecutionHistory(t, env, execution)
	require.NotContains(t, localExecutionEventTypes(events), enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED)
	failed := events[6].GetActivityTaskFailedEventAttributes()
	require.NotNil(t, failed)
	require.Equal(t, enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE, failed.GetRetryState())
	require.Equal(t, common.FailureReasonHeartbeatExceedsLimit, failed.GetFailure().GetMessage())
}

func (s *localExecutionSuite) TestPaginatesCommandsOverFourMiB() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t,
		testcore.WithDynamicConfig(dynamicconfig.EnableWorkflowTaskCompletionPagination, true),
		testcore.WithDynamicConfig(dynamicconfig.MaximumEventBatchSizeInBytes, 1024*1024),
	)
	const (
		completed  = 9
		grpcLimit  = 4 * 1024 * 1024
		resultSize = 512 * 1024
	)
	result := payloads.EncodeBytes(make([]byte, resultSize))
	commands := []*commandpb.Command{scheduleRunningActivityForLocalExecution(queue, localExecutionAttempt(5))}
	for i := range completed {
		schedule := scheduleActivityForLocalExecution(queue)
		schedule.GetLocalExecutionActivityScheduledCommandAttributes().GetActivity().ActivityId = fmt.Sprintf("activity-%d", i)
		commands = append(commands, schedule)
	}
	split := len(commands) + 5
	for i := range completed {
		commands = append(commands, completeActivityForLocalExecution(fmt.Sprintf("activity-%d", i), result))
	}
	require.Greater(t, proto.Size(&workflowservice.RespondWorkflowTaskCompletedRequest{Commands: commands}), grpcLimit)

	first := localExecutionCompletion(env, task, commands[:split]...)
	first.IntermediatePage = true
	require.Less(t, proto.Size(first), grpcLimit)
	intermediate, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), first)
	require.NoError(t, err)
	require.Empty(t, intermediate.GetAdoptedActivityTasks())

	// Buffering the first page must not expose any of its schedules or results.
	before, err := env.FrontendClient().DescribeWorkflowExecution(testcontext.For(t), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	require.Empty(t, before.GetPendingActivities())

	final := localExecutionCompletion(env, task, commands[split:]...)
	final.PageNumber = 1
	final.SdkMetadata = &sdkpb.WorkflowTaskCompletedMetadata{
		LocalExecutionActivations: []*sdkpb.WorkflowTaskCompletedMetadata_LocalExecutionActivation{{WorkflowTime: task.GetStartedTime()}},
	}
	require.Less(t, proto.Size(final), grpcLimit)
	response, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), final)
	require.NoError(t, err)
	require.Len(t, response.GetAdoptedActivityTasks(), 1)
	require.Equal(t, "activity", response.GetAdoptedActivityTasks()[0].GetActivityId())
	require.NotEmpty(t, response.GetAdoptedActivityTasks()[0].GetTaskToken())

	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), final)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))

	events := localExecutionHistory(t, env, execution)
	protorequire.ProtoEqual(t, final.GetSdkMetadata(), events[3].GetWorkflowTaskCompletedEventAttributes().GetSdkMetadata())
	var outcomes int
	for _, event := range events {
		if event.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED {
			outcomes++
			require.Equal(t, proto.Int32(0), event.ActivationIndex)
		} else {
			require.Nil(t, event.ActivationIndex)
		}
	}
	require.Equal(t, completed, outcomes)
}

func (s *localExecutionSuite) TestPaginatesHandoffsOverFourMiB() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t,
		testcore.WithDynamicConfig(dynamicconfig.EnableWorkflowTaskCompletionPagination, true),
	)
	const (
		handoffCount = 3
		grpcLimit    = 4 * 1024 * 1024
	)
	details := payloads.EncodeBytes(make([]byte, 1536*1024))
	var schedules []*commandpb.Command
	for i := range handoffCount {
		attempt := localExecutionAttempt(5)
		attempt.LastHeartbeatTimeOffset = durationpb.New(0)
		attempt.LastHeartbeatDetails = details
		schedule := scheduleRunningActivityForLocalExecution(queue, attempt)
		attrs := schedule.GetLocalExecutionActivityScheduledCommandAttributes().GetActivity()
		attrs.ActivityId = fmt.Sprintf("activity-%d", i)
		attrs.HeartbeatTimeout = durationpb.New(time.Minute)
		schedules = append(schedules, schedule)
	}
	require.Greater(t, proto.Size(&workflowservice.RespondWorkflowTaskCompletedRequest{Commands: schedules}), grpcLimit)

	client := env.FrontendClient()
	beforeHistory := localExecutionHistory(t, env, execution)
	page := localExecutionCompletion(env, task, schedules[:handoffCount-1]...)
	page.IntermediatePage = true
	require.Less(t, proto.Size(page), grpcLimit)
	intermediate, err := client.RespondWorkflowTaskCompleted(testcontext.For(t), page)
	require.NoError(t, err)
	require.Empty(t, intermediate.GetAdoptedActivityTasks())
	require.Equal(t, localExecutionEventTypes(beforeHistory), localExecutionEventTypes(localExecutionHistory(t, env, execution)))
	before, err := client.DescribeWorkflowExecution(testcontext.For(t), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	require.Empty(t, before.GetPendingActivities())

	final := localExecutionCompletion(env, task, schedules[handoffCount-1])
	final.PageNumber = 1
	require.Less(t, proto.Size(final), grpcLimit)
	response, err := client.RespondWorkflowTaskCompleted(testcontext.For(t), final)
	require.NoError(t, err)
	require.Len(t, response.GetAdoptedActivityTasks(), handoffCount)
	for i, adopted := range response.GetAdoptedActivityTasks() {
		require.Equal(t, schedules[i].GetLocalExecutionActivityScheduledCommandAttributes().GetActivity().GetActivityId(), adopted.GetActivityId())
		require.NotEmpty(t, adopted.GetTaskToken())
		token, err := tasktoken.NewSerializer().Deserialize(adopted.GetTaskToken())
		require.NoError(t, err)
		require.EqualValues(t, 5, token.GetAttempt())
	}
}

func (s *localExecutionSuite) TestHandoffBindsToScheduleWhenActivityIDIsReused() {
	for _, tc := range []struct {
		name         string
		handoffFirst bool
	}{
		{name: "second invocation adopted"},
		{name: "first invocation conflicts with its terminal outcome", handoffFirst: true},
	} {
		s.Run(tc.name, func(s *localExecutionSuite) {
			t := s.T()
			env, queue, execution, task := startLocalExecutionWorkflow(t,
				testcore.WithDynamicConfig(dynamicconfig.EnableWorkflowTaskCompletionPagination, true),
			)
			ctx := testcontext.For(t)
			client := env.FrontendClient()
			firstSchedule := scheduleActivityForLocalExecution(queue)
			nextSchedule := scheduleActivityForLocalExecution(queue)
			handoff := runningLocalExecutionHandoff(localExecutionAttempt(5))
			first := localExecutionCompletion(env, task, firstSchedule)
			if tc.handoffFirst {
				firstSchedule.GetLocalExecutionActivityScheduledCommandAttributes().Handoff = handoff
				other := scheduleRunningActivityForLocalExecution(queue, localExecutionAttempt(1))
				other.GetLocalExecutionActivityScheduledCommandAttributes().GetActivity().ActivityId = "other"
				first.Commands = []*commandpb.Command{other, firstSchedule}
			} else {
				nextSchedule.GetLocalExecutionActivityScheduledCommandAttributes().Handoff = handoff
			}
			first.IntermediatePage = true
			resp, err := client.RespondWorkflowTaskCompleted(ctx, first)
			require.NoError(t, err)
			require.Empty(t, resp.GetAdoptedActivityTasks())

			final := localExecutionCompletion(env, task,
				completeActivityForLocalExecution("activity", payloads.EncodeString("first")),
				nextSchedule,
				startLocalExecutionTimer(time.Hour),
			)
			final.PageNumber = 1
			final.SdkMetadata = &sdkpb.WorkflowTaskCompletedMetadata{
				LocalExecutionActivations: []*sdkpb.WorkflowTaskCompletedMetadata_LocalExecutionActivation{
					{WorkflowTime: task.GetStartedTime()},
				},
			}
			resp, err = client.RespondWorkflowTaskCompleted(ctx, final)
			if tc.handoffFirst {
				require.ErrorContains(t, err, "local Activity handoff conflicts")
				require.Nil(t, resp)
				requireLocalExecutionRollback(t, env, execution)
				return
			}

			require.NoError(t, err)
			require.Len(t, resp.GetAdoptedActivityTasks(), 1)
			token := resp.GetAdoptedActivityTasks()[0].GetTaskToken()
			require.NotEmpty(t, token)
			_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: token, ResourceId: execution.GetWorkflowId(),
				Result: payloads.EncodeString("second"),
			})
			require.NoError(t, err)

			var schedules, completions []int64
			for _, event := range localExecutionHistory(t, env, execution) {
				switch event.GetEventType() {
				case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
					require.Equal(t, "activity", event.GetActivityTaskScheduledEventAttributes().GetActivityId())
					schedules = append(schedules, event.GetEventId())
				case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
					completions = append(completions, event.GetActivityTaskCompletedEventAttributes().GetScheduledEventId())
				default:
				}
			}
			require.Len(t, schedules, 2)
			require.Equal(t, schedules, completions)
		})
	}
}

func (s *localExecutionSuite) TestDoesNotAdoptOnWorkflowClose() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t)
	request := localExecutionCompletion(env, task,
		scheduleRunningActivityForLocalExecution(queue, localExecutionAttempt(1)),
		completeLocalExecutionWorkflow(),
	)
	resp, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.NoError(t, err)
	require.Empty(t, resp.GetAdoptedActivityTasks())
	types := localExecutionEventTypes(localExecutionHistory(t, env, execution))
	require.Contains(t, types, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)
	require.NotContains(t, types, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED)
}

func (s *localExecutionSuite) TestRejectsInvalidHandoff() {
	for _, tc := range []struct {
		name    string
		handoff *commandpb.LocalExecutionActivityHandoff
		message string
	}{
		{name: "missing", message: "pending local Activity is missing a handoff"},
		{name: "empty", handoff: &commandpb.LocalExecutionActivityHandoff{}, message: "local Activity handoff is missing its state"},
	} {
		s.Run(tc.name, func(s *localExecutionSuite) {
			t := s.T()
			env, queue, execution, task := startLocalExecutionWorkflow(t)
			schedule := scheduleActivityForLocalExecution(queue)
			schedule.GetLocalExecutionActivityScheduledCommandAttributes().Handoff = tc.handoff
			resp, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), localExecutionCompletion(env, task, schedule))
			require.ErrorContains(t, err, tc.message)
			require.Nil(t, resp)
			requireLocalExecutionRollback(t, env, execution)
		})
	}
}

func (s *localExecutionSuite) TestRejectsInvalidCommandTimeOffset() {
	for _, tc := range []struct {
		name    string
		command func(*taskqueuepb.TaskQueue) *commandpb.Command
	}{
		{
			name: "missing Activity schedule offset",
			command: func(queue *taskqueuepb.TaskQueue) *commandpb.Command {
				schedule := scheduleRunningActivityForLocalExecution(queue, localExecutionAttempt(1))
				schedule.GetLocalExecutionActivityScheduledCommandAttributes().ScheduleTimeOffset = nil
				return schedule
			},
		},
		{
			name: "future Timer start offset",
			command: func(*taskqueuepb.TaskQueue) *commandpb.Command {
				timer := startLocalExecutionTimer(time.Hour)
				timer.GetLocalExecutionTimerStartedCommandAttributes().StartTimeOffset = durationpb.New(24 * time.Hour)
				return timer
			},
		},
	} {
		s.Run(tc.name, func(s *localExecutionSuite) {
			t := s.T()
			env, queue, execution, task := startLocalExecutionWorkflow(t)
			request := localExecutionCompletion(env, task, tc.command(queue))
			_, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
			require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
			require.ErrorContains(t, err, "invalid local execution command time")
			requireLocalExecutionRollback(t, env, execution)
		})
	}
}

func (s *localExecutionSuite) TestRejectsRetryBackoffWhenHistoryDeclinesAnotherAttempt() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t)
	schedule := scheduleActivityForLocalExecution(queue)
	attrs := schedule.GetLocalExecutionActivityScheduledCommandAttributes()
	attrs.GetActivity().RetryPolicy = &commonpb.RetryPolicy{MaximumAttempts: 1}
	attrs.Handoff = retryLocalExecutionHandoff(&commandpb.LocalExecutionActivityHandoff_RetryBackoff{
		LastAttempt: 1, FailureTimeOffset: durationpb.New(0),
		Failure: &failurepb.Failure{Message: "retry declared after the last attempt"},
	})
	request := localExecutionCompletion(env, task, schedule)
	resp, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.ErrorContains(t, err, "local Activity handoff does not allow another attempt")
	require.Nil(t, resp)
	requireLocalExecutionRollback(t, env, execution)
}

func requireLocalExecutionRollback(t *testing.T, env *testcore.TestEnv, execution *commonpb.WorkflowExecution) {
	t.Helper()
	types := localExecutionEventTypes(localExecutionHistory(t, env, execution))
	require.Contains(t, types, enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED)
	require.NotContains(t, types, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
	require.NotContains(t, types, enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
	require.NotContains(t, types, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED)
	require.NotContains(t, types, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED)
	require.NotContains(t, types, enumspb.EVENT_TYPE_TIMER_STARTED)
	desc, err := env.FrontendClient().DescribeWorkflowExecution(testcontext.For(t), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	require.Empty(t, desc.GetPendingActivities())
}

func (s *localExecutionSuite) TestAdoptsActivityTimeout() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t)
	schedule := scheduleRunningActivityForLocalExecution(queue, localExecutionAttempt(1))
	options := schedule.GetLocalExecutionActivityScheduledCommandAttributes().GetActivity()
	options.HeartbeatTimeout = nil
	options.RetryPolicy = &commonpb.RetryPolicy{MaximumAttempts: 1}
	options.StartToCloseTimeout = durationpb.New(20 * time.Millisecond)
	request := localExecutionCompletion(env, task, schedule)
	response, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.NoError(t, err)
	require.Len(t, response.GetAdoptedActivityTasks(), 1)

	// The mock worker never reports an outcome after handoff. The server must time out
	// the already-started attempt and deliver that result on the next Workflow Task.
	next, err := env.FrontendClient().PollWorkflowTaskQueue(testcontext.For(t), &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: queue, Identity: "mock-sdk",
	})
	require.NoError(t, err)
	require.NotEmpty(t, next.GetTaskToken())
	events := localExecutionHistory(t, env, execution)
	require.Equal(t, task.GetStartedTime().AsTime(), events[5].GetEventTime().AsTime())
	require.Equal(t, enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
		events[6].GetActivityTaskTimedOutEventAttributes().GetFailure().GetTimeoutFailureInfo().GetTimeoutType())
}

func (s *localExecutionSuite) TestAdoptsTimerDeadline() {
	t := s.T()
	env, queue, execution, task := startLocalExecutionWorkflow(t)
	duration := 20 * time.Millisecond
	_, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t),
		localExecutionCompletion(env, task, startLocalExecutionTimer(duration)),
	)
	require.NoError(t, err)
	next, err := env.FrontendClient().PollWorkflowTaskQueue(testcontext.For(t), &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: queue, Identity: "mock-sdk",
	})
	require.NoError(t, err)
	require.NotEmpty(t, next.GetTaskToken())
	events := localExecutionHistory(t, env, execution)
	started, fired := events[4], events[5]
	require.Equal(t, task.GetStartedTime().AsTime(), started.GetEventTime().AsTime())
	require.Equal(t, started.GetEventId(), fired.GetTimerFiredEventAttributes().GetStartedEventId())
	require.GreaterOrEqual(t, fired.GetEventTime().AsTime().Sub(started.GetEventTime().AsTime()), duration)
}

func (s *localExecutionSuite) TestRejectsCloseWithBufferedSignal() {
	t := s.T()
	env, _, execution, task := startLocalExecutionWorkflow(t)
	_, err := env.FrontendClient().SignalWorkflowExecution(testcontext.For(t), &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowExecution: execution, SignalName: "race", RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), localExecutionCompletion(env, task,
		startLocalExecutionTimer(time.Hour), completeLocalExecutionWorkflow(),
	))
	require.Error(t, err)
	types := localExecutionEventTypes(localExecutionHistory(t, env, execution))
	require.Contains(t, types, enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED)
	require.Contains(t, types, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
	require.NotContains(t, types, enumspb.EVENT_TYPE_TIMER_STARTED)
}

func (s *localExecutionSuite) TestAdvertisesOnEagerStart() {
	for _, tc := range []struct {
		name         string
		localEnabled bool
		options      []testcore.TestOption
		timeSkipping *commonpb.TimeSkippingConfig
		wantOffer    bool
	}{
		{name: "disabled by default"},
		{name: "enabled for the namespace", localEnabled: true, wantOffer: true},
		{
			name:         "standalone eager flag disabled",
			localEnabled: true,
			options:      []testcore.TestOption{testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerExecution, false)},
			wantOffer:    true,
		},
		{
			name:         "Matching grant required",
			localEnabled: true,
			options: []testcore.TestOption{
				testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerExecution, false),
				testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerDispatchCheck, true),
			},
		},
		{
			name: "time skipping enabled", localEnabled: true,
			options:      []testcore.TestOption{testcore.WithDynamicConfig(dynamicconfig.WorkflowTimeSkippingEnabled, true)},
			timeSkipping: &commonpb.TimeSkippingConfig{Enabled: true},
		},
	} {
		s.Run(tc.name, func(s *localExecutionSuite) {
			t := s.T()
			options := tc.options
			if tc.localEnabled {
				options = append(options, testcore.WithDynamicConfig(dynamicconfig.EnableLocalWorkflowExecution, true))
			}
			env := testcore.NewEnv(t, options...)
			task := startEagerLocalExecutionWorkflow(t, env, tc.timeSkipping)
			require.Equal(t, tc.wantOffer, task.GetLocalWorkflowExecution())
		})
	}
}

func (s *localExecutionSuite) TestRejectsMismatchedTimerCancellation() {
	plainCancel := &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_CANCEL_TIMER,
		Attributes: &commandpb.Command_CancelTimerCommandAttributes{
			CancelTimerCommandAttributes: &commandpb.CancelTimerCommandAttributes{TimerId: "timer"},
		},
	}
	for name, commands := range map[string][]*commandpb.Command{
		"ordinary cancellation of a locally started timer": {startLocalExecutionTimer(time.Hour), plainCancel},
		"local cancellation of an ordinary timer": {
			{
				CommandType: enumspb.COMMAND_TYPE_START_TIMER,
				Attributes: &commandpb.Command_StartTimerCommandAttributes{
					StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{TimerId: "timer", StartToFireTimeout: durationpb.New(time.Hour)},
				},
			},
			cancelLocalExecutionTimer(),
		},
	} {
		s.Run(name, func(s *localExecutionSuite) {
			t := s.T()
			env, _, execution, task := startLocalExecutionWorkflow(t)
			_, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), localExecutionCompletion(env, task, commands...))
			require.Error(t, err)
			var failedCause enumspb.WorkflowTaskFailedCause
			for _, event := range localExecutionHistory(t, env, execution) {
				if attrs := event.GetWorkflowTaskFailedEventAttributes(); attrs != nil {
					failedCause = attrs.GetCause()
				}
			}
			require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_LOCAL_EXECUTION_ATTRIBUTES, failedCause)
		})
	}
}

func (s *localExecutionSuite) TestOfferIsFixedAtTaskStart() {
	t := s.T()
	env, _, execution, offered := startLocalExecutionWorkflow(t, testcore.WithDedicatedCluster())
	require.True(t, offered.GetHistory().GetEvents()[2].GetWorkflowTaskStartedEventAttributes().GetLocalWorkflowExecution())

	env.OverrideDynamicConfig(dynamicconfig.EnableLocalWorkflowExecution, false)
	// Reload the in-flight task from persistence before completing it under the new config.
	env.CloseShard(env.NamespaceID().String(), execution.GetWorkflowId())
	request := localExecutionCompletion(env, offered, startLocalExecutionTimer(time.Hour), cancelLocalExecutionTimer())
	request.ForceCreateNewWorkflowTask = true
	request.ReturnNewWorkflowTask = true
	response, err := env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t), request)
	require.NoError(t, err)
	notOffered := response.GetWorkflowTask()
	require.NotEmpty(t, notOffered.GetTaskToken())
	require.False(t, notOffered.GetLocalWorkflowExecution())

	env.OverrideDynamicConfig(dynamicconfig.EnableLocalWorkflowExecution, true)
	require.True(t, startEagerLocalExecutionWorkflow(t, env, nil).GetLocalWorkflowExecution(),
		"the new setting must be in effect before completing the already-started task")
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(testcontext.For(t),
		localExecutionCompletion(env, notOffered, startLocalExecutionTimer(time.Hour), &commandpb.Command{}))
	require.ErrorContains(t, err, "local workflow execution is not enabled for this Workflow Task")
	events := localExecutionHistory(t, env, execution)
	require.Contains(t, localExecutionEventTypes(events), enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED)
}

func startEagerLocalExecutionWorkflow(t *testing.T, env *testcore.TestEnv, timeSkipping *commonpb.TimeSkippingConfig) *workflowservice.PollWorkflowTaskQueueResponse {
	t.Helper()
	id := uuid.NewString()
	response, err := env.FrontendClient().StartWorkflowExecution(testcontext.For(t), &workflowservice.StartWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: id, RequestId: id,
		WorkflowType:          &commonpb.WorkflowType{Name: "local-execution"},
		TaskQueue:             &taskqueuepb.TaskQueue{Name: id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		RequestEagerExecution: true,
		TimeSkippingConfig:    timeSkipping,
	})
	require.NoError(t, err)
	task := response.GetEagerWorkflowTask()
	require.NotEmpty(t, task.GetTaskToken())
	return task
}

func startLocalExecutionWorkflow(t *testing.T, options ...testcore.TestOption) (*testcore.TestEnv, *taskqueuepb.TaskQueue, *commonpb.WorkflowExecution, *workflowservice.PollWorkflowTaskQueueResponse) {
	t.Helper()
	env := testcore.NewEnv(t, append([]testcore.TestOption{testcore.WithDynamicConfig(dynamicconfig.EnableLocalWorkflowExecution, true)}, options...)...)
	id := uuid.NewString()
	queue := &taskqueuepb.TaskQueue{Name: id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	client := env.FrontendClient()
	workflow, err := client.StartWorkflowExecution(testcontext.For(t), &workflowservice.StartWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: id, TaskQueue: queue,
		WorkflowType: &commonpb.WorkflowType{Name: "local-execution"}, RequestId: id,
	})
	require.NoError(t, err)
	task, err := client.PollWorkflowTaskQueue(testcontext.For(t), &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: queue, Identity: "mock-sdk",
	})
	require.NoError(t, err)
	require.NotEmpty(t, task.GetTaskToken())
	require.True(t, task.GetLocalWorkflowExecution())
	return env, queue, &commonpb.WorkflowExecution{WorkflowId: id, RunId: workflow.GetRunId()}, task
}

func localExecutionHistory(t *testing.T, env *testcore.TestEnv, execution *commonpb.WorkflowExecution) []*historypb.HistoryEvent {
	t.Helper()
	request := &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	}
	var events []*historypb.HistoryEvent
	for {
		history, err := env.FrontendClient().GetWorkflowExecutionHistory(testcontext.For(t), request)
		require.NoError(t, err)
		events = append(events, history.GetHistory().GetEvents()...)
		request.NextPageToken = history.GetNextPageToken()
		if len(request.NextPageToken) == 0 {
			return events
		}
	}
}

func localExecutionEventTypes(events []*historypb.HistoryEvent) []enumspb.EventType {
	types := make([]enumspb.EventType, 0, len(events))
	for _, event := range events {
		types = append(types, event.GetEventType())
	}
	return types
}

func localExecutionCompletion(env *testcore.TestEnv, task *workflowservice.PollWorkflowTaskQueueResponse, cmds ...*commandpb.Command) *workflowservice.RespondWorkflowTaskCompletedRequest {
	return &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace().String(), Identity: "mock-sdk", TaskToken: task.GetTaskToken(), Commands: cmds,
	}
}

func scheduleActivityForLocalExecution(queue *taskqueuepb.TaskQueue) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_LOCAL_EXECUTION_ACTIVITY_SCHEDULED,
		Attributes: &commandpb.Command_LocalExecutionActivityScheduledCommandAttributes{
			LocalExecutionActivityScheduledCommandAttributes: &commandpb.LocalExecutionActivityScheduledCommandAttributes{
				ScheduleTimeOffset: durationpb.New(0),
				Activity: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId: "activity", ActivityType: &commonpb.ActivityType{Name: "read"}, TaskQueue: queue,
					StartToCloseTimeout: durationpb.New(time.Minute), HeartbeatTimeout: durationpb.New(time.Second * 20),
				},
			},
		},
	}
}

func completeActivityForLocalExecution(activityID string, result *commonpb.Payloads) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_LOCAL_EXECUTION_ACTIVITY_RESOLVED, ActivationIndex: proto.Int32(0),
		Attributes: &commandpb.Command_LocalExecutionActivityResolvedCommandAttributes{
			LocalExecutionActivityResolvedCommandAttributes: &commandpb.LocalExecutionActivityResolvedCommandAttributes{
				ActivityId: activityID, LastAttempt: localExecutionAttempt(1), ResolutionTimeOffset: durationpb.New(0),
				Outcome: &commandpb.LocalExecutionActivityResolvedCommandAttributes_Completed_{
					Completed: &commandpb.LocalExecutionActivityResolvedCommandAttributes_Completed{Result: result},
				},
			},
		},
	}
}

func failActivityForLocalExecution(resolved *commandpb.LocalExecutionActivityResolvedCommandAttributes) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_LOCAL_EXECUTION_ACTIVITY_RESOLVED,
		Attributes: &commandpb.Command_LocalExecutionActivityResolvedCommandAttributes{
			LocalExecutionActivityResolvedCommandAttributes: resolved,
		},
	}
}

func failedLocalExecutionOutcome(
	failure *failurepb.Failure, retryState enumspb.RetryState,
) *commandpb.LocalExecutionActivityResolvedCommandAttributes_Failed_ {
	return &commandpb.LocalExecutionActivityResolvedCommandAttributes_Failed_{
		Failed: &commandpb.LocalExecutionActivityResolvedCommandAttributes_Failed{Failure: failure, RetryState: retryState},
	}
}

func localExecutionAttempt(attempt int32) *commandpb.LocalExecutionActivityAttempt {
	return &commandpb.LocalExecutionActivityAttempt{Attempt: attempt, StartTimeOffset: durationpb.New(0)}
}

func scheduleRunningActivityForLocalExecution(queue *taskqueuepb.TaskQueue, attempt *commandpb.LocalExecutionActivityAttempt) *commandpb.Command {
	schedule := scheduleActivityForLocalExecution(queue)
	schedule.GetLocalExecutionActivityScheduledCommandAttributes().Handoff = runningLocalExecutionHandoff(attempt)
	return schedule
}

func runningLocalExecutionHandoff(attempt *commandpb.LocalExecutionActivityAttempt) *commandpb.LocalExecutionActivityHandoff {
	return &commandpb.LocalExecutionActivityHandoff{
		State: &commandpb.LocalExecutionActivityHandoff_Running{Running: attempt},
	}
}

func retryLocalExecutionHandoff(backoff *commandpb.LocalExecutionActivityHandoff_RetryBackoff) *commandpb.LocalExecutionActivityHandoff {
	return &commandpb.LocalExecutionActivityHandoff{
		State: &commandpb.LocalExecutionActivityHandoff_RetryBackoff_{RetryBackoff: backoff},
	}
}

func startLocalExecutionTimer(duration time.Duration) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_LOCAL_EXECUTION_TIMER_STARTED,
		Attributes: &commandpb.Command_LocalExecutionTimerStartedCommandAttributes{
			LocalExecutionTimerStartedCommandAttributes: &commandpb.LocalExecutionTimerStartedCommandAttributes{
				Timer:           &commandpb.StartTimerCommandAttributes{TimerId: "timer", StartToFireTimeout: durationpb.New(duration)},
				StartTimeOffset: durationpb.New(0),
			},
		},
	}
}

func cancelLocalExecutionTimer() *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_LOCAL_EXECUTION_TIMER_CANCELED,
		Attributes: &commandpb.Command_LocalExecutionTimerCanceledCommandAttributes{
			LocalExecutionTimerCanceledCommandAttributes: &commandpb.LocalExecutionTimerCanceledCommandAttributes{TimerId: "timer"},
		},
	}
}

func requestLocalExecutionActivityCancellation(activityID string) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_LOCAL_EXECUTION_ACTIVITY,
		Attributes: &commandpb.Command_RequestCancelLocalExecutionActivityCommandAttributes{
			RequestCancelLocalExecutionActivityCommandAttributes: &commandpb.RequestCancelLocalExecutionActivityCommandAttributes{
				ActivityId: activityID,
			},
		},
	}
}

func completeLocalExecutionWorkflow() *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
		},
	}
}
