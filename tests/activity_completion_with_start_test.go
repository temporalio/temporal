package tests

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/testx/testcontext"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type activityCompletionWithStartSuite struct {
	parallelsuite.Suite[*activityCompletionWithStartSuite]
}

func TestActivityCompletionWithStart(t *testing.T) {
	parallelsuite.Run(t, &activityCompletionWithStartSuite{})
}

func (s *activityCompletionWithStartSuite) TestContinuation() {
	for _, tc := range []struct {
		name          string
		polled, stale bool
	}{
		{name: "commit and eagerly dispatch"},
		{name: "continue a normally dispatched Activity", polled: true},
		{name: "fall back after a signal", stale: true},
	} {
		s.Run(tc.name, func(s *activityCompletionWithStartSuite) {
			t := s.T()
			env, queue, execution, task := startLocalExecutionWorkflow(t,
				testcore.WithDynamicConfig(dynamicconfig.EnableActivityCompletionWithStart, true),
			)
			client, ctx := env.FrontendClient(), testcontext.For(t)
			ns, identity := env.Namespace().String(), "mock-sdk"
			eager := func(id string) *commandpb.Command {
				return &commandpb.Command{
					CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
					Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
						ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
							ActivityId:            id,
							ActivityType:          &commonpb.ActivityType{Name: "activity"},
							TaskQueue:             queue,
							StartToCloseTimeout:   durationpb.New(time.Minute),
							RequestEagerExecution: true,
						},
					},
				}
			}

			// The first Workflow Task commits a Local Execution result and issues an ordinary eager Activity.
			req := localExecutionCompletion(env, task,
				startLocalExecutionTimer(time.Nanosecond),
				&commandpb.Command{
					CommandType:                   enumspb.COMMAND_TYPE_LOCAL_EXECUTION_TIMER_FIRED,
					LocalExecutionActivationIndex: 1,
					Attributes: &commandpb.Command_LocalExecutionTimerFiredCommandAttributes{
						LocalExecutionTimerFiredCommandAttributes: &commandpb.LocalExecutionTimerFiredCommandAttributes{
							TimerId: "timer", FireTimeOffset: durationpb.New(time.Nanosecond),
						},
					},
				},
				eager("first"),
			)
			req.SdkMetadata = &sdkpb.WorkflowTaskCompletedMetadata{
				LocalExecutionActivations: []*sdkpb.WorkflowTaskCompletedMetadata_LocalExecutionActivation{
					{WorkflowTime: timestamppb.New(task.GetStartedTime().AsTime().Add(time.Nanosecond))},
				},
			}
			req.StickyAttributes = &taskqueuepb.StickyExecutionAttributes{
				WorkerTaskQueue: &taskqueuepb.TaskQueue{
					Name: queue.GetName() + "-sticky", Kind: enumspb.TASK_QUEUE_KIND_STICKY, NormalName: queue.GetName(),
				},
				ScheduleToStartTimeout: durationpb.New(time.Second),
			}
			req.Capabilities = &workflowservice.RespondWorkflowTaskCompletedRequest_Capabilities{ActivityCompletionWithStart: true}
			if tc.polled {
				attrs := req.GetCommands()[2].GetScheduleActivityTaskCommandAttributes()
				attrs.RequestEagerExecution = false
				attrs.Priority = &commonpb.Priority{PriorityKey: 2, FairnessKey: "tenant"}
			}
			first, err := client.RespondWorkflowTaskCompleted(ctx, req)
			require.NoError(t, err)
			var activity *workflowservice.PollActivityTaskQueueResponse
			if tc.polled {
				require.Empty(t, first.GetActivityTasks())
				activity, err = client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
					Namespace: ns, Identity: identity, TaskQueue: queue,
					WorkflowContinuationTaskQueue: req.GetStickyAttributes().GetWorkerTaskQueue().GetName(),
				})
				require.NoError(t, err)
				require.EqualValues(t, 2, activity.GetPriority().GetPriorityKey())
				require.Equal(t, "tenant", activity.GetPriority().GetFairnessKey())
			} else {
				require.Len(t, first.GetActivityTasks(), 1)
				activity = first.GetActivityTasks()[0]
			}

			continuation := func(activity *workflowservice.PollActivityTaskQueueResponse, cmd *commandpb.Command) *workflowservice.RespondActivityTaskCompletedWithStartRequest {
				offer := activity.GetWorkflowContinuation()
				require.NotNil(t, offer)
				return &workflowservice.RespondActivityTaskCompletedWithStartRequest{
					Namespace:                          ns,
					Identity:                           identity,
					ResourceId:                         execution.GetWorkflowId(),
					TaskToken:                          activity.GetTaskToken(),
					Result:                             payloads.EncodeString(activity.GetActivityId()),
					PreviousWorkflowTaskStartedEventId: offer.GetPreviousWorkflowTaskStartedEventId(),
					ExpectedNextEventId:                offer.GetExpectedNextEventId(),
					HistoryVersion:                     offer.GetHistoryVersion(),
					HistorySizeBytes:                   offer.GetHistorySizeBytes(),
					WorkflowTime:                       timestamppb.Now(),
					Commands:                           []*commandpb.Command{cmd},
				}
			}
			complete := continuation(activity, eager("second"))
			if tc.stale {
				_, err := client.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
					Namespace: ns, WorkflowExecution: execution, SignalName: "race", RequestId: uuid.NewString(),
				})
				require.NoError(t, err)
				_, err = client.RespondActivityTaskCompletedWithStart(ctx, complete)
				require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
				before := localExecutionEventTypes(localExecutionHistory(t, env, execution))
				require.NotContains(t, before, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED)
				_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
					Namespace: ns, Identity: identity, ResourceId: execution.GetWorkflowId(),
					TaskToken: activity.GetTaskToken(), Result: complete.GetResult(),
				})
				require.NoError(t, err)
				var scheduled []string
				for _, e := range localExecutionHistory(t, env, execution) {
					if s := e.GetActivityTaskScheduledEventAttributes(); s != nil {
						scheduled = append(scheduled, s.GetActivityId())
					}
				}
				require.Equal(t, []string{"first"}, scheduled)
				return
			}

			second, err := client.RespondActivityTaskCompletedWithStart(ctx, complete)
			require.NoError(t, err)
			require.Len(t, second.GetActivityTasks(), 1)
			finish := continuation(second.GetActivityTasks()[0], completeLocalExecutionWorkflow())
			_, err = client.RespondActivityTaskCompletedWithStart(ctx, finish)
			require.NoError(t, err)
			_, err = client.RespondActivityTaskCompletedWithStart(ctx, complete)
			require.ErrorAs(t, err, new(*serviceerror.NotFound))
			require.Equal(t, []enumspb.EventType{
				enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
				enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
				enumspb.EVENT_TYPE_TIMER_STARTED, enumspb.EVENT_TYPE_TIMER_FIRED,
				enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
				enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
				enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
				enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
				enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
			}, localExecutionEventTypes(localExecutionHistory(t, env, execution)))
		})
	}
}
