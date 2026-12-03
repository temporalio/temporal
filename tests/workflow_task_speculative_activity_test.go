package tests

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/historyrequire"
	"go.temporal.io/server/common/testing/taskpoller"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestParallelSpeculativeActivities(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		pending     int
		wantHistory string
	}{
		{
			name: "all complete in the workflow task",
			wantHistory: `
  1 WorkflowExecutionStarted
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 ActivityTaskScheduled {"ActivityId":"activity-1","WorkflowTaskCompletedEventId":16}
  5 ActivityTaskScheduled {"ActivityId":"activity-2","WorkflowTaskCompletedEventId":16}
  6 ActivityTaskScheduled {"ActivityId":"activity-3","WorkflowTaskCompletedEventId":16}
  7 ActivityTaskScheduled {"ActivityId":"activity-4","WorkflowTaskCompletedEventId":16}
  8 ActivityTaskStarted {"ScheduledEventId":4}
  9 ActivityTaskStarted {"ScheduledEventId":5}
 10 ActivityTaskStarted {"ScheduledEventId":6}
 11 ActivityTaskStarted {"ScheduledEventId":7}
 12 ActivityTaskCompleted {"ScheduledEventId":7,"StartedEventId":11}
 13 ActivityTaskCompleted {"ScheduledEventId":6,"StartedEventId":10}
 14 ActivityTaskCompleted {"ScheduledEventId":5,"StartedEventId":9}
 15 ActivityTaskCompleted {"ScheduledEventId":4,"StartedEventId":8}
 16 WorkflowTaskCompleted
 17 WorkflowExecutionCompleted`,
		},
		{
			name:    "some complete in the workflow task and some are handed off",
			pending: 2,
			wantHistory: `
  1 WorkflowExecutionStarted
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 ActivityTaskScheduled {"ActivityId":"activity-1","WorkflowTaskCompletedEventId":12}
  5 ActivityTaskScheduled {"ActivityId":"activity-2","WorkflowTaskCompletedEventId":12}
  6 ActivityTaskScheduled {"ActivityId":"activity-3","WorkflowTaskCompletedEventId":12}
  7 ActivityTaskScheduled {"ActivityId":"activity-4","WorkflowTaskCompletedEventId":12}
  8 ActivityTaskStarted {"ScheduledEventId":6}
  9 ActivityTaskStarted {"ScheduledEventId":7}
 10 ActivityTaskCompleted {"ScheduledEventId":7,"StartedEventId":9}
 11 ActivityTaskCompleted {"ScheduledEventId":6,"StartedEventId":8}
 12 WorkflowTaskCompleted
 13 WorkflowTaskScheduled
 14 ActivityTaskStarted {"ScheduledEventId":5,"Attempt":1}
 15 ActivityTaskCompleted {"ScheduledEventId":5,"StartedEventId":14}
 16 ActivityTaskStarted {"ScheduledEventId":4,"Attempt":1}
 17 ActivityTaskCompleted {"ScheduledEventId":4,"StartedEventId":16}
 18 WorkflowTaskStarted
 19 WorkflowTaskCompleted
 20 WorkflowExecutionCompleted`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := testcore.NewEnv(t)
			tv := env.Tv()
			client := env.FrontendClient()
			ctx := env.Context()
			start, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
				Namespace:           env.Namespace().String(),
				WorkflowId:          tv.WorkflowID(),
				WorkflowType:        tv.WorkflowType(),
				TaskQueue:           tv.TaskQueue(),
				RequestId:           tv.RequestID(),
				WorkflowTaskTimeout: durationpb.New(10 * time.Second),
			})
			require.NoError(t, err)
			execution := tv.WithRunID(start.GetRunId()).WorkflowExecution()

			// Drive the ordered completion protocol directly. Every Activity is scheduled and
			// started before any complete. Running attempts are represented only by handoffs.
			var stream []*workflowservice.WorkflowTaskCommandOrEvent
			command := func(cmd *commandpb.Command, elapsed time.Duration) {
				stream = append(stream, &workflowservice.WorkflowTaskCommandOrEvent{
					Value:                    &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: cmd},
					ElapsedSinceTaskDelivery: durationpb.New(elapsed),
				})
			}
			event := func(e *historypb.HistoryEvent, elapsed time.Duration) int64 {
				e.EventId = int64(len(stream) + 1)
				stream = append(stream, &workflowservice.WorkflowTaskCommandOrEvent{
					Value:                    &workflowservice.WorkflowTaskCommandOrEvent_Event{Event: e},
					ElapsedSinceTaskDelivery: durationpb.New(elapsed),
				})
				return e.GetEventId()
			}
			const count = 4
			for i := 1; i <= count; i++ {
				command(&commandpb.Command{
					CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
					Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
						ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
							ActivityId: fmt.Sprintf("activity-%d", i), ActivityType: tv.ActivityType(),
							TaskQueue: tv.TaskQueue(), StartToCloseTimeout: durationpb.New(time.Minute),
						},
					},
				}, 0)
			}
			var started [count + 1]int64
			for i := tc.pending + 1; i <= count; i++ {
				started[i] = event(&historypb.HistoryEvent{
					EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
					Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{
						ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: int64(i), Attempt: 1},
					},
				}, 0)
			}
			for i := count; i > tc.pending; i-- {
				event(&historypb.HistoryEvent{
					EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
					Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{
						ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{
							ScheduledEventId: int64(i), StartedEventId: started[i], Result: payloads.EncodeString(fmt.Sprintf("result-%d", i)),
						},
					},
				}, time.Duration(count-i+1)*time.Millisecond)
			}
			elapsed := time.Duration(count-tc.pending) * time.Millisecond
			completeWorkflow := &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
				},
			}
			var pending []*workflowservice.PendingActivityHandoff
			for i := 1; i <= tc.pending; i++ {
				pending = append(pending, &workflowservice.PendingActivityHandoff{
					ScheduledCommandPosition: int64(i), Attempt: 1, RunningLocally: true, StartedOffset: durationpb.New(0),
				})
			}
			if tc.pending == 0 {
				command(completeWorkflow, elapsed)
			}
			response, err := env.TaskPoller().PollAndHandleWorkflowTask(tv,
				func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					return &workflowservice.RespondWorkflowTaskCompletedRequest{
						WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
						ElapsedSinceTaskDeliveryAtSend: durationpb.New(elapsed),
						CommandsAndEvents:              stream,
						PendingActivities:              pending,
					}, nil
				})
			require.NoError(t, err)
			require.Len(t, response.GetActivityTasks(), tc.pending)
			if tc.pending > 0 {
				tokens := make(map[string][]byte, tc.pending)
				for _, activity := range response.GetActivityTasks() {
					tokens[activity.GetActivityId()] = activity.GetTaskToken()
				}
				for i := tc.pending; i > 0; i-- {
					token := tokens[fmt.Sprintf("activity-%d", i)]
					require.NotEmpty(t, token)
					_, err := client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
						Namespace: env.Namespace().String(), TaskToken: token, Identity: tv.WorkerIdentity(),
						Result: payloads.EncodeString(fmt.Sprintf("result-%d", i)),
					})
					require.NoError(t, err)
				}
				_, err := env.TaskPoller().PollAndHandleWorkflowTask(tv,
					func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
						return &workflowservice.RespondWorkflowTaskCompletedRequest{
							WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
							ElapsedSinceTaskDeliveryAtSend: durationpb.New(0),
							CommandsAndEvents: []*workflowservice.WorkflowTaskCommandOrEvent{{
								Value:                    &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: completeWorkflow},
								ElapsedSinceTaskDelivery: durationpb.New(0),
							}},
						}, nil
					})
				require.NoError(t, err)
			}
			resp, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace().String(), Execution: execution,
			})
			require.NoError(t, err)
			historyrequire.New(t).EqualHistoryEvents(tc.wantHistory, resp.GetHistory().GetEvents())
		})
	}
}

func TestSpeculativeActivityIDReuseDispatchesRegularActivity(t *testing.T) {
	t.Parallel()
	env := testcore.NewEnv(t)
	tv := env.Tv()
	client := env.FrontendClient()
	ctx := env.Context()
	start, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace:    env.Namespace().String(),
		WorkflowId:   tv.WorkflowID(),
		WorkflowType: tv.WorkflowType(),
		TaskQueue:    tv.TaskQueue(),
		RequestId:    tv.RequestID(),
	})
	require.NoError(t, err)

	schedule := func(elapsed time.Duration) *workflowservice.WorkflowTaskCommandOrEvent {
		return &workflowservice.WorkflowTaskCommandOrEvent{
			ElapsedSinceTaskDelivery: durationpb.New(elapsed),
			Value: &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
					ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId: tv.ActivityID(), ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
						StartToCloseTimeout: durationpb.New(time.Minute),
					},
				},
			}},
		}
	}
	poller := env.TaskPoller()
	_, err = poller.PollAndHandleWorkflowTask(tv,
		func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
			return &workflowservice.RespondWorkflowTaskCompletedRequest{
				WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
				ElapsedSinceTaskDeliveryAtSend: durationpb.New(time.Millisecond),
				CommandsAndEvents: []*workflowservice.WorkflowTaskCommandOrEvent{
					schedule(0),
					{
						ElapsedSinceTaskDelivery: durationpb.New(0),
						Value: &workflowservice.WorkflowTaskCommandOrEvent_Event{Event: &historypb.HistoryEvent{
							EventId: 2, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
							Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{
								ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: 1, Attempt: 1},
							},
						}},
					},
					{
						ElapsedSinceTaskDelivery: durationpb.New(time.Millisecond),
						Value: &workflowservice.WorkflowTaskCommandOrEvent_Event{Event: &historypb.HistoryEvent{
							EventId: 3, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
							Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{
								ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{ScheduledEventId: 1, StartedEventId: 2},
							},
						}},
					},
					schedule(time.Millisecond),
				},
			}, nil
		})
	require.NoError(t, err)
	_, err = poller.PollAndHandleActivityTask(tv, taskpoller.CompleteActivityTask(tv))
	require.NoError(t, err)

	resp, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: env.Namespace().String(), Execution: tv.WithRunID(start.GetRunId()).WorkflowExecution(),
	})
	require.NoError(t, err)
	historyrequire.New(t).ContainsHistoryEvents(`
 4 ActivityTaskScheduled
 5 ActivityTaskStarted {"ScheduledEventId":4}
 6 ActivityTaskCompleted {"ScheduledEventId":4,"StartedEventId":5}
 7 WorkflowTaskCompleted
 8 ActivityTaskScheduled
 9 ActivityTaskStarted {"ScheduledEventId":8}
10 ActivityTaskCompleted {"ScheduledEventId":8,"StartedEventId":9}`, resp.GetHistory().GetEvents())
}
