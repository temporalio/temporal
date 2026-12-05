package tests

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/historyrequire"
	"go.temporal.io/server/common/testing/taskpoller"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestDeferredCancellationWithBufferedResult(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		activity bool
	}{
		{name: "timer fired"},
		{name: "activity completed", activity: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := testcore.NewEnv(t)
			tv, ctx, client := env.Tv(), env.Context(), env.FrontendClient()
			ns := env.Namespace().String()
			start, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
				Namespace: ns, WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(),
				TaskQueue: tv.TaskQueue(), RequestId: tv.RequestID(),
				WorkflowTaskTimeout: durationpb.New(30 * time.Second),
			})
			require.NoError(t, err)
			tv = tv.WithRunID(start.GetRunId())
			capture := env.StartNamespaceMetricCapture()
			scheduleActivity := func(id string) *commandpb.Command {
				return &commandpb.Command{
					CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
					Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
						ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
							ActivityId: id, ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
							StartToCloseTimeout: durationpb.New(time.Minute),
						},
					},
				}
			}
			prior := &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_START_TIMER,
				Attributes: &commandpb.Command_StartTimerCommandAttributes{
					StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
						TimerId: "prior", StartToFireTimeout: durationpb.New(time.Second),
					},
				},
			}
			if tc.activity {
				prior = scheduleActivity("prior")
			}
			command := func(cmd *commandpb.Command) *workflowservice.WorkflowTaskCommandOrEvent {
				return &workflowservice.WorkflowTaskCommandOrEvent{
					Value:                    &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: cmd},
					ElapsedSinceTaskDelivery: durationpb.New(0),
				}
			}
			response, err := env.TaskPoller().PollAndHandleWorkflowTask(tv,
				func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					return &workflowservice.RespondWorkflowTaskCompletedRequest{
						WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
						ElapsedSinceTaskDeliveryAtSend: durationpb.New(0),
						CommandsAndEvents:              []*workflowservice.WorkflowTaskCommandOrEvent{command(prior)},
						ReturnNewWorkflowTask:          true,
						ForceCreateNewWorkflowTask:     true,
					}, nil
				})
			require.NoError(t, err)
			task := response.GetWorkflowTask()
			require.NotEmpty(t, task.GetTaskToken())

			cancel := &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_CANCEL_TIMER,
				Attributes: &commandpb.Command_CancelTimerCommandAttributes{
					CancelTimerCommandAttributes: &commandpb.CancelTimerCommandAttributes{TimerId: "prior"},
				},
			}
			var priorScheduleID int64
			if tc.activity {
				history := env.RequireHistoryWithT(t, tv.WorkflowExecution())
				priorScheduleID = historyrequire.New(t).RequireHistoryEvent(history, enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED).GetEventId()
				activity, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
					Namespace: ns, TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
				})
				require.NoError(t, err)
				require.NotEmpty(t, activity.GetTaskToken())
				_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
					Namespace: ns, TaskToken: activity.GetTaskToken(),
				})
				require.NoError(t, err)
				cancel = &commandpb.Command{
					CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
					Attributes: &commandpb.Command_RequestCancelActivityTaskCommandAttributes{
						RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{
							ScheduledEventId: priorScheduleID,
						},
					},
				}
			} else {
				await.Require(ctx, t, func(t *await.T) {
					for _, recorded := range capture.Metric(metrics.WorkflowHeartbeatNotificationBufferedInput.Name()) {
						if recorded.Tags["event_type"] == "TimerFired" {
							return
						}
					}
					require.Fail(t, "Timer fire has not been buffered")
				}, 10*time.Second, 20*time.Millisecond)
			}

			event := func(e *historypb.HistoryEvent) *workflowservice.WorkflowTaskCommandOrEvent {
				return &workflowservice.WorkflowTaskCommandOrEvent{
					Value:                    &workflowservice.WorkflowTaskCommandOrEvent_Event{Event: e},
					ElapsedSinceTaskDelivery: durationpb.New(0),
				}
			}
			deferred := command(cancel)
			deferred.DeferredCancellation = true
			items := []*workflowservice.WorkflowTaskCommandOrEvent{
				deferred,
				command(scheduleActivity("speculative")),
				event(&historypb.HistoryEvent{
					EventId: 3, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
					Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{
						ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: 2, Attempt: 1},
					},
				}),
				event(&historypb.HistoryEvent{
					EventId: 4, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
					Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{
						ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{ScheduledEventId: 2, StartedEventId: 3},
					},
				}),
			}
			_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: ns, TaskToken: task.GetTaskToken(), Identity: tv.WorkerIdentity(),
				WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
				ElapsedSinceTaskDeliveryAtSend: durationpb.New(0), CommandsAndEvents: items,
			})
			require.NoError(t, err)
			history := env.RequireHistoryWithT(t, tv.WorkflowExecution())
			first := int(task.GetStartedEventId())
			require.GreaterOrEqual(t, len(history), first+5)
			prefix := history[first : first+5]
			require.Equal(t, "speculative", prefix[1].GetActivityTaskScheduledEventAttributes().GetActivityId())
			require.Equal(t, prefix[1].GetEventId(), prefix[2].GetActivityTaskStartedEventAttributes().GetScheduledEventId())
			require.Equal(t, prefix[2].GetEventId(), prefix[3].GetActivityTaskCompletedEventAttributes().GetStartedEventId())
			require.Equal(t, task.GetStartedEventId(), prefix[4].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId())
			if tc.activity {
				attrs := prefix[0].GetActivityTaskCancelRequestedEventAttributes()
				require.Equal(t, priorScheduleID, attrs.GetScheduledEventId())
				require.Equal(t, prefix[4].GetEventId(), attrs.GetWorkflowTaskCompletedEventId())
				require.True(t, slices.ContainsFunc(history[first+5:], func(event *historypb.HistoryEvent) bool {
					return event.GetActivityTaskCompletedEventAttributes().GetScheduledEventId() == priorScheduleID
				}))
			} else {
				attrs := prefix[0].GetTimerCanceledEventAttributes()
				require.Equal(t, "prior", attrs.GetTimerId())
				require.Equal(t, prefix[4].GetEventId(), attrs.GetWorkflowTaskCompletedEventId())
				require.False(t, slices.ContainsFunc(history, func(event *historypb.HistoryEvent) bool {
					return event.GetEventType() == enumspb.EVENT_TYPE_TIMER_FIRED
				}))
			}
		})
	}
}

func TestParallelSpeculativeActivities(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		pending     int
		close       bool
		wantHistory string
	}{
		{
			name:  "all complete in the workflow task",
			close: true,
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
		{
			name:    "workflow closes without handing off unfinished activities",
			pending: 2,
			close:   true,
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
 13 WorkflowExecutionCompleted`,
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
			if tc.close {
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
			if tc.close {
				require.Empty(t, response.GetActivityTasks())
			} else {
				require.Len(t, response.GetActivityTasks(), tc.pending)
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

func TestOrderedWorkflowTaskHandsPendingTimerToServer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		markerName  string
		wantHistory string
	}{
		{
			name: "leading timer",
			wantHistory: `
4 TimerStarted {"WorkflowTaskCompletedEventId":5}
5 WorkflowTaskCompleted
6 TimerFired {"StartedEventId":4}`,
		},
		{
			name:       "timer after ordinary command",
			markerName: "before-timer",
			wantHistory: `
4 WorkflowTaskCompleted
5 MarkerRecorded
6 TimerStarted {"WorkflowTaskCompletedEventId":4}
7 TimerFired {"StartedEventId":6}`,
		},
		{
			name:       "timer after patch marker",
			markerName: "core_patch",
			wantHistory: `
4 MarkerRecorded {"WorkflowTaskCompletedEventId":6}
5 TimerStarted {"WorkflowTaskCompletedEventId":6}
6 WorkflowTaskCompleted
7 TimerFired {"StartedEventId":5}`,
		},
		{
			name:       "timer after local activity marker",
			markerName: "core_local_activity",
			wantHistory: `
4 MarkerRecorded {"WorkflowTaskCompletedEventId":6}
5 TimerStarted {"WorkflowTaskCompletedEventId":6}
6 WorkflowTaskCompleted
7 TimerFired {"StartedEventId":5}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := testcore.NewEnv(t)
			tv := env.Tv()
			ctx, client := env.Context(), env.FrontendClient()
			_, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(),
				TaskQueue: tv.TaskQueue(), RequestId: tv.RequestID(),
			})
			require.NoError(t, err)

			wrap := func(command *commandpb.Command) *workflowservice.WorkflowTaskCommandOrEvent {
				return &workflowservice.WorkflowTaskCommandOrEvent{
					Value:                    &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: command},
					ElapsedSinceTaskDelivery: durationpb.New(0),
				}
			}
			var stream []*workflowservice.WorkflowTaskCommandOrEvent
			if tc.markerName != "" {
				stream = append(stream, wrap(&commandpb.Command{
					CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER,
					Attributes: &commandpb.Command_RecordMarkerCommandAttributes{
						RecordMarkerCommandAttributes: &commandpb.RecordMarkerCommandAttributes{MarkerName: tc.markerName},
					},
				}))
			}
			stream = append(stream, wrap(&commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_START_TIMER,
				Attributes: &commandpb.Command_StartTimerCommandAttributes{
					StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
						TimerId: "timer", StartToFireTimeout: durationpb.New(time.Millisecond),
					},
				},
			}))
			poller := env.TaskPoller()
			_, err = poller.PollAndHandleWorkflowTask(tv,
				func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					return &workflowservice.RespondWorkflowTaskCompletedRequest{
						WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
						ElapsedSinceTaskDeliveryAtSend: durationpb.New(0),
						CommandsAndEvents:              stream,
					}, nil
				})
			require.NoError(t, err)
			_, err = poller.PollAndHandleWorkflowTask(tv,
				func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					historyrequire.New(t).ContainsHistoryEvents(tc.wantHistory, task.GetHistory().GetEvents())
					return &workflowservice.RespondWorkflowTaskCompletedRequest{
						WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
						ElapsedSinceTaskDeliveryAtSend: durationpb.New(0),
					}, nil
				})
			require.NoError(t, err)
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

func TestCancelSpeculativeActivityAfterWinnerCompletes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		outcome     enumspb.EventType
		wantHistory string
	}{
		{
			name:    "loser acknowledges cancellation in the same task",
			outcome: enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
			wantHistory: `
  4 ActivityTaskScheduled
  5 ActivityTaskScheduled
  6 ActivityTaskStarted {"ScheduledEventId":4}
  7 ActivityTaskStarted {"ScheduledEventId":5}
  8 ActivityTaskCompleted {"ScheduledEventId":4,"StartedEventId":6}
  9 ActivityTaskCancelRequested {"ScheduledEventId":5,"WorkflowTaskCompletedEventId":11}
 10 ActivityTaskCanceled {"ScheduledEventId":5,"StartedEventId":7,"LatestCancelRequestedEventId":9}
 11 WorkflowTaskCompleted
 12 WorkflowTaskScheduled`,
		},
		{
			name:    "loser completes before acknowledging cancellation",
			outcome: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
			wantHistory: `
  4 ActivityTaskScheduled
  5 ActivityTaskScheduled
  6 ActivityTaskStarted {"ScheduledEventId":4}
  7 ActivityTaskStarted {"ScheduledEventId":5}
  8 ActivityTaskCompleted {"ScheduledEventId":4,"StartedEventId":6}
  9 ActivityTaskCancelRequested {"ScheduledEventId":5,"WorkflowTaskCompletedEventId":11}
 10 ActivityTaskCompleted {"ScheduledEventId":5,"StartedEventId":7}
 11 WorkflowTaskCompleted
 12 WorkflowTaskScheduled`,
		},
		{
			name: "running loser hands off with cancellation pending",
			wantHistory: `
  4 ActivityTaskScheduled
  5 ActivityTaskScheduled
  6 ActivityTaskStarted {"ScheduledEventId":4}
  7 ActivityTaskCompleted {"ScheduledEventId":4,"StartedEventId":6}
  8 ActivityTaskCancelRequested {"ScheduledEventId":5,"WorkflowTaskCompletedEventId":9}
  9 WorkflowTaskCompleted
 10 ActivityTaskStarted {"ScheduledEventId":5,"Attempt":1}
 11 ActivityTaskCanceled {"ScheduledEventId":5,"StartedEventId":10,"LatestCancelRequestedEventId":8}
 12 WorkflowTaskScheduled`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := testcore.NewEnv(t)
			tv := env.Tv()
			ctx, client, namespace := env.Context(), env.FrontendClient(), env.Namespace().String()
			start, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
				Namespace: namespace, WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(),
				TaskQueue: tv.TaskQueue(), RequestId: tv.RequestID(),
			})
			require.NoError(t, err)

			var stream []*workflowservice.WorkflowTaskCommandOrEvent
			addCommand := func(command *commandpb.Command, elapsed time.Duration) *workflowservice.WorkflowTaskCommandOrEvent {
				item := &workflowservice.WorkflowTaskCommandOrEvent{
					Value:                    &workflowservice.WorkflowTaskCommandOrEvent_Command{Command: command},
					ElapsedSinceTaskDelivery: durationpb.New(elapsed),
				}
				stream = append(stream, item)
				return item
			}
			addEvent := func(event *historypb.HistoryEvent, elapsed time.Duration) {
				event.EventId = int64(len(stream) + 1)
				stream = append(stream, &workflowservice.WorkflowTaskCommandOrEvent{
					Value:                    &workflowservice.WorkflowTaskCommandOrEvent_Event{Event: event},
					ElapsedSinceTaskDelivery: durationpb.New(elapsed),
				})
			}
			for i := 1; i <= 2; i++ {
				addCommand(&commandpb.Command{
					CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
					Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
						ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
							ActivityId: tv.WithActivityIDNumber(i).ActivityID(), ActivityType: tv.ActivityType(),
							TaskQueue: tv.TaskQueue(), StartToCloseTimeout: durationpb.New(time.Minute),
						},
					},
				}, 0)
			}
			for position := int64(1); position <= 2; position++ {
				if position == 2 && tc.outcome == enumspb.EVENT_TYPE_UNSPECIFIED {
					// A running handoff carries the start instead of a start event.
					break
				}
				addEvent(&historypb.HistoryEvent{
					EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
					Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{
						ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: position, Attempt: 1},
					},
				}, 0)
			}
			addEvent(&historypb.HistoryEvent{
				EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
				Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{
					ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{ScheduledEventId: 1, StartedEventId: 3},
				},
			}, time.Millisecond)
			cancel := addCommand(&commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
				Attributes: &commandpb.Command_RequestCancelActivityTaskCommandAttributes{
					RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{},
				},
			}, time.Millisecond)
			cancel.CancelActivityScheduledCommandPosition = 2

			var pending []*workflowservice.PendingActivityHandoff
			elapsed := 2 * time.Millisecond
			switch tc.outcome {
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
				addEvent(&historypb.HistoryEvent{
					EventType: tc.outcome,
					Attributes: &historypb.HistoryEvent_ActivityTaskCanceledEventAttributes{
						ActivityTaskCanceledEventAttributes: &historypb.ActivityTaskCanceledEventAttributes{
							ScheduledEventId: 2, StartedEventId: 4, LatestCancelRequestedEventId: 6,
						},
					},
				}, elapsed)
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
				addEvent(&historypb.HistoryEvent{
					EventType: tc.outcome,
					Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{
						ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{ScheduledEventId: 2, StartedEventId: 4},
					},
				}, elapsed)
			default:
				pending = []*workflowservice.PendingActivityHandoff{{
					ScheduledCommandPosition: 2, Attempt: 1, RunningLocally: true, StartedOffset: durationpb.New(0),
				}}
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
			require.Len(t, response.GetActivityTasks(), len(pending))
			if len(pending) != 0 {
				activity := response.GetActivityTasks()[0]
				require.Equal(t, tv.WithActivityIDNumber(2).ActivityID(), activity.GetActivityId())
				heartbeat, err := client.RecordActivityTaskHeartbeat(ctx, &workflowservice.RecordActivityTaskHeartbeatRequest{
					Namespace: namespace, Identity: tv.WorkerIdentity(), TaskToken: activity.GetTaskToken(),
				})
				require.NoError(t, err)
				require.True(t, heartbeat.GetCancelRequested())
				_, err = client.RespondActivityTaskCanceled(ctx, &workflowservice.RespondActivityTaskCanceledRequest{
					Namespace: namespace, Identity: tv.WorkerIdentity(), TaskToken: activity.GetTaskToken(),
				})
				require.NoError(t, err)
			}
			responseHistory, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: namespace, Execution: tv.WithRunID(start.GetRunId()).WorkflowExecution(),
			})
			require.NoError(t, err)
			historyrequire.New(t).ContainsHistoryEvents(tc.wantHistory, responseHistory.GetHistory().GetEvents())
		})
	}
}
