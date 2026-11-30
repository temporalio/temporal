package respondworkflowtaskcompleted

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestRejectMixedWorkflowTaskCompletionFields(t *testing.T) {
	handler := &WorkflowTaskCompletedHandler{}
	_, err := handler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
		CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
			Commands:                       []*commandpb.Command{{}},
			CommandsAndEvents:              []*workflowservice.WorkflowTaskCommandOrEvent{{}},
			WorkflowHistoryFormat:          enumspb.WORKFLOW_HISTORY_FORMAT_COMMANDS_AND_EVENTS,
			ElapsedSinceTaskDeliveryAtSend: durationpb.New(0),
		},
	})
	require.ErrorContains(t, err, "cannot both be set")
}

func TestRejectPendingActivitiesWithoutStream(t *testing.T) {
	handler := &WorkflowTaskCompletedHandler{}
	_, err := handler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
		CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
			PendingActivities: []*workflowservice.PendingActivityHandoff{{ScheduledCommandPosition: 1, Attempt: 1}},
		},
	})
	require.ErrorContains(t, err, "requires commands_and_events")
}

func TestResolveWorkerActivityCompletionReferences(t *testing.T) {
	event := &historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
		Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{
			ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{
				ScheduledEventId: 1,
				StartedEventId:   2,
			},
		},
	}

	require.NoError(t, resolveWorkerEventReferences(event, map[int64]int64{1: 42, 2: 43}))
	require.Equal(t, int64(42), event.GetActivityTaskCompletedEventAttributes().GetScheduledEventId())
	require.Equal(t, int64(43), event.GetActivityTaskCompletedEventAttributes().GetStartedEventId())
	require.Error(t, resolveWorkerEventReferences(event, map[int64]int64{42: 100}))
}
