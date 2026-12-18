package ndc

import (
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.uber.org/mock/gomock"
)

func signalEvent(id int64, requestID string) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId:   id,
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionSignaledEventAttributes{
			WorkflowExecutionSignaledEventAttributes: &historypb.WorkflowExecutionSignaledEventAttributes{SignalName: "s", RequestId: requestID},
		},
	}
}

// SIG-4: a losing-branch signal whose request id the target already recorded (the client retried it
// on the new active) is not reapplied; signals without a request id and other events are kept.
func TestDropSignalsWithRecordedRequestID(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	ms := historyi.NewMockMutableState(ctrl)
	ms.EXPECT().IsSignalRequested("dup").Return(true).AnyTimes()
	ms.EXPECT().IsSignalRequested("new").Return(false).AnyTimes()
	cancel := &historypb.HistoryEvent{EventId: 4, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED}
	in := []*historypb.HistoryEvent{signalEvent(1, "dup"), signalEvent(2, "new"), signalEvent(3, ""), cancel}
	out := DropSignalsWithRecordedRequestID(ms, in)
	var ids []int64
	for _, e := range out {
		ids = append(ids, e.GetEventId())
	}
	require.Equal(t, []int64{2, 3, 4}, ids)
}
