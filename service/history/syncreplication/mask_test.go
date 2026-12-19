package syncreplication

import (
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
)

func TestMaskedCloseHidesClosingBatch(t *testing.T) {
	t.Parallel()
	resp := &historyservice.GetMutableStateResponse{
		Execution:        &commonpb.WorkflowExecution{WorkflowId: "w", RunId: "r"},
		WorkflowStatus:   enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		WorkflowState:    enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		LastFirstEventId: 5,
		NextEventId:      8,
	}
	m := maskedClose(resp)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, m.GetWorkflowStatus())
	require.Equal(t, enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, m.GetWorkflowState())
	require.Equal(t, int64(5), m.GetNextEventId(), "the closing batch [5,8) is hidden")
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, resp.GetWorkflowStatus(), "the original is not modified")
	require.Equal(t, int64(8), resp.GetNextEventId())
}

func TestMaskUnconfirmedClosePassesRunning(t *testing.T) {
	t.Parallel()
	resp := &historyservice.GetMutableStateResponse{WorkflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, NextEventId: 8}
	// A running run is never inspected (nil shard/consistency checker are not touched).
	require.Same(t, resp, MaskUnconfirmedClose(t.Context(), nil, nil, resp, "ns", true))
	require.Nil(t, MaskUnconfirmedClose(t.Context(), nil, nil, nil, "ns", false))
}
