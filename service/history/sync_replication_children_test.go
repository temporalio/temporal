package history

import (
	"testing"

	"github.com/stretchr/testify/require"
	historypb "go.temporal.io/api/history/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	commonsyncreplication "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/service/history/consts"
)

func TestSyncReplicationUnconfirmedLoser(t *testing.T) {
	t.Parallel()
	conflict := &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowExecutionTerminatedEventAttributes{
		WorkflowExecutionTerminatedEventAttributes: &historypb.WorkflowExecutionTerminatedEventAttributes{
			Reason: common.FailureReasonWorkflowTerminationDueToVersionConflict, Identity: consts.IdentityHistoryService}}}
	userTerminate := &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowExecutionTerminatedEventAttributes{
		WorkflowExecutionTerminatedEventAttributes: &historypb.WorkflowExecutionTerminatedEventAttributes{Reason: "by user", Identity: "me"}}}
	withStart := func(b *persistencespb.ReplicationBarrier) *persistencespb.WorkflowExecutionInfo {
		return &persistencespb.WorkflowExecutionInfo{ReplicationBarriers: map[string]*persistencespb.ReplicationBarrier{commonsyncreplication.KeyStart: b}}
	}
	require.True(t, syncReplicationUnconfirmedLoser(withStart(&persistencespb.ReplicationBarrier{}), conflict), "unconfirmed sync child that lost: suppressed")
	require.False(t, syncReplicationUnconfirmedLoser(withStart(&persistencespb.ReplicationBarrier{Confirmed: true}), conflict), "confirmed run: delivered")
	require.False(t, syncReplicationUnconfirmedLoser(withStart(&persistencespb.ReplicationBarrier{AsyncReleased: true}), conflict), "async-released: delivered")
	require.False(t, syncReplicationUnconfirmedLoser(&persistencespb.WorkflowExecutionInfo{}, conflict), "not replicated: OSS behaviour")
	require.False(t, syncReplicationUnconfirmedLoser(withStart(&persistencespb.ReplicationBarrier{}), userTerminate), "a real termination is delivered")
}
