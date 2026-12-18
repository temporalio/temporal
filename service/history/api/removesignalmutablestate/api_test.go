package removesignalmutablestate

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/cluster/clustertest"
	"go.temporal.io/server/common/namespace"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
)

// INV-CHAOS1 shape 2: with replicated signals enabled, the request id of a delivered SignalExternal is
// kept on the target (it is what lets SIG-4 drop a later reapplied copy). Invoke must not load or
// mutate the workflow: the strict mocks fail on any workflow cache / persistence access.
func TestInvoke_SyncReplicationSignals_KeepsRequestID(t *testing.T) {
	ctrl := gomock.NewController(t)
	registry := namespace.NewMockRegistry(ctrl)
	registry.EXPECT().GetNamespaceByID(tests.GlobalNamespaceEntry.ID()).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()
	cfg := tests.NewDynamicConfig()
	cfg.EnableSyncReplication = func(string) bool { return true }
	cfg.EnableSyncReplicationSignals = func(string) bool { return true }
	shard := historyi.NewMockShardContext(ctrl)
	shard.EXPECT().GetConfig().Return(cfg).AnyTimes()
	shard.EXPECT().GetNamespaceRegistry().Return(registry).AnyTimes()
	shard.EXPECT().GetClusterMetadata().Return(clustertest.NewMetadataForTest(cluster.NewTestClusterMetadataConfig(true, true))).AnyTimes()

	resp, err := Invoke(context.Background(), &historyservice.RemoveSignalMutableStateRequest{
		NamespaceId:       tests.GlobalNamespaceEntry.ID().String(),
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		RequestId:         "x",
	}, shard, nil)
	require.NoError(t, err)
	require.NotNil(t, resp)
}
