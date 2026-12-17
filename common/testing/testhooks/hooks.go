package testhooks

import (
	"context"
	"time"

	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/namespace"
	historytasks "go.temporal.io/server/service/history/tasks"
	matchinghooks "go.temporal.io/server/service/matching/hooks"
	testxhooks "go.temporal.io/testx/failpoint/testonlyfailpoint"
)

// HistoryPassiveReplicationTestHook defines the test-only seams used to replace an
// active workflow update with a passive replication apply and exercise the resulting
// history tasks through standby execution. InterceptUpdate's payload is owned by
// service/history/workflow and is intentionally opaque here.
type HistoryPassiveReplicationTestHook interface {
	InterceptUpdate(context.Context, any, func() error) error
	UseTransientWorkflowContextForReplication(context.Context) bool
	ShouldExecuteTaskAsPassive(historytasks.Task) bool
}

// Test hook keys with their return type and scope.
// Try to avoid global scope as it requires a dedicated test cluster.
var (
	MatchingTaskHookFactory                     = testxhooks.NewKey[matchinghooks.TaskHookFactory, namespace.ID]()
	MatchingLBForceReadPartition                = testxhooks.NewKey[int, namespace.ID]()
	MatchingLBForceWritePartition               = testxhooks.NewKey[int, namespace.ID]()
	UpdateWithStartInBetweenLockAndStart        = testxhooks.NewKey[func(), namespace.ID]()
	UpdateWithStartOnClosingWorkflowRetry       = testxhooks.NewKey[func(), namespace.ID]()
	TaskQueuesInDeploymentSyncBatchSize         = testxhooks.NewGlobalKey[int]()
	MatchingIgnoreRoutingConfigRevisionCheck    = testxhooks.NewKey[bool, namespace.ID]()
	MatchingDeploymentRegisterErrorBackoff      = testxhooks.NewKey[time.Duration, namespace.ID]()
	MatchingForwardTaskDelay                    = testxhooks.NewKey[time.Duration, namespace.ID]()
	MatchingSingleSessionAssignmentError        = testxhooks.NewKey[func(workflowID string) error, namespace.ID]()
	HistoryReplicationTaskInterceptor           = testxhooks.NewGlobalKey[func(*replicationspb.ReplicationTask, func() error) error]()
	HistoryReplicationTaskConversionInterceptor = testxhooks.NewKey[func(historytasks.Task, func() (*replicationspb.ReplicationTask, error)) (*replicationspb.ReplicationTask, error), namespace.ID]()
	HistoryReplicationDLQWriteInterceptor       = testxhooks.NewGlobalKey[func(*persistencespb.ReplicationTaskInfo, func() error) error]()
	HistoryChasmRuntimeProvider                 = testxhooks.NewGlobalKey[func(chasm.Engine, chasm.VisibilityManager, *chasm.Registry)]()
	HistoryTransferTaskInterceptor              = testxhooks.NewKey[func(historytasks.Task, func()), namespace.ID]()
	// HistorySyncReplicationEnsureInterceptor wraps the passive side of the sync replication
	// barrier (EnsureReplicated) so tests can simulate a down / slow / failing passive.
	HistorySyncReplicationEnsureInterceptor = testxhooks.NewKey[func(context.Context, *historyservice.EnsureReplicatedRequest, func(context.Context, *historyservice.EnsureReplicatedRequest) (*historyservice.EnsureReplicatedResponse, error)) (*historyservice.EnsureReplicatedResponse, error), namespace.ID]()
	NexusRetainTimedOutOperation                = testxhooks.NewKey[bool, namespace.Name]()
	// HistoryPassiveReplicationTest enables the single-cluster passive replication
	// test stack for one namespace. Production builds always report it as unset.
	HistoryPassiveReplicationTest       = testxhooks.NewKey[HistoryPassiveReplicationTestHook, namespace.ID]()
	HistoryDLQTaskDeleteInterceptor     = testxhooks.NewGlobalKey[func(context.Context, *historyservice.DeleteDLQTasksRequest, func(context.Context, *historyservice.DeleteDLQTasksRequest) (*historyservice.DeleteDLQTasksResponse, error)) (*historyservice.DeleteDLQTasksResponse, error)]()
	HistoryDLQErrorRulesPublished       = testxhooks.NewGlobalKey[func()]()
	NamespaceReplicationTaskInterceptor = testxhooks.NewKey[func(context.Context, *replicationspb.NamespaceTaskAttributes, func() error) error, namespace.Name]()
	// NamespaceReplicationBeforeLocalCommit injects a test failure after the
	// metadata write succeeds but before the CHASM component commit begins.
	NamespaceReplicationBeforeLocalCommit = testxhooks.NewKey[func(context.Context) error, namespace.Name]()
)
