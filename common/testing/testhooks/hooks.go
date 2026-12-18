package testhooks

import (
	"time"

	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/failpointscope"
	historytasks "go.temporal.io/server/service/history/tasks"
	matchinghooks "go.temporal.io/server/service/matching/hooks"
	testxhooks "go.temporal.io/testx/failpoint/testonlyfailpoint"
)

// HistoryPassiveReplicationTestHook defines the test-only seams used to replace an
// active workflow update with a passive replication apply and exercise the resulting
// history tasks through standby execution. InterceptUpdate's payload is owned by
// service/history/workflow and is intentionally opaque here.
type HistoryPassiveReplicationTestHook = historytasks.HistoryPassiveReplicationTestHook

// Test hook keys with their return type and scope.
// Try to avoid global scope as it requires a dedicated test cluster.
var (
	MatchingTaskHookFactory                  = testxhooks.NewKey[matchinghooks.TaskHookFactory, namespace.ID]()
	MatchingLBForceReadPartition             = testxhooks.NewKey[int, namespace.ID]()
	MatchingLBForceWritePartition            = testxhooks.NewKey[int, namespace.ID]()
	TaskQueuesInDeploymentSyncBatchSize      = testxhooks.NewGlobalKey[int]()
	MatchingIgnoreRoutingConfigRevisionCheck = testxhooks.NewKey[bool, namespace.ID]()
	MatchingDeploymentRegisterErrorBackoff   = testxhooks.NewKey[time.Duration, namespace.ID]()
	MatchingForwardTaskDelay                 = testxhooks.NewKey[time.Duration, namespace.ID]()
	MatchingSingleSessionAssignmentError     = testxhooks.NewKey[func(workflowID string) error, namespace.ID]()
	HistoryReplicationTaskInterceptor        = testxhooks.NewGlobalKey[func(*replicationspb.ReplicationTask, func() error) error]()
	HistoryReplicationDLQWriteInterceptor    = testxhooks.NewGlobalKey[func(*persistencespb.ReplicationTaskInfo, func() error) error]()
	NexusRetainTimedOutOperation             = testxhooks.NewKey[bool, namespace.Name]()
	// HistoryPassiveReplicationTest enables the single-cluster passive replication
	// test stack for one namespace. Production builds always report it as unset.
	HistoryPassiveReplicationTest = testxhooks.NewKey[HistoryPassiveReplicationTestHook, namespace.ID]()
	HistoryDLQErrorRulesPublished = testxhooks.NewGlobalKey[func()]()
)

func init() {
	testxhooks.BindLegacyKey(MatchingTaskHookFactory, "matching.task_hook.factory", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(MatchingLBForceReadPartition, "matching.lb.force_read_partition", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(MatchingLBForceWritePartition, "matching.lb.force_write_partition", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(MatchingIgnoreRoutingConfigRevisionCheck, "matching.routing.ignore_routing_config_revision_check", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(MatchingDeploymentRegisterErrorBackoff, "matching.deployment.register_error_backoff", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(MatchingForwardTaskDelay, "matching.forwarder.forward_task_delay", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(MatchingSingleSessionAssignmentError, "matching.single_session.assignment_error", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(HistoryPassiveReplicationTest, "history.passive_replication.test", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(NexusRetainTimedOutOperation, "history.nexus.retain_timed_out_operation", failpointscope.NamespaceName)
	testxhooks.BindLegacyGlobalKey(TaskQueuesInDeploymentSyncBatchSize, "worker.deployment.task_queues_in_deployment_sync_batch_size")
	testxhooks.BindLegacyGlobalKey(HistoryReplicationTaskInterceptor, "history.replication.task_interceptor")
	testxhooks.BindLegacyGlobalKey(HistoryReplicationDLQWriteInterceptor, "history.replication.dlq_write_interceptor")
	testxhooks.BindLegacyGlobalKey(HistoryDLQErrorRulesPublished, "history.dlq.error_rules_published")
}
