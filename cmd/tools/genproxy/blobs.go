package main

import "google.golang.org/protobuf/reflect/protoreflect"

// blobRoute says how the generated walker handles a temporal.api.common.v1.DataBlob field.
type blobRoute int

const (
	// routeEventBatch decodes the blob as a batch of history events (visitEventBatch).
	routeEventBatch blobRoute = iota + 1
	// routeOpaque reports the blob's bytes to Opaque without decoding them.
	routeOpaque
	// routeOverride marks a blob that is only reached through a hand-written override hook. The
	// generator fails if it reaches such a field by ordinary descent.
	routeOverride
	// routeSkip marks a blob inside a message the generated walker does visit, whose bytes are
	// decoded by a hand-written hook elsewhere. The generated case skips it, so it isn't visited
	// twice, and it doesn't make its message count as holding a target.
	routeSkip
)

// blobRoutes routes every DataBlob field reachable from the walk roots. A DataBlob field that is
// not listed here fails generation, so that a new blob field can't silently skip the visitor.
var blobRoutes = map[protoreflect.FullName]blobRoute{
	"temporal.server.api.adminservice.v1.GetWorkflowExecutionRawHistoryResponse.history_batches":   routeEventBatch,
	"temporal.server.api.adminservice.v1.GetWorkflowExecutionRawHistoryV2Response.history_batches": routeEventBatch,
	"temporal.server.api.adminservice.v1.ImportWorkflowExecutionRequest.history_batches":           routeEventBatch,
	"temporal.server.api.adminservice.v1.ReapplyEventsRequest.events":                              routeEventBatch,
	"temporal.server.api.replication.v1.BackfillHistoryTaskAttributes.event_batches":               routeEventBatch,
	"temporal.server.api.replication.v1.HistoryTaskAttributes.events":                              routeEventBatch,
	"temporal.server.api.replication.v1.HistoryTaskAttributes.events_batches":                      routeEventBatch,
	"temporal.server.api.replication.v1.HistoryTaskAttributes.new_run_events":                      routeEventBatch,
	"temporal.server.api.replication.v1.NewRunInfo.event_batch":                                    routeEventBatch,
	"temporal.server.api.replication.v1.VersionedTransitionArtifact.event_batches":                 routeEventBatch,

	// visitAddTasksTask decodes the blob using the task's category.
	"temporal.server.api.adminservice.v1.AddTasksRequest.Task.blob": routeOverride,
	// visitChasmNodes decodes node and task data using the CHASM schema. It visits each node's
	// metadata through the generated walker, which must leave the task data to it.
	"temporal.server.api.persistence.v1.ChasmNode.data":                     routeOverride,
	"temporal.server.api.persistence.v1.ChasmComponentAttributes.Task.data": routeSkip,

	// The task category is only in the request, not next to the blob.
	"temporal.server.api.common.v1.HistoryTask.blob": routeOpaque,
	// Unused by the server today.
	"temporal.server.api.replication.v1.ReplicationTask.data": routeOpaque,
}

// opaqueBytes lists raw bytes fields that hold encoded state the walker can't decode. Each is
// reported to Opaque, and its owning message counts as a target so the walk reaches it. Every
// bytes field the walk reaches must be listed here or in ignoredBytes, or generation fails.
var opaqueBytes = []protoreflect.FullName{
	// HSM state, encoded by each state machine's own serializer.
	"temporal.server.api.persistence.v1.StateMachineNode.data",
	// HSM state in a versioned transition mutation, the same thing StateMachineNode.data holds.
	"temporal.server.api.persistence.v1.WorkflowMutableStateMutation.StateMachineNodeMutation.data",
	// HSM task data, encoded by the task type's registered TaskSerializer.
	"temporal.server.api.persistence.v1.StateMachineTaskInfo.data",
	// Serialized mutable state, handed back and forth between import calls.
	"temporal.server.api.adminservice.v1.ImportWorkflowExecutionRequest.token",
	"temporal.server.api.adminservice.v1.ImportWorkflowExecutionResponse.token",
	// Visibility page tokens. The Elasticsearch store pages with the sort values of the last
	// hit, and the query can ORDER BY a custom search attribute.
	"temporal.server.api.adminservice.v1.ListExecutionsRequest.next_page_token",
	"temporal.server.api.adminservice.v1.ListExecutionsResponse.next_page_token",
	// Set by the persistence implementation, never read by the server, so its contents are
	// unknown.
	"temporal.server.api.persistence.v1.WorkflowExecutionInfo.persistence_metadata",
	// Encoded NamespaceTaskAttributes, which hold namespace descriptions, owner emails and the
	// namespace data map.
	"temporal.server.api.adminservice.v1.ApplyNamespaceMutationRequest.namespace_task_payload",
	"temporal.server.api.adminservice.v1.ApplyNamespaceMutationRequest.shadow_legacy_task_payload",
	"temporal.server.chasm.lib.namespacereplication.proto.v1.NamespaceMutation.shadow_legacy_task_payload",
}

// Reasons shared by many ignoredBytes entries.
const (
	persistencePageToken = "persistence page cursor: task, message, or queue IDs, a host ID or " +
		"cluster name, or a Cassandra paging state, which encodes only key columns"
	rawHistoryPageToken = "serialized RawHistoryContinuation (service/history/api/token.go): " +
		"execution IDs, event ID and version bounds, version histories, and a history node cursor"
	dlqJobToken = "serialized DLQJobToken (service/frontend/admin_handler.go): the workflow and " +
		"run ID of the DLQ job workflow"
	branchToken = "serialized HistoryBranch (common/persistence/history_branch_util.go): tree, " +
		"branch, and ancestor IDs"
	componentRef = "serialized ChasmComponentRef (chasm/ref.go Serialize): execution IDs, " +
		"archetype, versioned transitions, and the component path"
	deploymentConflictToken = "binary time.Time of the worker deployment's last change " +
		"(service/worker/workerdeployment/workflow.go), or such a token echoed back by a caller"
)

// ignoredBytes lists raw bytes fields the walk reaches that hold no payload, failure, or other
// user data, each with the reason. Only list a field after reading the server code that writes
// it; when in doubt, it belongs in opaqueBytes.
var ignoredBytes = map[protoreflect.FullName]string{
	"temporal.server.api.adminservice.v1.GetDLQMessagesRequest.next_page_token":                    persistencePageToken,
	"temporal.server.api.adminservice.v1.GetDLQMessagesResponse.next_page_token":                   persistencePageToken,
	"temporal.server.api.adminservice.v1.GetDLQTasksRequest.next_page_token":                       persistencePageToken,
	"temporal.server.api.adminservice.v1.GetDLQTasksResponse.next_page_token":                      persistencePageToken,
	"temporal.server.api.adminservice.v1.GetTaskQueueTasksRequest.next_page_token":                 persistencePageToken,
	"temporal.server.api.adminservice.v1.GetTaskQueueTasksResponse.next_page_token":                persistencePageToken,
	"temporal.server.api.adminservice.v1.ListClusterMembersRequest.next_page_token":                persistencePageToken,
	"temporal.server.api.adminservice.v1.ListClusterMembersResponse.next_page_token":               persistencePageToken,
	"temporal.server.api.adminservice.v1.ListClustersRequest.next_page_token":                      persistencePageToken,
	"temporal.server.api.adminservice.v1.ListClustersResponse.next_page_token":                     persistencePageToken,
	"temporal.server.api.adminservice.v1.ListHistoryTasksRequest.next_page_token":                  persistencePageToken,
	"temporal.server.api.adminservice.v1.ListHistoryTasksResponse.next_page_token":                 persistencePageToken,
	"temporal.server.api.adminservice.v1.ListQueuesRequest.next_page_token":                        persistencePageToken,
	"temporal.server.api.adminservice.v1.ListQueuesResponse.next_page_token":                       persistencePageToken,
	"temporal.server.api.adminservice.v1.MergeDLQMessagesRequest.next_page_token":                  persistencePageToken,
	"temporal.server.api.adminservice.v1.MergeDLQMessagesResponse.next_page_token":                 persistencePageToken,
	"temporal.server.api.adminservice.v1.GetWorkflowExecutionRawHistoryRequest.next_page_token":    rawHistoryPageToken,
	"temporal.server.api.adminservice.v1.GetWorkflowExecutionRawHistoryResponse.next_page_token":   rawHistoryPageToken,
	"temporal.server.api.adminservice.v1.GetWorkflowExecutionRawHistoryV2Request.next_page_token":  rawHistoryPageToken,
	"temporal.server.api.adminservice.v1.GetWorkflowExecutionRawHistoryV2Response.next_page_token": rawHistoryPageToken,
	"temporal.server.api.adminservice.v1.CancelDLQJobRequest.job_token":                            dlqJobToken,
	"temporal.server.api.adminservice.v1.DescribeDLQJobRequest.job_token":                          dlqJobToken,
	"temporal.server.api.adminservice.v1.MergeDLQTasksResponse.job_token":                          dlqJobToken,
	"temporal.server.api.adminservice.v1.PurgeDLQTasksResponse.job_token":                          dlqJobToken,
	"temporal.server.api.history.v1.VersionHistory.branch_token":                                   branchToken,
	"temporal.server.api.persistence.v1.ReplicationTaskInfo.branch_token":                          branchToken,
	"temporal.server.api.persistence.v1.ReplicationTaskInfo.new_run_branch_token":                  branchToken,
	"temporal.server.api.persistence.v1.TimerTaskInfo.branch_token":                                branchToken,
	"temporal.server.api.taskqueue.v1.SlotOwner.component_ref":                                     componentRef,
	"temporal.server.api.persistence.v1.TaskInfo.component_ref":                                    componentRef,
	"temporal.server.chasm.lib.activity.proto.v1.ActivityAttemptState.component_ref":               componentRef,
	"temporal.server.api.deployment.v1.CreateRequestIDQueryResponse.conflict_token":                deploymentConflictToken,
	"temporal.server.api.deployment.v1.CreateWorkerDeploymentResponse.conflict_token":              deploymentConflictToken,
	"temporal.server.api.deployment.v1.SetCurrentVersionArgs.conflict_token":                       deploymentConflictToken,
	"temporal.server.api.deployment.v1.SetCurrentVersionResponse.conflict_token":                   deploymentConflictToken,
	"temporal.server.api.deployment.v1.SetManagerIdentityArgs.conflict_token":                      deploymentConflictToken,
	"temporal.server.api.deployment.v1.SetManagerIdentityResponse.conflict_token":                  deploymentConflictToken,
	"temporal.server.api.deployment.v1.SetRampingVersionArgs.conflict_token":                       deploymentConflictToken,
	"temporal.server.api.deployment.v1.SetRampingVersionResponse.conflict_token":                   deploymentConflictToken,
	"temporal.server.api.deployment.v1.WorkerDeploymentLocalState.conflict_token":                  deploymentConflictToken,
	"temporal.server.api.persistence.v1.Checksum.value": "4-byte CRC32 of the encoded mutable " +
		"state (common/checksum/crc.go GenerateCRC32)",
	"temporal.server.api.persistence.v1.QueueState.namespace_id_table": "16-byte namespace UUIDs " +
		"(service/history/queues/convert.go namespaceIDTableBuilder)",
	"temporal.server.api.taskqueue.v1.PartitionScaleInfo.backlog_counts": "per-partition backlog " +
		"counts, one compact8 byte each (service/matching/scale_manager.go)",
	"temporal.server.chasm.lib.workflow.proto.v1.NexusOperationParentData.scheduled_event_token": "serialized " +
		"HistoryEventRef, an event ID and batch ID (MutableStateImpl.GenerateEventLoadToken)",
	"temporal.server.chasm.lib.set.proto.v1.SetState.values": "elements of a CHASM string set " +
		"(chasm/lib/set), which holds identifiers such as activity task tokens, not payloads or failures",
	"temporal.server.chasm.lib.worker.proto.v1.WorkerGroupState.heartbeat_ack_token": "8-byte heartbeat " +
		"version followed by its HMAC-SHA256 (chasm/lib/worker/worker.go heartbeatAckToken)",
	"temporal.server.chasm.lib.worker.proto.v1.WorkerGroupState.heartbeat_ack_key": "random HMAC key " +
		"for heartbeat acknowledgments (chasm/lib/worker/worker.go recordHeartbeat)",
}
