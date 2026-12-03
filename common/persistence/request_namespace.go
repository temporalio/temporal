package persistence

// RequestNamespace is implemented by every request type of a store method that fault injection wraps.
// The generated wrappers pass their request as one, so the compiler enforces it and no test enumerates the types.
type RequestNamespace interface {
	// RequestNamespaceID returns the ID of the namespace that the request operates on, or "" if it has none.
	RequestNamespaceID() string
	// RequestNamespaceName returns the name of the namespace that the request carries, or "" if it has none.
	RequestNamespaceName() string
}

// Requests of shard-level operations, shard-wide history task ranges, cluster metadata, queue and
// Nexus endpoint operations have no namespace. Of the replication DLQ requests, only
// PutReplicationTaskToDLQRequest has one.
//
// History branch requests are left without a namespace on purpose, although the Info field of
// InternalAppendHistoryNodesRequest and InternalForkHistoryBranchRequest can hold the namespace ID
// (see BuildHistoryGarbageCleanupInfo): it is free-form text that the other branch requests lack.

// ShardStore.

func (r *AssertShardOwnershipRequest) RequestNamespaceID() string   { return "" }
func (r *AssertShardOwnershipRequest) RequestNamespaceName() string { return "" }

func (r *InternalGetOrCreateShardRequest) RequestNamespaceID() string   { return "" }
func (r *InternalGetOrCreateShardRequest) RequestNamespaceName() string { return "" }

func (r *InternalUpdateShardRequest) RequestNamespaceID() string   { return "" }
func (r *InternalUpdateShardRequest) RequestNamespaceName() string { return "" }

// TaskStore.

func (r *CompleteTasksLessThanRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *CompleteTasksLessThanRequest) RequestNamespaceName() string { return "" }

func (r *CountTaskQueuesByBuildIdRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *CountTaskQueuesByBuildIdRequest) RequestNamespaceName() string { return "" }

func (r *InternalCreateTaskQueueRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *InternalCreateTaskQueueRequest) RequestNamespaceName() string { return "" }

func (r *InternalCreateTasksRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *InternalCreateTasksRequest) RequestNamespaceName() string { return "" }

func (r *DeleteTaskQueueRequest) RequestNamespaceID() string {
	if r.TaskQueue == nil {
		return ""
	}
	return r.TaskQueue.NamespaceID
}

func (r *DeleteTaskQueueRequest) RequestNamespaceName() string { return "" }

func (r *InternalGetTaskQueueRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *InternalGetTaskQueueRequest) RequestNamespaceName() string { return "" }

func (r *GetTaskQueueUserDataRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *GetTaskQueueUserDataRequest) RequestNamespaceName() string { return "" }

func (r *GetTaskQueuesByBuildIdRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *GetTaskQueuesByBuildIdRequest) RequestNamespaceName() string { return "" }

func (r *GetTasksRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *GetTasksRequest) RequestNamespaceName() string { return "" }

func (r *ListTaskQueueRequest) RequestNamespaceID() string   { return "" }
func (r *ListTaskQueueRequest) RequestNamespaceName() string { return "" }

func (r *ListTaskQueueUserDataEntriesRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *ListTaskQueueUserDataEntriesRequest) RequestNamespaceName() string { return "" }

func (r *InternalUpdateTaskQueueRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *InternalUpdateTaskQueueRequest) RequestNamespaceName() string { return "" }

func (r *InternalUpdateTaskQueueUserDataRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *InternalUpdateTaskQueueUserDataRequest) RequestNamespaceName() string { return "" }

// MetadataStore.

func (r *InternalCreateNamespaceRequest) RequestNamespaceID() string   { return r.ID }
func (r *InternalCreateNamespaceRequest) RequestNamespaceName() string { return r.Name }

func (r *DeleteNamespaceRequest) RequestNamespaceID() string   { return r.ID }
func (r *DeleteNamespaceRequest) RequestNamespaceName() string { return "" }

// DeleteNamespaceByNameRequest has no ID.
func (r *DeleteNamespaceByNameRequest) RequestNamespaceID() string   { return "" }
func (r *DeleteNamespaceByNameRequest) RequestNamespaceName() string { return r.Name }

// GetNamespaceRequest has an ID only if the namespace is looked up by it.
func (r *GetNamespaceRequest) RequestNamespaceID() string   { return r.ID }
func (r *GetNamespaceRequest) RequestNamespaceName() string { return r.Name }

func (r *InternalListNamespacesRequest) RequestNamespaceID() string   { return "" }
func (r *InternalListNamespacesRequest) RequestNamespaceName() string { return "" }

// The rename carries the new name, not PreviousName, and none if it has no update request. The methods
// are defined explicitly because those of the embedded request would panic on nil.
func (r *InternalRenameNamespaceRequest) RequestNamespaceID() string {
	if r.InternalUpdateNamespaceRequest == nil {
		return ""
	}
	return r.Id
}

func (r *InternalRenameNamespaceRequest) RequestNamespaceName() string {
	if r.InternalUpdateNamespaceRequest == nil {
		return ""
	}
	return r.Name
}

func (r *InternalUpdateNamespaceRequest) RequestNamespaceID() string   { return r.Id }
func (r *InternalUpdateNamespaceRequest) RequestNamespaceName() string { return r.Name }

// ExecutionStore.

func (r *InternalAddHistoryTasksRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *InternalAddHistoryTasksRequest) RequestNamespaceName() string { return "" }

func (r *InternalAppendHistoryNodesRequest) RequestNamespaceID() string   { return "" }
func (r *InternalAppendHistoryNodesRequest) RequestNamespaceName() string { return "" }

func (r *CompleteHistoryTaskRequest) RequestNamespaceID() string   { return "" }
func (r *CompleteHistoryTaskRequest) RequestNamespaceName() string { return "" }

func (r *InternalConflictResolveWorkflowExecutionRequest) RequestNamespaceID() string {
	return r.ResetWorkflowSnapshot.NamespaceID
}
func (r *InternalConflictResolveWorkflowExecutionRequest) RequestNamespaceName() string { return "" }

func (r *InternalCreateWorkflowExecutionRequest) RequestNamespaceID() string {
	return r.NewWorkflowSnapshot.NamespaceID
}
func (r *InternalCreateWorkflowExecutionRequest) RequestNamespaceName() string { return "" }

func (r *DeleteCurrentWorkflowExecutionRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *DeleteCurrentWorkflowExecutionRequest) RequestNamespaceName() string { return "" }

func (r *InternalDeleteHistoryBranchRequest) RequestNamespaceID() string   { return "" }
func (r *InternalDeleteHistoryBranchRequest) RequestNamespaceName() string { return "" }

func (r *InternalDeleteHistoryNodesRequest) RequestNamespaceID() string   { return "" }
func (r *InternalDeleteHistoryNodesRequest) RequestNamespaceName() string { return "" }

func (r *DeleteReplicationTaskFromDLQRequest) RequestNamespaceID() string   { return "" }
func (r *DeleteReplicationTaskFromDLQRequest) RequestNamespaceName() string { return "" }

func (r *DeleteWorkflowExecutionRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *DeleteWorkflowExecutionRequest) RequestNamespaceName() string { return "" }

func (r *InternalForkHistoryBranchRequest) RequestNamespaceID() string   { return "" }
func (r *InternalForkHistoryBranchRequest) RequestNamespaceName() string { return "" }

func (r *GetAllHistoryTreeBranchesRequest) RequestNamespaceID() string   { return "" }
func (r *GetAllHistoryTreeBranchesRequest) RequestNamespaceName() string { return "" }

func (r *GetCurrentExecutionRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *GetCurrentExecutionRequest) RequestNamespaceName() string { return "" }

func (r *GetHistoryTasksRequest) RequestNamespaceID() string   { return "" }
func (r *GetHistoryTasksRequest) RequestNamespaceName() string { return "" }

func (r *InternalGetHistoryTreeContainingBranchRequest) RequestNamespaceID() string   { return "" }
func (r *InternalGetHistoryTreeContainingBranchRequest) RequestNamespaceName() string { return "" }

func (r *GetReplicationTasksFromDLQRequest) RequestNamespaceID() string   { return "" }
func (r *GetReplicationTasksFromDLQRequest) RequestNamespaceName() string { return "" }

func (r *GetWorkflowExecutionRequest) RequestNamespaceID() string   { return r.NamespaceID }
func (r *GetWorkflowExecutionRequest) RequestNamespaceName() string { return "" }

func (r *ListConcreteExecutionsRequest) RequestNamespaceID() string   { return "" }
func (r *ListConcreteExecutionsRequest) RequestNamespaceName() string { return "" }

func (r *PutReplicationTaskToDLQRequest) RequestNamespaceID() string {
	return r.TaskInfo.GetNamespaceId()
}
func (r *PutReplicationTaskToDLQRequest) RequestNamespaceName() string { return "" }

func (r *RangeCompleteHistoryTasksRequest) RequestNamespaceID() string   { return "" }
func (r *RangeCompleteHistoryTasksRequest) RequestNamespaceName() string { return "" }

func (r *RangeDeleteReplicationTaskFromDLQRequest) RequestNamespaceID() string   { return "" }
func (r *RangeDeleteReplicationTaskFromDLQRequest) RequestNamespaceName() string { return "" }

func (r *InternalReadHistoryBranchRequest) RequestNamespaceID() string   { return "" }
func (r *InternalReadHistoryBranchRequest) RequestNamespaceName() string { return "" }

func (r *InternalSetWorkflowExecutionRequest) RequestNamespaceID() string {
	return r.SetWorkflowSnapshot.NamespaceID
}
func (r *InternalSetWorkflowExecutionRequest) RequestNamespaceName() string { return "" }

func (r *InternalUpdateWorkflowExecutionRequest) RequestNamespaceID() string {
	return r.UpdateWorkflowMutation.NamespaceID
}
func (r *InternalUpdateWorkflowExecutionRequest) RequestNamespaceName() string { return "" }

// Queue.

func (r *InternalQueueMetadata) RequestNamespaceID() string   { return "" }
func (r *InternalQueueMetadata) RequestNamespaceName() string { return "" }

// QueueV2.

func (r *InternalCreateQueueRequest) RequestNamespaceID() string   { return "" }
func (r *InternalCreateQueueRequest) RequestNamespaceName() string { return "" }

func (r *InternalEnqueueMessageRequest) RequestNamespaceID() string   { return "" }
func (r *InternalEnqueueMessageRequest) RequestNamespaceName() string { return "" }

func (r *InternalListQueuesRequest) RequestNamespaceID() string   { return "" }
func (r *InternalListQueuesRequest) RequestNamespaceName() string { return "" }

func (r *InternalRangeDeleteMessagesRequest) RequestNamespaceID() string   { return "" }
func (r *InternalRangeDeleteMessagesRequest) RequestNamespaceName() string { return "" }

func (r *InternalReadMessagesRequest) RequestNamespaceID() string   { return "" }
func (r *InternalReadMessagesRequest) RequestNamespaceName() string { return "" }

// ClusterMetadataStore.

func (r *InternalDeleteClusterMetadataRequest) RequestNamespaceID() string   { return "" }
func (r *InternalDeleteClusterMetadataRequest) RequestNamespaceName() string { return "" }

func (r *GetClusterMembersRequest) RequestNamespaceID() string   { return "" }
func (r *GetClusterMembersRequest) RequestNamespaceName() string { return "" }

func (r *InternalGetClusterMetadataRequest) RequestNamespaceID() string   { return "" }
func (r *InternalGetClusterMetadataRequest) RequestNamespaceName() string { return "" }

func (r *InternalListClusterMetadataRequest) RequestNamespaceID() string   { return "" }
func (r *InternalListClusterMetadataRequest) RequestNamespaceName() string { return "" }

func (r *PruneClusterMembershipRequest) RequestNamespaceID() string   { return "" }
func (r *PruneClusterMembershipRequest) RequestNamespaceName() string { return "" }

func (r *InternalSaveClusterMetadataRequest) RequestNamespaceID() string   { return "" }
func (r *InternalSaveClusterMetadataRequest) RequestNamespaceName() string { return "" }

func (r *UpsertClusterMembershipRequest) RequestNamespaceID() string   { return "" }
func (r *UpsertClusterMembershipRequest) RequestNamespaceName() string { return "" }

// NexusEndpointStore.

func (r *InternalCreateOrUpdateNexusEndpointRequest) RequestNamespaceID() string   { return "" }
func (r *InternalCreateOrUpdateNexusEndpointRequest) RequestNamespaceName() string { return "" }

func (r *DeleteNexusEndpointRequest) RequestNamespaceID() string   { return "" }
func (r *DeleteNexusEndpointRequest) RequestNamespaceName() string { return "" }

func (r *GetNexusEndpointRequest) RequestNamespaceID() string   { return "" }
func (r *GetNexusEndpointRequest) RequestNamespaceName() string { return "" }

func (r *ListNexusEndpointsRequest) RequestNamespaceID() string   { return "" }
func (r *ListNexusEndpointsRequest) RequestNamespaceName() string { return "" }
