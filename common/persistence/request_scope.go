package persistence

// RequestScope holds request identifiers for fault injection. Zero values indicate absent IDs.
type RequestScope struct {
	NamespaceID string
	ShardID     int32
}

// ScopedRequest lets generated wrappers enforce request scope coverage at compile time.
type ScopedRequest interface {
	RequestScope() RequestScope
}

// History branch requests omit the namespace because only some carry it, in free-form cleanup info.

// ShardStore.

func (r *AssertShardOwnershipRequest) RequestScope() RequestScope {
	return RequestScope{ShardID: r.ShardID}
}

func (r *InternalGetOrCreateShardRequest) RequestScope() RequestScope {
	return RequestScope{ShardID: r.ShardID}
}

func (r *InternalUpdateShardRequest) RequestScope() RequestScope {
	return RequestScope{ShardID: r.ShardID}
}

// TaskStore.

func (r *CompleteTasksLessThanRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID}
}

func (r *CountTaskQueuesByBuildIdRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID}
}

func (r *InternalCreateTaskQueueRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID}
}

func (r *InternalCreateTasksRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID}
}

func (r *DeleteTaskQueueRequest) RequestScope() RequestScope {
	if r.TaskQueue == nil {
		return RequestScope{}
	}
	return RequestScope{NamespaceID: r.TaskQueue.NamespaceID}
}

func (r *InternalGetTaskQueueRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID}
}

func (r *GetTaskQueueUserDataRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID}
}

func (r *GetTaskQueuesByBuildIdRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID}
}

func (r *GetTasksRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID}
}

func (r *ListTaskQueueRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *ListTaskQueueUserDataEntriesRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID}
}

func (r *InternalUpdateTaskQueueRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID}
}

func (r *InternalUpdateTaskQueueUserDataRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID}
}

// MetadataStore.

func (r *InternalCreateNamespaceRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.ID}
}

func (r *DeleteNamespaceRequest) RequestScope() RequestScope { return RequestScope{NamespaceID: r.ID} }

// RequestScope is empty because the request has no namespace ID.
func (r *DeleteNamespaceByNameRequest) RequestScope() RequestScope {
	return RequestScope{}
}

// RequestScope is empty for lookups by name because the request has no namespace ID.
func (r *GetNamespaceRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.ID}
}

func (r *InternalListNamespacesRequest) RequestScope() RequestScope { return RequestScope{} }

// RequestScope takes the ID from the embedded update request. The explicit method handles a nil
// update request, which would panic if the embedded method were used.
func (r *InternalRenameNamespaceRequest) RequestScope() RequestScope {
	if r.InternalUpdateNamespaceRequest == nil {
		return RequestScope{}
	}
	return r.InternalUpdateNamespaceRequest.RequestScope()
}

func (r *InternalUpdateNamespaceRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.Id}
}

// ExecutionStore.

func (r *InternalAddHistoryTasksRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID, ShardID: r.ShardID}
}

func (r *InternalAppendHistoryNodesRequest) RequestScope() RequestScope {
	return RequestScope{ShardID: r.ShardID}
}

func (r *CompleteHistoryTaskRequest) RequestScope() RequestScope {
	return RequestScope{ShardID: r.ShardID}
}

func (r *InternalConflictResolveWorkflowExecutionRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.ResetWorkflowSnapshot.NamespaceID, ShardID: r.ShardID}
}

func (r *InternalCreateWorkflowExecutionRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NewWorkflowSnapshot.NamespaceID, ShardID: r.ShardID}
}

func (r *DeleteCurrentWorkflowExecutionRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID, ShardID: r.ShardID}
}

func (r *InternalDeleteHistoryBranchRequest) RequestScope() RequestScope {
	return RequestScope{ShardID: r.ShardID}
}

func (r *InternalDeleteHistoryNodesRequest) RequestScope() RequestScope {
	return RequestScope{ShardID: r.ShardID}
}

func (r *DeleteReplicationTaskFromDLQRequest) RequestScope() RequestScope {
	return r.CompleteHistoryTaskRequest.RequestScope()
}

func (r *DeleteWorkflowExecutionRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID, ShardID: r.ShardID}
}

func (r *InternalForkHistoryBranchRequest) RequestScope() RequestScope {
	return RequestScope{ShardID: r.ShardID}
}

func (r *GetAllHistoryTreeBranchesRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *GetCurrentExecutionRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID, ShardID: r.ShardID}
}

func (r *GetHistoryTasksRequest) RequestScope() RequestScope {
	return RequestScope{ShardID: r.ShardID}
}

func (r *InternalGetHistoryTreeContainingBranchRequest) RequestScope() RequestScope {
	return RequestScope{ShardID: r.ShardID}
}

func (r *GetReplicationTasksFromDLQRequest) RequestScope() RequestScope {
	return r.GetHistoryTasksRequest.RequestScope()
}

func (r *GetWorkflowExecutionRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.NamespaceID, ShardID: r.ShardID}
}

func (r *ListConcreteExecutionsRequest) RequestScope() RequestScope {
	return RequestScope{ShardID: r.ShardID}
}

func (r *PutReplicationTaskToDLQRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.TaskInfo.GetNamespaceId(), ShardID: r.ShardID}
}

func (r *RangeCompleteHistoryTasksRequest) RequestScope() RequestScope {
	return RequestScope{ShardID: r.ShardID}
}

func (r *RangeDeleteReplicationTaskFromDLQRequest) RequestScope() RequestScope {
	return r.RangeCompleteHistoryTasksRequest.RequestScope()
}

func (r *InternalReadHistoryBranchRequest) RequestScope() RequestScope {
	return RequestScope{ShardID: r.ShardID}
}

func (r *InternalSetWorkflowExecutionRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.SetWorkflowSnapshot.NamespaceID, ShardID: r.ShardID}
}

func (r *InternalUpdateWorkflowExecutionRequest) RequestScope() RequestScope {
	return RequestScope{NamespaceID: r.UpdateWorkflowMutation.NamespaceID, ShardID: r.ShardID}
}

// Queue.

func (r *InternalQueueMetadata) RequestScope() RequestScope { return RequestScope{} }

// QueueV2.

func (r *InternalCreateQueueRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *InternalEnqueueMessageRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *InternalListQueuesRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *InternalRangeDeleteMessagesRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *InternalReadMessagesRequest) RequestScope() RequestScope { return RequestScope{} }

// ClusterMetadataStore.

func (r *InternalDeleteClusterMetadataRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *GetClusterMembersRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *InternalGetClusterMetadataRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *InternalListClusterMetadataRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *PruneClusterMembershipRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *InternalSaveClusterMetadataRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *UpsertClusterMembershipRequest) RequestScope() RequestScope { return RequestScope{} }

// NexusEndpointStore.

func (r *InternalCreateOrUpdateNexusEndpointRequest) RequestScope() RequestScope {
	return RequestScope{}
}

func (r *DeleteNexusEndpointRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *GetNexusEndpointRequest) RequestScope() RequestScope { return RequestScope{} }

func (r *ListNexusEndpointsRequest) RequestScope() RequestScope { return RequestScope{} }
