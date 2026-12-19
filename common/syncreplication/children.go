package syncreplication

import (
	commonpb "go.temporal.io/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
)

// IsReplicatedRun reports whether a run asked for sync replication: it was sync-started (start
// barrier) or any of its commands carried replication (G20 run-level flag, or any barrier recorded on it).
func IsReplicatedRun(info *persistencespb.WorkflowExecutionInfo) bool {
	return info.GetSyncReplicated() || len(info.GetReplicationBarriers()) > 0
}

// InheritChildHeader implements decision PC-1 (children of a replicated parent are replicated by
// default). If the child's header does not mention replication at all and the parent run is
// replicated, it returns a copy of the header carrying the parent's replication mode (OnUnavailable
// from the parent's start barrier, FAIL if unknown; default timeout). A header that carries the key
// in any mode (including "async", the explicit opt-out) is left alone. ok=false: nothing changed.
func InheritChildHeader(parent *persistencespb.WorkflowExecutionInfo, header *commonpb.Header) (*commonpb.Header, bool) {
	if !IsReplicatedRun(parent) {
		return header, false
	}
	if _, present := header.GetFields()[HeaderKey]; present {
		return header, false
	}
	opts := Options{Mode: modeSync, OnUnavailable: "fail"}
	if b, ok := parent.GetReplicationBarriers()[KeyStart]; ok && b.GetOnUnavailable() == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC {
		opts.OnUnavailable = "async"
	}
	fields := make(map[string]*commonpb.Payload, len(header.GetFields())+1)
	for k, v := range header.GetFields() {
		fields[k] = v
	}
	fields[HeaderKey] = NewHeaderPayload(opts)
	return &commonpb.Header{Fields: fields}, true
}
