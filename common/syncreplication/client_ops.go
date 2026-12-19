package syncreplication

import (
	"context"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"

	persistencespb "go.temporal.io/server/api/persistence/v1"
)

// Replicated client writes on APIs whose public request has no Header (surface-client):
// RequestCancelWorkflowExecution, TerminateWorkflowExecution, ResetWorkflowExecution,
// UpdateWorkflowExecutionOptions, RespondActivityTask{Completed,Failed,Canceled}[ById] and the
// replication-consistent DescribeWorkflowExecution.
//
// Prototype transport: the client sends the same JSON as the HeaderKey payload in the gRPC request
// metadata RequestHeaderName. The frontend propagates it to history (common/headers), including
// across DC redirection. A first-class request field replaces it after API review.

// RequestHeaderName is the gRPC request metadata that asks for sync replication of a client write
// (value: the JSON Options, e.g. {"mode":"sync","onUnavailable":"fail","timeoutMs":2000}).
const RequestHeaderName = "temporal-replication"

// Purpose keys of client writes (logs and Ensure purpose; the barrier itself is the run's merged
// KeySignal barrier, or KeyClose for terminate).
const (
	PurposeCancel        = "cancel"
	PurposeTerminate     = "terminate"
	PurposeReset         = "reset"
	PurposeUpdateOptions = "update-options"
	PurposeActivityResp  = "activity-response"
	PurposeRead          = "read"
)

// TagCloseBarrier records the run's close barrier for the transition the open transaction of ms
// commits (a replicated terminate: the transaction closes the run). Marks the run replicated
// (G20), so closeTransactionTagReplicatedClose leaves this barrier in place.
func TagCloseBarrier(ms MutableState, spec Spec, now time.Time) *persistencespb.VersionedTransition {
	return AddBarrier(ms, KeyClose, spec, now).GetVersionedTransition()
}

type reapplyProvenanceKey struct{}

// WithReapplyProvenance records whether the losing run whose events are being reapplied was
// sync-replicated (SURF-C-ICG1): CONFIRMED = yes, ASYNC_FALLBACK = no, UNSPECIFIED = unknown.
func WithReapplyProvenance(ctx context.Context, p enumsspb.SyncReplicationStatus) context.Context {
	return context.WithValue(ctx, reapplyProvenanceKey{}, p)
}

// ReapplyProvenanceFrom returns the provenance recorded by WithReapplyProvenance (UNSPECIFIED if none).
func ReapplyProvenanceFrom(ctx context.Context) enumsspb.SyncReplicationStatus {
	p, _ := ctx.Value(reapplyProvenanceKey{}).(enumsspb.SyncReplicationStatus)
	return p
}

// ProvenanceOf is the provenance of a losing run: CONFIRMED if it is sync-replicated (flag or any
// barrier), else ASYNC_FALLBACK.
func ProvenanceOf(ms MutableState) enumsspb.SyncReplicationStatus {
	return ProvenanceOfInfo(ms.GetExecutionInfo())
}

// ProvenanceOfInfo is ProvenanceOf for a (replicated) execution info, e.g. the source cluster's state in
// a versioned transition artifact whose events are backfilled and reapplied here.
func ProvenanceOfInfo(info *persistencespb.WorkflowExecutionInfo) enumsspb.SyncReplicationStatus {
	if info.GetSyncReplicated() || len(info.GetReplicationBarriers()) > 0 {
		return enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED
	}
	return enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK
}
