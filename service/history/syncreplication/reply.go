package syncreplication

import (
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// RT-4: the reply to a request is decided by the REQUEST's mode, never by how (or by whom) the barrier
// was released. A request can resolve to a barrier written by ANOTHER request (start dedupe,
// USE_EXISTING, an update deduped onto an earlier one): e.g. an ASYNC creator's barrier released at its
// deadline. Rules:
//   - confirmed (by ReleaseVerdict, ignoring any async/deadline release) -> CONFIRMED;
//   - ASYNC request, not confirmed -> may get ASYNC_FALLBACK;
//   - FAIL request, not confirmed -> runs a FAIL barrier on the same VT with its own deadline:
//     CONFIRMED or ReplicationUnconfirmed, never ASYNC_FALLBACK.
// Found by the redteam hammer (FAIL + ASYNC clients on the same workflow ids, CP health flapping):
// 142/1097 FAIL replies were async_fallback, all for runs that were in fact confirmed.

// replyDecision is what a reply path does with a run's barrier.
type replyDecision struct {
	Status enumsspb.SyncReplicationStatus
	Done   bool
	// When !Done: the barrier the reply waits on (same VT, the request's own mode) and the verdict for it.
	Barrier *persistencespb.ReplicationBarrier
	Verdict Verdict
	// MayMarkAsync: the STORED barrier is ASYNC, so an ASYNC reply before its deadline may durably mark
	// it async_released. Never for a FAIL barrier written by another request (its holds must stay).
	MayMarkAsync bool
}

func isReleasedStatus(r ReleaseReason) bool {
	return r == ReleasedConfirmed || r == ReleasedReceiverSide
}

// decideReply applies the RT-4 rules. in.Barrier is the stored barrier; requestMode the request's mode;
// timeout the request's own barrier timeout (for the FAIL wait it builds).
func decideReply(in ReleaseInput, requestMode enumsspb.SyncReplicationOnUnavailable, timeout time.Duration) replyDecision {
	stored := in.Barrier
	v := ReleaseVerdict(in)
	if isReleasedStatus(v.Reason) {
		return replyDecision{Status: enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED, Done: true}
	}
	// Confirmation, ignoring any time/async release of the stored barrier.
	plain := &persistencespb.ReplicationBarrier{
		VersionedTransition: stored.GetVersionedTransition(),
		OnUnavailable:       enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL,
		OriginCluster:       stored.GetOriginCluster(),
		ConfirmedClusters:   stored.GetConfirmedClusters(),
		Confirmed:           stored.GetConfirmed(),
	}
	if v.Reason == ReleasedAsync || v.Reason == ReleasedDeadline {
		pin := in
		pin.Barrier = plain
		if pv := ReleaseVerdict(pin); isReleasedStatus(pv.Reason) {
			return replyDecision{Status: enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED, Done: true}
		} else {
			v = pv
		}
		if requestMode == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC {
			return replyDecision{Status: enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK, Done: true}
		}
	}
	d := replyDecision{Verdict: v, MayMarkAsync: stored.GetOnUnavailable() == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC}
	if requestMode == stored.GetOnUnavailable() && v.Reason == NotReleased {
		d.Barrier = stored // the request's own mode: wait on the stored barrier as before
		return d
	}
	// The request's mode differs from the stored barrier's (or the stored barrier was released without
	// confirmation): wait on the same VT with the request's own mode and deadline.
	w := plain
	w.OnUnavailable = requestMode
	w.Deadline = timestamppb.New(in.Now.Add(timeout))
	d.Barrier = w
	return d
}
