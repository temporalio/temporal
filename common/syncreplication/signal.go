// Barrier helpers for replicated signals and external signal / cancel requests (phase 2).
package syncreplication

import (
	"strconv"
	"strings"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// KeySignal holds the workflow task that delivers replicated signals received by this run (and
	// the signal senders' replies). One merged barrier per run: the latest signal's transition
	// covers every earlier one (a confirmation confirms the whole lineage prefix).
	KeySignal = "signal"

	prefixSignalDispatch = "signal-dispatch/"
	prefixSignalComplete = "signal-complete/"
	prefixCancelDispatch = "cancel-dispatch/"
	prefixCancelComplete = "cancel-complete/"
)

// SignalDispatchKey holds the signal-external transfer task of a replicated SignalExternalWorkflow
// command until the sender's initiation is confirmed.
func SignalDispatchKey(initiatedEventID int64) string {
	return prefixSignalDispatch + strconv.FormatInt(initiatedEventID, 10)
}

// SignalCompleteKey holds the sender's workflow task that reacts to a replicated external signal's result.
func SignalCompleteKey(initiatedEventID int64) string {
	return prefixSignalComplete + strconv.FormatInt(initiatedEventID, 10)
}

// CancelDispatchKey holds the request-cancel-external transfer task of a replicated run.
func CancelDispatchKey(initiatedEventID int64) string {
	return prefixCancelDispatch + strconv.FormatInt(initiatedEventID, 10)
}

// CancelCompleteKey holds the requester's workflow task that reacts to a replicated cancel request's result.
func CancelCompleteKey(initiatedEventID int64) string {
	return prefixCancelComplete + strconv.FormatInt(initiatedEventID, 10)
}

func isSignalWorkflowTaskKey(k string) bool {
	return k == KeySignal || strings.HasPrefix(k, prefixSignalComplete) || strings.HasPrefix(k, prefixCancelComplete)
}

// MergeSignalBarrier records (or merges into) the run's signal barrier for the transition the open
// transaction of ms will commit, and returns that transition (the signal's own barrier target).
// Merge rules keep every merged signal at least as protected as it asked for: the latest transition
// wins (it covers the earlier ones), FAIL wins over ASYNC, the latest deadline wins, and a fresh
// signal clears an earlier durable async release.
func MergeSignalBarrier(ms MutableState, spec Spec, now time.Time) *persistencespb.VersionedTransition {
	info := ms.GetExecutionInfo()
	prev := info.GetReplicationBarriers()[KeySignal]
	b := AddBarrier(ms, KeySignal, spec, now)
	if prev != nil && !prev.GetAsyncReleased() && !prev.GetConfirmed() {
		if prev.GetOnUnavailable() == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL {
			b.OnUnavailable = enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL
		}
		if prev.GetDeadline().AsTime().After(b.GetDeadline().AsTime()) {
			b.Deadline = timestamppb.New(prev.GetDeadline().AsTime())
		}
	}
	return b.GetVersionedTransition()
}

// OnExternalRequestClosed moves a replicated external signal / cancel request's dispatch barrier to
// a completion barrier holding the requester's reacting workflow task (hold=false just drops it).
// signal selects SignalExternal (true) or RequestCancelExternal (false) keys.
func OnExternalRequestClosed(ms MutableState, signal bool, initiatedEventID int64, hold bool, timeout time.Duration, now time.Time) {
	dispatch, complete := CancelDispatchKey(initiatedEventID), CancelCompleteKey(initiatedEventID)
	if signal {
		dispatch, complete = SignalDispatchKey(initiatedEventID), SignalCompleteKey(initiatedEventID)
	}
	info := ms.GetExecutionInfo()
	b, ok := info.GetReplicationBarriers()[dispatch]
	if !ok {
		return
	}
	delete(info.ReplicationBarriers, dispatch)
	if hold {
		AddBarrier(ms, complete, SpecOf(b, timeout, b.GetOriginCluster()), now)
	}
}

// ExternalRequestBarriers returns the barrier holding the dispatch of an external signal (signal=true)
// or cancel request, if any.
func ExternalRequestBarriers(info *persistencespb.WorkflowExecutionInfo, signal bool, initiatedEventID int64) []Pending {
	k := CancelDispatchKey(initiatedEventID)
	if signal {
		k = SignalDispatchKey(initiatedEventID)
	}
	if b, ok := info.GetReplicationBarriers()[k]; ok {
		return []Pending{{Key: k, Barrier: b}}
	}
	return nil
}

// IsSyncStarted reports whether the run was started with sync replication (it carries a start
// barrier, which is kept — confirmed — for the life of the run). Used to opt in requests that have
// no header to carry the option (RequestCancelExternal, SIG-3).
func IsSyncStarted(info *persistencespb.WorkflowExecutionInfo) bool {
	_, ok := info.GetReplicationBarriers()[KeyStart]
	return ok
}
