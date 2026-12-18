// Barrier helpers: the mutable-state side of sync replication barriers.
package syncreplication

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence/transitionhistory"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// KeyStart holds the first workflow task (and the sync start response) of a run.
	KeyStart = "start"
	// KeyClose holds every consumer of a replicated run's close (G20): close transfer tasks (parent
	// notification, parent close policy), close visibility, outbound callbacks, result long-polls,
	// retention and archival.
	KeyClose = "close"

	prefixActDispatch   = "act-dispatch/"
	prefixActComplete   = "act-complete/"
	prefixChildDispatch = "child-dispatch/"
	prefixChildComplete = "child-complete/"
)

// ChildDispatchKey holds the start-child transfer task of a replicated child workflow until the
// parent's initiation is confirmed (the child is never created for an intent the parent can lose).
func ChildDispatchKey(initiatedEventID int64) string {
	return prefixChildDispatch + strconv.FormatInt(initiatedEventID, 10)
}

// ChildCompleteKey holds the parent workflow task that reacts to a replicated child's result.
func ChildCompleteKey(initiatedEventID int64) string {
	return prefixChildComplete + strconv.FormatInt(initiatedEventID, 10)
}

// ActDispatchKey holds the activity task of a replicated activity.
func ActDispatchKey(scheduledEventID int64) string {
	return prefixActDispatch + strconv.FormatInt(scheduledEventID, 10)
}

// ActCompleteKey holds the workflow task that reacts to a replicated activity's result.
func ActCompleteKey(scheduledEventID int64) string {
	return prefixActComplete + strconv.FormatInt(scheduledEventID, 10)
}

// MutableState is the subset of mutable state the barrier helpers need.
type MutableState interface {
	GetExecutionInfo() *persistencespb.WorkflowExecutionInfo
	GetCurrentVersion() int64
	NextTransitionCount() int64
}

// NextVersionedTransition is the versioned transition the open transaction of ms will commit as
// (closeTransactionUpdateTransitionHistory: current version, last count + 1).
func NextVersionedTransition(ms MutableState) *persistencespb.VersionedTransition {
	return &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: ms.GetCurrentVersion(),
		TransitionCount:          ms.NextTransitionCount(),
	}
}

// Spec describes a barrier to add.
type Spec struct {
	OnUnavailable enumsspb.SyncReplicationOnUnavailable
	Timeout       time.Duration
	OriginCluster string
	// FailDispatchAfter (activity dispatch only, opt-in): see ReplicationBarrier.fail_dispatch_at.
	FailDispatchAfter time.Duration
}

// AddBarrier records a barrier for the transition the open transaction of ms will commit.
// It must be called inside an active transaction, before CloseTransaction.
func AddBarrier(ms MutableState, key string, spec Spec, now time.Time) *persistencespb.ReplicationBarrier {
	info := ms.GetExecutionInfo()
	if info.ReplicationBarriers == nil {
		info.ReplicationBarriers = make(map[string]*persistencespb.ReplicationBarrier)
	}
	b := &persistencespb.ReplicationBarrier{
		VersionedTransition: NextVersionedTransition(ms),
		Deadline:            timestamppb.New(now.Add(spec.Timeout)),
		OnUnavailable:       spec.OnUnavailable,
		OriginCluster:       spec.OriginCluster,
	}
	if spec.FailDispatchAfter > 0 {
		b.FailDispatchAt = timestamppb.New(now.Add(spec.FailDispatchAfter))
	}
	info.ReplicationBarriers[key] = b
	info.SyncReplicated = true
	return b
}

// SpecOf returns the spec a barrier was created with, with a fresh timeout.
func SpecOf(b *persistencespb.ReplicationBarrier, timeout time.Duration, origin string) Spec {
	return Spec{OnUnavailable: b.GetOnUnavailable(), Timeout: timeout, OriginCluster: origin}
}

// OnActivityClosed moves a replicated activity's dispatch barrier to a completion barrier: the
// workflow task that reacts to the result is held until the passive has the result.
// Must be called inside the active transaction that closes the activity. No-op for activities
// that did not ask for replication. origin is the cluster running that transaction (NOT the
// dispatch barrier's origin: after a failover the close is written by the new active, and a
// completion barrier claiming the old origin would be released there receiver-side, unconfirmed).
func OnActivityClosed(ms MutableState, scheduledEventID int64, timeout time.Duration, now time.Time, origin string) {
	info := ms.GetExecutionInfo()
	b, ok := info.GetReplicationBarriers()[ActDispatchKey(scheduledEventID)]
	if !ok {
		return
	}
	delete(info.ReplicationBarriers, ActDispatchKey(scheduledEventID))
	AddBarrier(ms, ActCompleteKey(scheduledEventID), SpecOf(b, timeout, origin), now)
}

// OnChildClosed moves a replicated child's dispatch barrier to a completion barrier (the parent
// workflow task reacting to the child's result is held). hold=false just drops it (e.g. the child
// never started). No-op for children that did not ask for replication. origin: the cluster running
// the closing transaction (see OnActivityClosed).
func OnChildClosed(ms MutableState, initiatedEventID int64, hold bool, timeout time.Duration, now time.Time, origin string) {
	info := ms.GetExecutionInfo()
	b, ok := info.GetReplicationBarriers()[ChildDispatchKey(initiatedEventID)]
	if !ok {
		return
	}
	delete(info.ReplicationBarriers, ChildDispatchKey(initiatedEventID))
	if hold {
		AddBarrier(ms, ChildCompleteKey(initiatedEventID), SpecOf(b, timeout, origin), now)
	}
}

// ChildTaskBarriers returns the barrier that holds the start of a child workflow, if any.
func ChildTaskBarriers(info *persistencespb.WorkflowExecutionInfo, initiatedEventID int64) []Pending {
	k := ChildDispatchKey(initiatedEventID)
	if b, ok := info.GetReplicationBarriers()[k]; ok {
		return []Pending{{Key: k, Barrier: b}}
	}
	return nil
}

// Pending is a barrier together with its key.
type Pending struct {
	Key     string
	Barrier *persistencespb.ReplicationBarrier
	// Author is set by the gate for a receiving-side barrier that still needs the members other than
	// the author and this cluster (G17 with three or more members): the barrier round trip skips it.
	Author string
}

// WorkflowTaskBarriers returns the barriers that hold the next workflow task: the run's start
// barrier, the completion barriers of replicated activities/children, and the accept/complete
// barriers of replicated updates that hold workflow tasks (UPD-2). Sorted by key.
func WorkflowTaskBarriers(info *persistencespb.WorkflowExecutionInfo) []Pending {
	var out []Pending
	for _, k := range slices.Sorted(maps.Keys(info.GetReplicationBarriers())) {
		if k == KeyStart || strings.HasPrefix(k, prefixActComplete) || strings.HasPrefix(k, prefixChildComplete) ||
			isSignalWorkflowTaskKey(k) || strings.HasPrefix(k, prefixUpdateHold) {
			out = append(out, Pending{Key: k, Barrier: info.GetReplicationBarriers()[k]})
		}
	}
	return out
}

// ActivityTaskBarriers returns the barrier that holds the dispatch of an activity, if any.
func ActivityTaskBarriers(info *persistencespb.WorkflowExecutionInfo, scheduledEventID int64) []Pending {
	k := ActDispatchKey(scheduledEventID)
	if b, ok := info.GetReplicationBarriers()[k]; ok {
		return []Pending{{Key: k, Barrier: b}}
	}
	return nil
}

// ReleaseReason says why a barrier no longer holds its consumers.
type ReleaseReason string

const (
	NotReleased          ReleaseReason = ""
	ReleasedConfirmed    ReleaseReason = "confirmed"
	ReleasedAsync        ReleaseReason = "async"
	ReleasedDeadline     ReleaseReason = "deadline"
	ReleasedReceiverSide ReleaseReason = "receiver"
)

// LocalRelease evaluates every release rule that needs no remote call:
//   - durable ASYNC fallback (async_released),
//   - ASYNC deadline passed (time only moves forward, so this is monotonic),
//   - confirmed (the caller's answer to "every CURRENT member except me confirmed", from memory or
//     the barrier's durable per-member record),
//   - receiving side (G13): the barrier was written by another cluster and the transition is
//     present locally, so it exists on the origin and here.
func LocalRelease(
	b *persistencespb.ReplicationBarrier,
	confirmed bool,
	currentCluster string,
	localHistory []*persistencespb.VersionedTransition,
	now time.Time,
) ReleaseReason {
	return LocalReleaseByAuthor(b, confirmed, currentCluster, b.GetOriginCluster(), localHistory, now)
}

// LocalReleaseByAuthor is LocalRelease with the barrier's AUTHOR given explicitly. Production callers
// derive the author from the barrier's own versioned transition (the cluster that owns its namespace
// failover version: whoever wrote the transition was active at that version), never from a stored
// origin field, so the receiving-side release (G13/G17) is correct by construction for every barrier
// kind, including barriers written after a forced failover.
func LocalReleaseByAuthor(
	b *persistencespb.ReplicationBarrier,
	confirmed bool,
	currentCluster string,
	author string,
	localHistory []*persistencespb.VersionedTransition,
	now time.Time,
) ReleaseReason {
	switch {
	case b.GetAsyncReleased():
		return ReleasedAsync
	case b.GetOnUnavailable() == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC &&
		b.GetDeadline() != nil && !now.Before(b.GetDeadline().AsTime()):
		return ReleasedDeadline
	case confirmed:
		// Only the caller's per-member answer counts (SRV-MEMBER): the legacy durable `confirmed` bool
		// records no members, so it cannot say whether a member that joined later has the transition.
		return ReleasedConfirmed
	case author != "" && author != currentCluster &&
		HasTransition(localHistory, b.GetVersionedTransition()):
		return ReleasedReceiverSide
	default:
		return NotReleased
	}
}

// HasTransition reports whether vt is on the lineage of history at or before its tip.
func HasTransition(history []*persistencespb.VersionedTransition, vt *persistencespb.VersionedTransition) bool {
	if len(history) == 0 || vt == nil {
		return false
	}
	return transitionhistory.StalenessCheck(history, vt) == nil
}

// FormatVT is a short log/metric form of a versioned transition.
func FormatVT(vt *persistencespb.VersionedTransition) string {
	return fmt.Sprintf("%d:%d", vt.GetNamespaceFailoverVersion(), vt.GetTransitionCount())
}

// KeyKind is the metric tag of a barrier key: start, act-dispatch, act-complete or other.
func KeyKind(k string) string {
	switch {
	case k == KeyStart:
		return "start"
	case len(k) > len(prefixActDispatch) && k[:len(prefixActDispatch)] == prefixActDispatch:
		return "act-dispatch"
	case len(k) > len(prefixActComplete) && k[:len(prefixActComplete)] == prefixActComplete:
		return "act-complete"
	case k == KeyClose:
		return "close"
	case strings.HasPrefix(k, prefixChildDispatch):
		return "child-dispatch"
	case strings.HasPrefix(k, prefixChildComplete):
		return "child-complete"
	case k == KeySignal:
		return "signal"
	case strings.HasPrefix(k, prefixSignalDispatch):
		return "signal-dispatch"
	case strings.HasPrefix(k, prefixSignalComplete):
		return "signal-complete"
	case strings.HasPrefix(k, prefixCancelDispatch):
		return "cancel-dispatch"
	case strings.HasPrefix(k, prefixCancelComplete):
		return "cancel-complete"
	case IsUpdateKey(k):
		return "update"
	default:
		return "other"
	}
}

type startSpecKey struct{}

// WithStartSpec carries a start barrier spec into a start path that builds the new run deep inside
// its own API (SignalWithStart). The barrier is recorded on the run the request creates.
func WithStartSpec(ctx context.Context, spec *Spec) context.Context {
	if spec == nil {
		return ctx
	}
	return context.WithValue(ctx, startSpecKey{}, spec)
}

// StartSpecFrom returns the start barrier spec carried by ctx, or nil.
func StartSpecFrom(ctx context.Context) *Spec {
	spec, _ := ctx.Value(startSpecKey{}).(*Spec)
	return spec
}

// CloseBarriers returns the close barrier of a run, if any.
func CloseBarriers(info *persistencespb.WorkflowExecutionInfo) []Pending {
	if b, ok := info.GetReplicationBarriers()[KeyClose]; ok {
		return []Pending{{Key: KeyClose, Barrier: b}}
	}
	return nil
}

// SpecFromRun derives a barrier spec for a run-level barrier (close, next run's start) from the run's
// start barrier (its OnUnavailable mode), defaulting to FAIL (hold).
func SpecFromRun(info *persistencespb.WorkflowExecutionInfo, timeout time.Duration, origin string) Spec {
	mode := enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL
	if b, ok := info.GetReplicationBarriers()[KeyStart]; ok && b.GetOnUnavailable() != enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_UNSPECIFIED {
		mode = b.GetOnUnavailable()
	}
	return Spec{OnUnavailable: mode, Timeout: timeout, OriginCluster: origin}
}
