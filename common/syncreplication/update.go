// Update helpers: tagging replicated Workflow Updates (phase 2).
package syncreplication

import (
	"strings"
	"time"

	updatepb "go.temporal.io/api/update/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
)

const (
	// prefixUpdateHold tags a replicated update whose latest accept/complete transition also holds the
	// run's next workflow task (decision UPD-2 A).
	prefixUpdateHold = "upd/"
	// prefixUpdateNoHold tags a replicated update that only holds its client responses (UPD-2 B).
	prefixUpdateNoHold = "updr/"
)

// UpdateKey is the barrier key of a replicated update. hold selects whether the barrier also holds the
// run's next workflow task.
func UpdateKey(updateID string, hold bool) string {
	if hold {
		return prefixUpdateHold + updateID
	}
	return prefixUpdateNoHold + updateID
}

// IsUpdateKey reports whether k is an update barrier key (either kind).
func IsUpdateKey(k string) bool {
	return strings.HasPrefix(k, prefixUpdateHold) || strings.HasPrefix(k, prefixUpdateNoHold)
}

// FindUpdateBarrier returns the barrier of a replicated update (nil if the update was not replicated).
func FindUpdateBarrier(info *persistencespb.WorkflowExecutionInfo, updateID string) (string, *persistencespb.ReplicationBarrier) {
	for _, hold := range []bool{true, false} {
		k := UpdateKey(updateID, hold)
		if b, ok := info.GetReplicationBarriers()[k]; ok {
			return k, b
		}
	}
	return "", nil
}

// UpdateOptions returns the replication options carried by an update request (its Input.Header).
func UpdateOptions(req *updatepb.Request) (Options, bool, error) {
	return FromHeader(req.GetInput().GetHeader())
}

// OnUpdateAccepted tags the transition that accepts a replicated update. Must be called inside the
// active transaction that writes UPDATE_ACCEPTED. req is the accepted request (nil when the request is
// in an earlier UPDATE_ADMITTED event, i.e. a reapplied update: not tagged).
func OnUpdateAccepted(ms MutableState, updateID string, req *updatepb.Request, hold bool, defTimeout time.Duration, origin string, now time.Time) bool {
	opts, ok, err := UpdateOptions(req)
	if err != nil || !ok {
		return false
	}
	AddBarrier(ms, UpdateKey(updateID, hold), Spec{
		OnUnavailable: opts.OnUnavailableEnum(),
		Timeout:       opts.Timeout(defTimeout),
		OriginCluster: origin,
	}, now)
	return true
}

// OnUpdateCompleted moves a replicated update's barrier to the transition that completes it (the
// outcome). No-op for updates that were not tagged at acceptance. origin is the cluster running the
// completing transaction (after a failover that is the new active, not the accept's origin; same rule
// as OnActivityClosed).
func OnUpdateCompleted(ms MutableState, updateID string, defTimeout time.Duration, now time.Time, origin string) {
	k, b := FindUpdateBarrier(ms.GetExecutionInfo(), updateID)
	if b == nil {
		return
	}
	AddBarrier(ms, k, SpecOf(b, defTimeout, origin), now)
}
