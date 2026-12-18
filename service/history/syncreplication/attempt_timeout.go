package syncreplication

import (
	"sync"
	"time"

	"go.temporal.io/server/common/namespace"
)

// RT-1 (redteam): a per-attempt EnsureReplicated deadline shorter than one pull round trip
// (EnsureReplicated + SyncWorkflowState + apply ~= 2 x RTT + apply) wastes every attempt: the attempt
// times out, its deadline propagates to the passive and cancels the pull. The configured
// history.syncReplicationEnsureRPCTimeout is therefore only a lower bound for the attempt cap; the cap
// is raised to the observed floor 3 x EWMA(successful round trip) + 250ms per passive cluster. Callers
// with their own budget (client starts, signals, updates) still never wait past it.

const (
	rttEWMAAlpha     = 0.2
	attemptFloorBase = 250 * time.Millisecond
	attemptFloorMult = 3
	// maxAttemptFloor keeps a pathological sample from pinning executor goroutines for minutes.
	maxAttemptFloor = 30 * time.Second
)

type rttTracker struct {
	mu   sync.Mutex
	ewma map[string]time.Duration
}

var roundTrips = &rttTracker{ewma: make(map[string]time.Duration)}

// observe records the latency of a successful (OK) EnsureReplicated round trip to passive.
func (t *rttTracker) observe(passive string, d time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	cur, ok := t.ewma[passive]
	if !ok {
		t.ewma[passive] = d
		return
	}
	t.ewma[passive] = time.Duration((1-rttEWMAAlpha)*float64(cur) + rttEWMAAlpha*float64(d))
}

// floor is the smallest per-attempt deadline that can fit a pull round trip to every passive.
func (t *rttTracker) floor(passives []string) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	var f time.Duration
	for _, p := range passives {
		if e, ok := t.ewma[p]; ok {
			f = max(f, attemptFloorMult*e+attemptFloorBase)
		}
	}
	return min(f, maxAttemptFloor)
}

func (t *rttTracker) reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ewma = make(map[string]time.Duration)
}

// AttemptCap is the per-attempt EnsureReplicated deadline: the configured timeout, raised to the
// observed round-trip floor of the namespace's passives.
func AttemptCap(configured time.Duration, ns *namespace.Namespace, workflowID, current string) time.Duration {
	return max(configured, roundTrips.floor(PassiveClusters(ns, workflowID, current)))
}

// AttemptTimeout bounds one attempt by the caller's remaining budget and AttemptCap.
func AttemptTimeout(remaining, configured time.Duration, ns *namespace.Namespace, workflowID, current string) time.Duration {
	return min(max(remaining, 100*time.Millisecond), AttemptCap(configured, ns, workflowID, current))
}
