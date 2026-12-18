package syncreplication

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	historyi "go.temporal.io/server/service/history/interfaces"
)

// Overload protection (PERF-4). None of these rules release or confirm anything; each one only
// decides to stop waiting (post-commit: Unconfirmed / the ASYNC fallback path) or to treat the passive
// as degraded before commit (the same advisory pre-commit choice as the control-plane health signal,
// design §5.1-5.2: a stale or pessimistic view costs availability, never correctness).
//
//   - Waiter budget: at most maxWaiters API replies per host wait for confirmations at once. Past it,
//     a reply does not wait (FAIL: Unconfirmed; ASYNC: fallback), and new requests see the passive as
//     degraded (FAIL: ReplicationUnavailable before commit; ASYNC: untagged).
//   - In-flight budget per (requester, member): at most maxInflightPerMember EnsureReplicated calls at
//     once. Queue tasks (held-task re-drive, e.g. on heal) never queue for a slot: they fail fast and
//     retry with backoff, so a heal cannot starve normal traffic. API waiters queue until their deadline.
//   - Unreachable member: the breaker (PERF-3) has seen >= unreachableAfter consecutive transport
//     failures: new requests see the passive as degraded.
//   - Deadline: an API wait never outlives its barrier timeout (+ waitEpsilon).

const (
	defaultMaxWaiters           = 2000
	defaultMaxInflightPerMember = 256
	unreachableAfter            = 3
	waitEpsilon                 = 50 * time.Millisecond
)

var (
	activeWaiters atomic.Int64
	maxWaiters    atomic.Int64
	inflight      = struct {
		sync.Mutex
		sem map[string]chan struct{}
	}{sem: make(map[string]chan struct{})}
	maxInflightPerMember atomic.Int64
)

func init() {
	maxWaiters.Store(defaultMaxWaiters)
	maxInflightPerMember.Store(defaultMaxInflightPerMember)
}

// SetOverloadLimitsForTest overrides the budgets; zero restores the defaults.
func SetOverloadLimitsForTest(waiters, perMember int64) {
	if waiters <= 0 {
		waiters = defaultMaxWaiters
	}
	if perMember <= 0 {
		perMember = defaultMaxInflightPerMember
	}
	maxWaiters.Store(waiters)
	maxInflightPerMember.Store(perMember)
	inflight.Lock()
	inflight.sem = make(map[string]chan struct{})
	inflight.Unlock()
}

func memberSem(requester, member string) chan struct{} {
	k := requester + "|" + member
	inflight.Lock()
	defer inflight.Unlock()
	s, ok := inflight.sem[k]
	if !ok {
		s = make(chan struct{}, maxInflightPerMember.Load())
		inflight.sem[k] = s
	}
	return s
}

// acquireMember takes an in-flight slot for one EnsureReplicated to member. noWait: fail at once when
// full (queue tasks). Otherwise wait until ctx ends.
func acquireMember(ctx context.Context, requester, member string, noWait bool) (func(), bool) {
	s := memberSem(requester, member)
	select {
	case s <- struct{}{}:
		return func() { <-s }, true
	default:
	}
	if noWait {
		return nil, false
	}
	select {
	case s <- struct{}{}:
		return func() { <-s }, true
	case <-ctx.Done():
		return nil, false
	}
}

func acquireWaiter() (func(), bool) {
	if activeWaiters.Add(1) > maxWaiters.Load() {
		activeWaiters.Add(-1)
		return nil, false
	}
	return func() { activeWaiters.Add(-1) }, true
}

// memberUnreachable reports whether the breaker has seen enough consecutive transport failures from
// member to treat it as unreachable.
func memberUnreachable(requester, namespaceID, member string) bool {
	breaker.mu.Lock()
	defer breaker.mu.Unlock()
	st := breaker.state[breakerKey(requester, namespaceID, member)]
	return st != nil && st.failures >= unreachableAfter
}

// memberUnreachableVia is memberUnreachable for a caller holding LIVE clients: when the member counts
// as unreachable it (re)arms the breaker's prober with these clients (INV-BREAKER), so the gate that
// rejects on "unreachable" is always backed by a probe that can see the member come back.
func memberUnreachableVia(clients RemoteAdminClients, requester, namespaceID, member string) bool {
	if !memberUnreachable(requester, namespaceID, member) {
		return false
	}
	breaker.ensureProber(breakerKey(requester, namespaceID, member), probeVia(clients, member), time.Now())
	return true
}

// PassiveDegraded is the pre-commit "is the passive degraded?" view (advisory, §5.1): the control
// plane's signal, OR a required member this host currently sees as unreachable, OR this host's waiter
// budget exhausted. Request-id dedupe still runs before it (G14).
func PassiveDegraded(shard historyi.ShardContext, nsEntry *namespace.Namespace, workflowID string) (bool, string) {
	if !shard.GetConfig().SyncReplicationPassiveHealthy(nsEntry.Name().String()) {
		return true, "control-plane health signal"
	}
	if activeWaiters.Load() >= maxWaiters.Load() {
		metrics.SyncReplicationOverload.With(shard.GetMetricsHandler()).Record(1, metrics.StringTag("reason", "waiter-budget"))
		return true, "sync replication waiter budget exhausted on this host"
	}
	current := shard.GetClusterMetadata().GetCurrentClusterName()
	view := CurrentView(shard, nsEntry)
	for _, m := range view.ClusterNames(workflowID) {
		if m != current && memberUnreachableVia(shard, current, nsEntry.ID().String(), m) {
			metrics.SyncReplicationOverload.With(shard.GetMetricsHandler()).Record(1, metrics.StringTag("reason", "member-unreachable"))
			return true, "member " + m + " is unreachable from this host"
		}
	}
	return false, ""
}

// waitConfirmed runs the barrier for req until OK, ZOMBIE, demotion, or deadline, and never past
// deadline + waitEpsilon (requirement: honour the client's timeout). It holds no workflow or shard
// lock (callers run it after their transaction returned). ctxErr is the caller's own context error,
// when that ended the wait.
func waitConfirmed(ctx context.Context, shard historyi.ShardContext, handler metrics.Handler, req EnsureRequest,
	deadline time.Time) (result enumsspb.EnsureReplicatedResult, ctxErr error) {
	result, _, ctxErr = waitConfirmedShed(ctx, shard, handler, req, deadline)
	return result, ctxErr
}

// waitConfirmedShed is waitConfirmed that also reports whether the wait was SHED by the waiter budget
// (no wait at all). A caller that would answer ASYNC_FALLBACK on a shed wait must first write the
// durable async_released marker; if it cannot, it answers Unconfirmed (PERF-4 requirement 4).
func waitConfirmedShed(ctx context.Context, shard historyi.ShardContext, handler metrics.Handler, req EnsureRequest,
	deadline time.Time) (result enumsspb.EnsureReplicatedResult, shed bool, ctxErr error) {
	releaseWaiter, ok := acquireWaiter()
	if !ok {
		metrics.SyncReplicationOverload.With(handler).Record(1, metrics.StringTag("reason", "waiter-budget"))
		// One look at the in-memory record only; no waiting.
		if IsConfirmed(req.CurrentCluster, req.Namespace, req.Key, req.VT, nil, req.Author) {
			return enumsspb.ENSURE_REPLICATED_RESULT_OK, true, nil
		}
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, true, nil
	}
	defer releaseWaiter()
	wctx, cancel := context.WithDeadline(ctx, deadline.Add(waitEpsilon))
	defer cancel()
	nsName := req.Namespace.Name().String()
	backoff := 25 * time.Millisecond
	result = enumsspb.ENSURE_REPLICATED_RESULT_ERROR
	for attempt := 0; ; attempt++ {
		remaining := time.Until(deadline)
		if remaining <= 0 && attempt > 0 {
			return result, false, nil
		}
		// Always make at least one attempt (a dedupe retry must re-run the barrier), bounded by the
		// request's own deadline.
		r := req
		// Re-read the replica set on every attempt (handover-live M3): a member removed (or added) while
		// this request waits is taken into account at once, instead of waiting out the timeout.
		r.Namespace = CurrentView(shard, req.Namespace)
		// RT-1: adaptive per-attempt cap max(cfg, 3*EWMA RTT + 250ms), bounded by the caller's budget.
		r.Timeout = AttemptTimeout(remaining, shard.GetConfig().SyncReplicationEnsureRPCTimeout(nsName), r.Namespace, req.Key.WorkflowID, req.CurrentCluster)
		result, _ = Ensure(wctx, shard, handler, shard.GetLogger(), r)
		if result == enumsspb.ENSURE_REPLICATED_RESULT_OK || result == enumsspb.ENSURE_REPLICATED_RESULT_ZOMBIE ||
			!ActiveHere(shard, req.Key.NamespaceID, req.Key.WorkflowID) {
			return result, false, nil
		}
		sleep := min(backoff, time.Until(deadline))
		if sleep <= 0 {
			return result, false, nil
		}
		select {
		case <-ctx.Done():
			return enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED, false, ctx.Err()
		case <-wctx.Done():
			return result, false, nil
		case <-time.After(sleep):
		}
		backoff = min(backoff*2, 400*time.Millisecond)
	}
}

// replyDeadline is the barrier deadline of an API reply: arrival + the request's timeout, so the reply
// never comes later than timeoutMs + waitEpsilon after the request arrived (PERF-4). A zero arrival
// (callers that do not plan, e.g. polls) counts from now. Every attempt still makes at least one
// barrier round trip (waitConfirmed), so a dedupe retry always re-runs the barrier.
func replyDeadline(arrival time.Time, timeout time.Duration) time.Time {
	if arrival.IsZero() {
		arrival = time.Now()
	}
	return arrival.Add(timeout)
}

// MembersUnreachable reports whether EVERY member that would have to confirm (current view, minus
// self) is currently unreachable from this host (breaker, >= unreachableAfter transport failures). Held
// consumers then skip all per-attempt work (current-run lookup, Ensure) and retry with backoff: a held
// task retry against a dead passive costs a map lookup, not a persistence read (isoctl-v1 C3 waves).
func MembersUnreachable(shard historyi.ShardContext, nsEntry *namespace.Namespace, workflowID string) bool {
	current := shard.GetClusterMetadata().GetCurrentClusterName()
	view := CurrentView(shard, nsEntry)
	if view == nil {
		return false
	}
	required := 0
	for _, m := range view.ClusterNames(workflowID) {
		if m == current {
			continue
		}
		required++
		if !memberUnreachableVia(shard, current, view.ID().String(), m) {
			return false
		}
	}
	return required > 0
}
