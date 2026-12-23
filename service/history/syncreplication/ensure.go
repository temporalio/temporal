package syncreplication

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"golang.org/x/sync/singleflight"
)

// confirmedCache is the in-memory record of which MEMBER confirmed which transition (SRV-MEMBER).
// Entries are keyed by (requester cluster, run, VT, confirming member): a confirmation is a fact
// about one member, never about "the passives" as a whole, so a confirmation collected while the
// namespace's replica set was {B} can never satisfy a barrier after C joins. Release decisions
// recompute "every CURRENT member except me (and the author, G17) confirmed" at gate time.
//
// It is an optimization only: losing it (restart) re-runs the barrier, whose fast path answers from
// the passive's own state. A confirmed fact never becomes false (the passive never deletes on a
// barrier pull), so entries need no invalidation. The cache is lock-striped (all shards of a host
// share it) and each stripe evicts FIFO from a fixed ring (no per-op allocation).
type confirmKey struct {
	requester, namespaceID, workflowID, runID, member string
	version, count                                    int64
}

const confirmStripes = 64

type confirmStripe struct {
	mu   sync.Mutex
	set  map[confirmKey]struct{}
	ring []confirmKey
	next int
	full bool
}

type confirmedCache struct {
	stripes [confirmStripes]confirmStripe
	n       atomic.Int64 // entries, for the gauge (no stripe locks on the hot path)
}

func newConfirmedCache(maxEntries int) *confirmedCache {
	c := &confirmedCache{}
	per := max(maxEntries/confirmStripes, 1)
	for i := range c.stripes {
		c.stripes[i].set = make(map[confirmKey]struct{}, per)
		c.stripes[i].ring = make([]confirmKey, per)
	}
	return c
}

func (c *confirmedCache) stripe(k confirmKey) *confirmStripe {
	// FNV-1a over the run id and transition count: cheap and spreads one workflow's transitions.
	h := uint32(2166136261)
	for i := 0; i < len(k.runID); i++ {
		h = (h ^ uint32(k.runID[i])) * 16777619
	}
	h = (h ^ uint32(k.count)) * 16777619
	return &c.stripes[h%confirmStripes]
}

func (c *confirmedCache) has(k confirmKey) bool {
	s := c.stripe(k)
	s.mu.Lock()
	_, ok := s.set[k]
	s.mu.Unlock()
	return ok
}

func (c *confirmedCache) add(k confirmKey) {
	s := c.stripe(k)
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.set[k]; ok {
		return
	}
	if s.full {
		delete(s.set, s.ring[s.next])
	} else {
		c.n.Add(1)
	}
	s.ring[s.next] = k
	s.set[k] = struct{}{}
	s.next++
	if s.next == len(s.ring) {
		s.next, s.full = 0, true
	}
}

func (c *confirmedCache) size() int { return int(c.n.Load()) }

func (c *confirmedCache) reset() {
	for i := range c.stripes {
		s := &c.stripes[i]
		s.mu.Lock()
		s.set = make(map[confirmKey]struct{}, len(s.ring))
		s.next, s.full = 0, false
		s.mu.Unlock()
	}
	c.n.Store(0)
}

// The cache and singleflight group are process-wide; keys include the requester cluster name so
// that in-process multi-cluster tests don't share confirmations.
var (
	cache  = newConfirmedCache(200_000)
	flight singleflight.Group
)

// ResetConfirmedCacheForTest drops every in-memory confirmation (simulates a restart).
func ResetConfirmedCacheForTest() { cache.reset(); ResetBreakerForTest() }

func confirmKeyOf(requester string, key definition.WorkflowKey, vt *persistencespb.VersionedTransition, member string) confirmKey {
	return confirmKey{requester: requester, namespaceID: key.NamespaceID, workflowID: key.WorkflowID, runID: key.RunID,
		member: member, version: vt.GetNamespaceFailoverVersion(), count: vt.GetTransitionCount()}
}

// MemberConfirmed reports whether member confirmed vt of the run to requester (in-memory record).
func MemberConfirmed(requester string, key definition.WorkflowKey, vt *persistencespb.VersionedTransition, member string) bool {
	return cache.has(confirmKeyOf(requester, key, vt, member))
}

// RequiredConfirmers returns the members of the namespace's CURRENT replica set (per ns, which the
// caller must read fresh from the registry) that must confirm a transition before requester releases
// it: every member except requester itself and, when given, the transition's author (G17: the author
// had it when it wrote it).
func RequiredConfirmers(ns *namespace.Namespace, workflowID, requester, author string) []string {
	var out []string
	for _, c := range ns.ClusterNames(workflowID) {
		if c != requester && c != author {
			out = append(out, c)
		}
	}
	return out
}

// IsConfirmed reports whether every required member of the namespace's current replica set confirmed
// vt of the run, from memory or from the barrier's durable per-member record (durable may be nil).
// author excludes the transition's author ("" = none). An empty requirement is NOT a confirmation
// (the caller decides what an unreplicated namespace means).
func IsConfirmed(requester string, ns *namespace.Namespace, key definition.WorkflowKey, vt *persistencespb.VersionedTransition,
	durable []string, author string) bool {
	if ns == nil {
		return false
	}
	required := 0
	for _, m := range ns.ClusterNames(key.WorkflowID) {
		if m == requester || m == author {
			continue
		}
		required++
		if !slices.Contains(durable, m) && !MemberConfirmed(requester, key, vt, m) {
			return false
		}
	}
	return required > 0
}

// ConfirmedMembers returns the members of required that confirmed vt (in memory), for the durable record.
func ConfirmedMembers(requester string, key definition.WorkflowKey, vt *persistencespb.VersionedTransition, required []string) []string {
	var out []string
	for _, m := range required {
		if MemberConfirmed(requester, key, vt, m) {
			out = append(out, m)
		}
	}
	return out
}

// memberBreaker suppresses EnsureReplicated RPCs to a member whose last calls failed at the transport
// level (unreachable, timed out) for a short, growing cooldown (PERF-BREAKER). It never releases
// anything: a suppressed call is an ERROR answer, so the consumer stays held exactly as if the RPC had
// failed. It bounds the load a slow or dead passive receives from thousands of held consumers (each
// held queue task would otherwise spend a worker for up to the RPC timeout per retry) at the cost of
// at most one cooldown (<= breakerMaxCooldown) of extra release latency after the member recovers.
type memberBreaker struct {
	mu    sync.Mutex
	state map[string]*breakerState
}

type breakerState struct {
	failures  int
	openUntil time.Time
	probing   bool
	prober    bool // a background prober runs for this member (PERF-4 requirement 1)
	// probe is the reachability call the prober sends, refreshed by EVERY caller that sees the member
	// unreachable (INV-BREAKER). The state is process-global and outlives the caller whose clients
	// opened it (in-process service restart, shard close): a prober pinned to its first caller's clients
	// keeps failing through a closed RPC factory while the member is reachable, and since FAIL starts
	// are rejected before commit and held tasks skip Ensure while the member is unreachable, nothing else
	// would ever close the breaker.
	probe func(context.Context) error
	// demand is when a caller last needed this member's verdict; a prober without demand for
	// breakerProberIdle stops (bounded leak) and the next caller starts a fresh one.
	demand time.Time
}

const (
	breakerBaseCooldown = 100 * time.Millisecond
	breakerMaxCooldown  = 2 * time.Second
)

var breaker = &memberBreaker{state: make(map[string]*breakerState)}

func breakerKey(requester, namespaceID, member string) string {
	return requester + "|" + namespaceID + "|" + member
}

// allow reports whether a call to the member may be sent now. While open, it lets exactly one probe
// through once the cooldown has passed.
func (b *memberBreaker) allow(k string, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.state[k]
	if st == nil || st.failures == 0 {
		return true
	}
	if now.Before(st.openUntil) || st.probing {
		return false
	}
	st.probing = true
	return true
}

// recordWithProbe is record plus, once the member counts as unreachable, a background prober that
// half-opens the breaker ON ITS OWN (PERF-4 requirement 1): with FAIL-only traffic every new request is
// rejected before commit and nothing else would ever probe the member, so the breaker would never
// close. The prober sends a cheap reachability call every cooldown and closes the breaker on success.
func (b *memberBreaker) recordWithProbe(k string, transportErr bool, now time.Time, probe func(context.Context) error) {
	b.record(k, transportErr, now)
	if !transportErr || probe == nil {
		return
	}
	b.ensureProber(k, probe, now)
}

// ensureProber registers probe as the CURRENT reachability call for an unreachable member (latest
// caller wins: its clients are live) and starts a prober if none runs. No-op for a reachable member.
func (b *memberBreaker) ensureProber(k string, probe func(context.Context) error, now time.Time) {
	b.mu.Lock()
	st := b.state[k]
	if st == nil || st.failures < unreachableAfter {
		b.mu.Unlock()
		return
	}
	st.probe = probe
	st.demand = now
	start := !st.prober
	if start {
		st.prober = true
	}
	b.mu.Unlock()
	if start {
		go b.probeLoop(k, st)
	}
}

func (b *memberBreaker) probeLoop(k string, mine *breakerState) {
	for {
		b.mu.Lock()
		st := b.state[k]
		if st != mine || st.failures == 0 {
			b.mu.Unlock()
			return // closed (or state reset) meanwhile: a new state gets its own prober
		}
		if time.Since(st.demand) > time.Duration(breakerProberIdle.Load()) {
			st.prober = false // nobody needs this member's verdict: stop; the next caller restarts one
			b.mu.Unlock()
			return
		}
		wait := time.Until(st.openUntil)
		b.mu.Unlock()
		if wait > 0 {
			time.Sleep(wait)
		}
		b.mu.Lock()
		probe := st.probe // re-read: a later caller may have registered live clients
		b.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), breakerProbeTimeout)
		err := probe(ctx)
		cancel()
		b.record(k, err != nil, time.Now())
		if err == nil {
			return
		}
	}
}

// probeVia is the reachability call to member through clients (any answer closes the breaker).
func probeVia(clients RemoteAdminClients, member string) func(context.Context) error {
	return func(ctx context.Context) error {
		client, err := clients.GetRemoteAdminClient(member)
		if err != nil {
			return err
		}
		_, err = client.DescribeCluster(ctx, &adminservice.DescribeClusterRequest{})
		return err
	}
}

// breakerProberIdle bounds a prober's life without demand (no caller saw the member unreachable).
var breakerProberIdle atomic.Int64 // time.Duration; default defaultBreakerProberIdle

const defaultBreakerProberIdle = 30 * time.Second

func init() { breakerProberIdle.Store(int64(defaultBreakerProberIdle)) }

const breakerProbeTimeout = 2 * time.Second

func (b *memberBreaker) record(k string, transportErr bool, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.state[k]
	if !transportErr {
		if st != nil {
			delete(b.state, k)
		}
		return
	}
	if st == nil {
		if len(b.state) > 10_000 {
			b.state = make(map[string]*breakerState) // bounded; losing state only costs extra RPCs
		}
		st = &breakerState{}
		b.state[k] = st
	}
	st.failures++
	st.probing = false
	cooldown := min(breakerBaseCooldown<<min(st.failures-1, 5), breakerMaxCooldown)
	st.openUntil = now.Add(cooldown)
}

// ResetBreakerForTest forgets every member's failures.
func ResetBreakerForTest() {
	breaker.mu.Lock()
	breaker.state = make(map[string]*breakerState)
	breaker.mu.Unlock()
}

// errMemberBusy is the ERROR of a call that found the member's in-flight budget full (PERF-4).
var errMemberBusy = errors.New("sync replication: too many EnsureReplicated calls in flight to this member; retry")

// errMemberCoolingDown is the ERROR of a call suppressed by the breaker.
var errMemberCoolingDown = errors.New("sync replication: member recently unreachable; EnsureReplicated suppressed for a short cooldown")

// RemoteAdminClients resolves admin clients of remote clusters.
type RemoteAdminClients interface {
	GetRemoteAdminClient(cluster string) (adminservice.AdminServiceClient, error)
}

// EnsureRequest is one barrier round trip from the active cluster.
type EnsureRequest struct {
	Namespace      *namespace.Namespace
	Key            definition.WorkflowKey
	ArchetypeID    uint32
	VT             *persistencespb.VersionedTransition
	CurrentRunID   string // requester's current run for the workflow id (G15); may equal Key.RunID
	CurrentCluster string
	Timeout        time.Duration
	Purpose        string // barrier key ("start", "act-dispatch/5", ...), for logs
	// Author, when set, is the cluster that wrote VT (receiving-side release, G17). It is never asked:
	// it had the transition when it wrote it.
	Author string
	// NoWait: never queue for a per-member in-flight slot (queue tasks; PERF-4). The call fails fast
	// and the task retries with backoff.
	NoWait bool
}

// ErrNoPassive is returned when the namespace has no other cluster to confirm with.
var ErrNoPassive = errors.New("namespace is not replicated to another cluster")

// PassiveClusters returns the clusters (other than current) that must confirm.
func PassiveClusters(ns *namespace.Namespace, workflowID, current string) []string {
	var out []string
	for _, c := range ns.ClusterNames(workflowID) {
		if c != current {
			out = append(out, c)
		}
	}
	return out
}

// Ensure asks every passive cluster to confirm req.VT. It returns OK only when all confirm, and
// then records the confirmation in memory. Concurrent calls for the same transition share one
// round trip.
func Ensure(
	ctx context.Context,
	clients RemoteAdminClients,
	metricsHandler metrics.Handler,
	logger log.Logger,
	req EnsureRequest,
) (enumsspb.EnsureReplicatedResult, error) {
	// Members of the CURRENT replica set (req.Namespace) that still have to confirm VT. Members that
	// already confirmed it (per-member record) are not asked again, so a member that joined later
	// (migration / passive migration) is the only one asked.
	var missing []string
	for _, m := range req.Namespace.ClusterNames(req.Key.WorkflowID) {
		if m != req.CurrentCluster && m != req.Author && !MemberConfirmed(req.CurrentCluster, req.Key, req.VT, m) {
			missing = append(missing, m)
		}
	}
	if len(missing) == 0 {
		// Every required member already confirmed, or there is none (single member, F-HO-6): held
		// consumers of the namespace can be re-evaluated now (liveness driver after the member list shrinks).
		rescheduler.confirmed(req.Key.NamespaceID)
		return enumsspb.ENSURE_REPLICATED_RESULT_OK, nil
	}
	// Only a cluster that believes it is active (per its OWN namespace view) issues EnsureReplicated.
	// A passive/standby/demoted cluster would get NOT_ACTIVE forever (load + log noise); its held
	// consumers are released receiver-side once the active's transition arrives (TLA activeOnlyEnsure).
	if req.Namespace.ActiveClusterName(namespace.RoutingKey{ID: req.Key.WorkflowID}) != req.CurrentCluster {
		metrics.SyncReplicationBarrierSkippedNotActive.With(metricsHandler).Record(1, metrics.NamespaceTag(req.Namespace.Name().String()))
		logDecision(logger, decision{event: "active.barrier", key: req.Key, vt: req.VT, purpose: req.Purpose,
			result: enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE.String(),
			detail: "this cluster is not active in its own namespace view: no EnsureReplicated issued"})
		return enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, nil
	}
	// The flight key includes the members asked: callers with different replica-set views never share
	// a result (a caller that must also hear from C never takes an OK that only B gave).
	flightKey := req.CurrentCluster + "|" + req.Key.NamespaceID + "|" + req.Key.WorkflowID + "|" + req.Key.RunID + "|" +
		FormatVT(req.VT) + "|" + strings.Join(missing, ",")
	// The shared round trip must not die with whichever caller happened to start it: it runs on a
	// context detached from the caller's cancellation and bounded by the RPC timeout; each caller
	// still returns as soon as its own context ends.
	flightCtx := ctx
	if req.Timeout > 0 {
		flightCtx = context.WithoutCancel(ctx)
	}
	ch := flight.DoChan(flightKey, func() (any, error) {
		start := time.Now()
		nsTag := metrics.NamespaceTag(req.Namespace.Name().String())
		results := make([]enumsspb.EnsureReplicatedResult, len(missing))
		errs := make([]error, len(missing))
		var wg sync.WaitGroup
		for i, passive := range missing {
			metrics.SyncReplicationBarrierRequests.With(metricsHandler).Record(1, nsTag)
			if len(missing) == 1 {
				results[i], errs[i] = ensureOne(flightCtx, clients, passive, req)
				continue
			}
			wg.Go(func() { results[i], errs[i] = ensureOne(flightCtx, clients, passive, req) })
		}
		wg.Wait()
		result := enumsspb.ENSURE_REPLICATED_RESULT_OK
		var firstErr error
		for i := range missing {
			r := results[i]
			if errs[i] != nil && firstErr == nil {
				firstErr = errs[i]
			}
			metrics.SyncReplicationBarrierResult.With(metricsHandler).Record(1, nsTag, metrics.StringTag("result", r.String()))
			if r != enumsspb.ENSURE_REPLICATED_RESULT_OK {
				result = r
			}
		}
		metrics.SyncReplicationBarrierLatency.With(metricsHandler).Record(time.Since(start), nsTag)
		detail := ""
		if firstErr != nil {
			detail = firstErr.Error()
		}
		logDecision(logger, decision{event: "active.barrier", key: req.Key, vt: req.VT, purpose: req.Purpose,
			latency: time.Since(start), result: result.String(), detail: detail})
		// Crash/deadline window between "passive confirmed" and "active recorded it".
		if result == enumsspb.ENSURE_REPLICATED_RESULT_OK {
			if err := fault(flightCtx, req.CurrentCluster, ActiveAfterOKBeforeCache, req.Key.NamespaceID, req.Key); err != nil {
				return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, err
			}
		}
		// Per-member record: every member that answered OK is recorded, even if another did not (its
		// next attempt only asks the rest).
		for i, passive := range missing {
			if results[i] == enumsspb.ENSURE_REPLICATED_RESULT_OK {
				cache.add(confirmKeyOf(req.CurrentCluster, req.Key, req.VT, passive))
			}
		}
		if result == enumsspb.ENSURE_REPLICATED_RESULT_OK {
			rescheduler.confirmed(req.Key.NamespaceID)
		}
		return result, firstErr
	})
	var res singleflight.Result
	select {
	case res = <-ch:
	case <-ctx.Done():
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, ctx.Err()
	}
	r, _ := res.Val.(enumsspb.EnsureReplicatedResult)
	if res.Shared {
		logDecision(logger, decision{event: "active.barrier", key: req.Key, vt: req.VT, purpose: req.Purpose,
			result: r.String(), detail: "result shared with concurrent barrier callers (singleflight)"})
	}
	if r == enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED {
		r = enumsspb.ENSURE_REPLICATED_RESULT_ERROR
	}
	return r, res.Err
}

func ensureOne(ctx context.Context, clients RemoteAdminClients, passive string, req EnsureRequest) (enumsspb.EnsureReplicatedResult, error) {
	bk := breakerKey(req.CurrentCluster, req.Key.NamespaceID, passive)
	if !breaker.allow(bk, time.Now()) {
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, errMemberCoolingDown
	}
	slotCtx, cancel := context.WithTimeout(ctx, max(req.Timeout, 10*time.Millisecond))
	release, ok := acquireMember(slotCtx, req.CurrentCluster, passive, req.NoWait)
	cancel()
	if !ok {
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, errMemberBusy
	}
	defer release()
	r, err := ensureCall(ctx, clients, passive, req)
	// Only transport-level failures (no answer) open the breaker; any answer, even NOT_READY or ERROR
	// for this run, proves the member is reachable.
	breaker.recordWithProbe(bk, err != nil, time.Now(), probeVia(clients, passive))
	return r, err
}

func ensureCall(ctx context.Context, clients RemoteAdminClients, passive string, req EnsureRequest) (enumsspb.EnsureReplicatedResult, error) {
	client, err := clients.GetRemoteAdminClient(passive)
	if err != nil {
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, err
	}
	if req.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, req.Timeout)
		defer cancel()
	}
	currentRunID := req.CurrentRunID
	if currentRunID == req.Key.RunID {
		currentRunID = ""
	}
	sent := time.Now()
	resp, err := client.EnsureReplicated(ctx, &adminservice.EnsureReplicatedRequest{
		NamespaceId:           req.Key.NamespaceID,
		Execution:             executionOf(req.Key),
		ArchetypeId:           req.ArchetypeID,
		VersionedTransition:   req.VT,
		RequesterCluster:      req.CurrentCluster,
		RequesterCurrentRunId: currentRunID,
	})
	if err != nil {
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, err
	}
	if resp.GetResult() == enumsspb.ENSURE_REPLICATED_RESULT_OK {
		roundTrips.observe(passive, time.Since(sent)) // RT-1: adaptive per-attempt floor
	}
	return resp.GetResult(), nil
}
