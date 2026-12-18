package syncreplication

import (
	"context"
	"errors"
	"fmt"
	"sync"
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

// confirmedCache is the in-memory record of transitions the passive confirmed. It is an
// optimization only: losing it (restart) re-runs the barrier, whose fast path answers from the
// passive's own state. A confirmed fact never becomes false (the passive never deletes on a
// barrier pull), so entries never need invalidation; the cache is bounded and evicts FIFO.
type confirmedCache struct {
	mu    sync.Mutex
	max   int
	set   map[string]struct{}
	order []string
}

func newConfirmedCache(maxEntries int) *confirmedCache {
	return &confirmedCache{max: maxEntries, set: make(map[string]struct{})}
}

func (c *confirmedCache) has(k string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.set[k]
	return ok
}

func (c *confirmedCache) add(k string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.set[k]; ok {
		return
	}
	c.set[k] = struct{}{}
	c.order = append(c.order, k)
	for len(c.order) > c.max {
		delete(c.set, c.order[0])
		c.order = c.order[1:]
	}
}

func (c *confirmedCache) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.set)
}

func (c *confirmedCache) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.set = make(map[string]struct{})
	c.order = nil
}

// The cache and singleflight group are process-wide; keys include the cluster name so that
// in-process multi-cluster tests don't share confirmations.
var (
	cache  = newConfirmedCache(200_000)
	flight singleflight.Group
)

// ResetConfirmedCacheForTest drops every in-memory confirmation (simulates a restart).
func ResetConfirmedCacheForTest() { cache.reset() }

func cacheKey(cluster string, key definition.WorkflowKey, vt *persistencespb.VersionedTransition) string {
	return fmt.Sprintf("%s|%s|%s|%s|%s", cluster, key.NamespaceID, key.WorkflowID, key.RunID, FormatVT(vt))
}

// IsConfirmed reports whether the passive confirmed vt of the run (in-memory record).
func IsConfirmed(cluster string, key definition.WorkflowKey, vt *persistencespb.VersionedTransition) bool {
	return cache.has(cacheKey(cluster, key, vt))
}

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
	k := cacheKey(req.CurrentCluster, req.Key, req.VT)
	if cache.has(k) {
		return enumsspb.ENSURE_REPLICATED_RESULT_OK, nil
	}
	passives := PassiveClusters(req.Namespace, req.Key.WorkflowID, req.CurrentCluster)
	if len(passives) == 0 {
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
	v, err, shared := flight.Do(k, func() (any, error) {
		start := time.Now()
		nsTag := metrics.NamespaceTag(req.Namespace.Name().String())
		result := enumsspb.ENSURE_REPLICATED_RESULT_OK
		var firstErr error
		for _, passive := range passives {
			metrics.SyncReplicationBarrierRequests.With(metricsHandler).Record(1, nsTag)
			r, err := ensureOne(ctx, clients, passive, req)
			if err != nil && firstErr == nil {
				firstErr = err
			}
			if r != enumsspb.ENSURE_REPLICATED_RESULT_OK {
				result = r
			}
			metrics.SyncReplicationBarrierResult.With(metricsHandler).Record(1, nsTag, metrics.StringTag("result", r.String()))
		}
		metrics.SyncReplicationBarrierLatency.With(metricsHandler).Record(time.Since(start), nsTag)
		detail := ""
		if firstErr != nil {
			detail = firstErr.Error()
		}
		logDecision(logger, decision{event: "active.barrier", key: req.Key, vt: req.VT, purpose: req.Purpose,
			latency: time.Since(start), result: result.String(), detail: detail})
		if result == enumsspb.ENSURE_REPLICATED_RESULT_OK {
			// Crash/deadline window between "passive confirmed" and "active recorded it".
			if err := fault(ctx, req.CurrentCluster, ActiveAfterOKBeforeCache, req.Key.NamespaceID, req.Key); err != nil {
				return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, err
			}
			cache.add(k)
			rescheduler.confirmed(req.Key.NamespaceID)
		}
		return result, firstErr
	})
	r, _ := v.(enumsspb.EnsureReplicatedResult)
	if shared {
		logDecision(logger, decision{event: "active.barrier", key: req.Key, vt: req.VT, purpose: req.Purpose,
			result: r.String(), detail: "result shared with concurrent barrier callers (singleflight)"})
	}
	if r == enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED {
		r = enumsspb.ENSURE_REPLICATED_RESULT_ERROR
	}
	return r, err
}

func ensureOne(ctx context.Context, clients RemoteAdminClients, passive string, req EnsureRequest) (enumsspb.EnsureReplicatedResult, error) {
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
	return resp.GetResult(), nil
}
