package workers

import (
	"container/list"
	"encoding/json"
	"hash/maphash"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	otellog "go.opentelemetry.io/otel/log"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/cache"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/primitives"
	"go.uber.org/fx"
)

// listWorkersPageToken is the cursor for paginating ListWorkers results.
type listWorkersPageToken struct {
	// LastWorkerInstanceKey is the WorkerInstanceKey of the last worker returned in the previous page.
	// The next page will return workers with keys > this value.
	LastWorkerInstanceKey string `json:"l"`
}

type (
	// entry wraps a WorkerHeartbeat along with its namespace and eviction metadata.
	entry struct {
		nsID                namespace.ID
		hb                  *workerpb.WorkerHeartbeat
		lastSeen            time.Time
		elem                *list.Element
		isSystemWorker      bool
		lastMetricsEmitTime time.Time
	}
	// nsEntries holds all worker entries for a single namespace.
	nsEntries struct {
		name    namespace.Name
		workers map[string]*entry
	}
	// bucket holds part of the keyspace: a map from namespace → entries,
	// plus a recency list for eviction.
	bucket struct {
		mu          sync.Mutex
		versionedMu sync.Mutex
		namespaces  map[namespace.ID]*nsEntries
		order       *list.List // front = oldest, back = newest
	}

	heartbeatGroupKey struct {
		namespaceID namespace.ID
		group       string
	}

	// registryImpl implements Registry interface. It contains all worker heartbeats.
	// It partitions the keyspace into buckets and enforces TTL and capacity.
	// Eviction runs in the background.
	registryImpl struct {
		buckets                    []*bucket // buckets for partitioning the keyspace
		heartbeatVersions          cache.StoppableCache
		maxItemsFn                 dynamicconfig.IntPropertyFn      // dynamic config for maximum entries
		ttlFn                      dynamicconfig.DurationPropertyFn // dynamic config for entry TTL
		minEvictAgeFn              dynamicconfig.DurationPropertyFn // dynamic config for minimum evict age
		evictionIntervalFn         dynamicconfig.DurationPropertyFn // dynamic config for eviction interval
		total                      atomic.Int64                     // atomic counter of total entries
		quit                       chan struct{}                    // channel to signal shutdown of the eviction loop
		seed                       maphash.Seed                     // seed for the hasher, used to ensure consistent hashing
		metricsHandler             metrics.Handler                  // metrics handler for recording registry metrics
		metricsEmitter             *workerMetricsEmitter            // emitter for heartbeat-derived metrics
		eventLogger                otellog.Logger                   // OTEL logger for wide events
		enableWorkerConfigEvents   dynamicconfig.BoolPropertyFnWithNamespaceFilter
		enableWorkerMetricsEvents  dynamicconfig.BoolPropertyFnWithNamespaceFilter
		workerMetricsEventInterval dynamicconfig.DurationPropertyFnWithNamespaceFilter
		onExpired                  func(namespace.ID, *workerpb.WorkerHeartbeat)
	}

	// RegistryParams contains all parameters for creating a worker registry.
	RegistryParams struct {
		NumBuckets                 dynamicconfig.IntPropertyFn
		TTL                        dynamicconfig.DurationPropertyFn
		MinEvictAge                dynamicconfig.DurationPropertyFn
		MaxItems                   dynamicconfig.IntPropertyFn
		EvictionInterval           dynamicconfig.DurationPropertyFn
		MetricsHandler             metrics.Handler
		MetricsConfig              WorkerMetricsConfig
		EventLogger                otellog.Logger
		EnableWorkerConfigEvents   dynamicconfig.BoolPropertyFnWithNamespaceFilter
		EnableWorkerMetricsEvents  dynamicconfig.BoolPropertyFnWithNamespaceFilter
		WorkerMetricsEventInterval dynamicconfig.DurationPropertyFnWithNamespaceFilter
		// OnExpired, if set, is called with the last heartbeat of each worker evicted because its heartbeats stopped.
		OnExpired func(namespace.ID, *workerpb.WorkerHeartbeat)
	}
)

func newBucket() *bucket {
	return &bucket{
		namespaces: make(map[namespace.ID]*nsEntries),
		order:      list.New(),
	}
}

// upsertHeartbeats inserts or refreshes a WorkerHeartbeat under the given namespace.
// Returns the count of added and removed entries separately, and the heartbeats
// from workers not previously seen by this registry (first heartbeat from that worker).
// Also returns heartbeats eligible for metrics event emission.
// Workers with WORKER_STATUS_SHUTDOWN are immediately removed from the registry.
func (b *bucket) upsertHeartbeats(
	nsID namespace.ID,
	nsName namespace.Name,
	principal *commonpb.Principal,
	heartbeats []*workerpb.WorkerHeartbeat,
	enableMetricsEvents bool,
	metricsEventInterval time.Duration,
) (added int64, removed int64, heartbeatsFromNewWorkers, heartbeatsToEmitMetricsFor []*workerpb.WorkerHeartbeat) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()

	ns, ok := b.namespaces[nsID]
	if !ok {
		ns = &nsEntries{name: nsName, workers: make(map[string]*entry)}
		b.namespaces[nsID] = ns
	}
	ns.name = nsName

	for _, hb := range heartbeats {
		key := hb.WorkerInstanceKey

		// If worker is shutting down, remove it immediately
		if hb.Status == enumspb.WORKER_STATUS_SHUTDOWN {
			if e, exists := ns.workers[key]; exists {
				b.order.Remove(e.elem)
				delete(ns.workers, key)
				removed++
			}
			continue
		}

		isSystemWorker := isSystemWorker(principal, hb.GetTaskQueue())

		// Normal upsert
		e, exists := ns.workers[key]
		if exists {
			e.hb = hb
			e.lastSeen = now
			e.isSystemWorker = isSystemWorker
			b.order.MoveToBack(e.elem)
		} else {
			e = &entry{
				nsID:           nsID,
				hb:             hb,
				lastSeen:       now,
				isSystemWorker: isSystemWorker,
			}
			e.elem = b.order.PushBack(e)
			ns.workers[key] = e
			added++
			heartbeatsFromNewWorkers = append(heartbeatsFromNewWorkers, hb)
		}
		if enableMetricsEvents && (e.lastMetricsEmitTime.IsZero() || now.Sub(e.lastMetricsEmitTime) >= metricsEventInterval) {
			e.lastMetricsEmitTime = now
			heartbeatsToEmitMetricsFor = append(heartbeatsToEmitMetricsFor, hb)
		}
	}

	return added, removed, heartbeatsFromNewWorkers, heartbeatsToEmitMetricsFor
}

// filterWorkers returns all WorkerHeartbeats in a namespace
// for which predicate(hb) returns true. System workers are excluded
// unless includeSystemWorkers is true.
func (b *bucket) filterWorkers(
	nsID namespace.ID,
	includeSystemWorkers bool,
	predicate func(*workerpb.WorkerHeartbeat) bool,
) []*workerpb.WorkerHeartbeat {
	b.mu.Lock()
	defer b.mu.Unlock()

	ns := b.namespaces[nsID]
	if ns == nil {
		return nil
	}
	out := make([]*workerpb.WorkerHeartbeat, 0, len(ns.workers))
	for _, e := range ns.workers {
		if !includeSystemWorkers && e.isSystemWorker {
			continue
		}
		if predicate(e.hb) {
			out = append(out, e.hb)
		}
	}
	return out
}

func (b *bucket) getWorkerHeartbeat(nsID namespace.ID, workerInstanceKey string) (*workerpb.WorkerHeartbeat, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	ns, ok := b.namespaces[nsID]
	if !ok {
		return nil, serviceerror.NewNamespaceNotFound(nsID.String())
	}

	e, exists := ns.workers[workerInstanceKey]
	if !exists {
		return nil, serviceerror.NewNotFoundf("Worker %s not found", workerInstanceKey)
	}

	return e.hb, nil
}

// evictByTTL removes entries older than expireBefore from this bucket.
// Returns the removed entries.
func (b *bucket) evictByTTL(expireBefore time.Time) []*entry {
	var removed []*entry
	b.mu.Lock()
	defer b.mu.Unlock()

	for {
		front := b.order.Front()
		if front == nil {
			break
		}
		e := front.Value.(*entry) //nolint:revive
		if !e.lastSeen.Before(expireBefore) {
			break
		}
		b.order.Remove(front)
		if ns := b.namespaces[e.nsID]; ns != nil {
			delete(ns.workers, e.hb.WorkerInstanceKey)
		}
		removed = append(removed, e)
	}
	return removed
}

func (b *bucket) evictByCapacity(threshold time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	front := b.order.Front()
	if front == nil {
		return false
	}

	e := front.Value.(*entry) //nolint:revive
	if !e.lastSeen.Before(threshold) {
		return false
	}
	b.order.Remove(front)
	if ns := b.namespaces[e.nsID]; ns != nil {
		delete(ns.workers, e.hb.WorkerInstanceKey)
	}
	return true
}

// NewRegistry creates a workers heartbeat registry with the given parameters.
func NewRegistry(lc fx.Lifecycle, params RegistryParams) Registry {
	m := newRegistryImpl(params)
	lc.Append(fx.StartStopHook(m.Start, m.Stop))
	return m
}

func newRegistryImpl(params RegistryParams) *registryImpl {
	m := &registryImpl{
		buckets:                    make([]*bucket, params.NumBuckets()),
		heartbeatVersions:          cache.New(max(1, params.MaxItems()), &cache.Options{TTL: params.TTL()}),
		maxItemsFn:                 params.MaxItems,
		ttlFn:                      params.TTL,
		minEvictAgeFn:              params.MinEvictAge,
		evictionIntervalFn:         params.EvictionInterval,
		seed:                       maphash.MakeSeed(),
		quit:                       make(chan struct{}),
		metricsHandler:             params.MetricsHandler,
		eventLogger:                params.EventLogger,
		enableWorkerConfigEvents:   params.EnableWorkerConfigEvents,
		enableWorkerMetricsEvents:  params.EnableWorkerMetricsEvents,
		workerMetricsEventInterval: params.WorkerMetricsEventInterval,
		onExpired:                  params.OnExpired,
		metricsEmitter: &workerMetricsEmitter{
			handler:     params.MetricsHandler,
			config:      params.MetricsConfig,
			eventLogger: params.EventLogger,
		},
	}

	for i := range m.buckets {
		m.buckets[i] = newBucket()
	}
	return m
}

// bucketFor hashes the namespace to select a bucket.
func (m *registryImpl) getBucket(nsID namespace.ID) *bucket {
	var h maphash.Hash
	h.SetSeed(m.seed)
	h.WriteString(nsID.String()) //nolint:revive
	hs := h.Sum64()
	idx := int(hs % uint64(len(m.buckets)))

	return m.buckets[idx]
}

// upsertHeartbeat records or refreshes a WorkerHeartbeat under the given namespace.
// New entries increment the global counter.
func (m *registryImpl) upsertHeartbeats(nsID namespace.ID, nsName namespace.Name, principal *commonpb.Principal, heartbeats []*workerpb.WorkerHeartbeat) {
	b := m.getBucket(nsID)
	enableMetricsEvents := m.enableWorkerMetricsEvents != nil && m.enableWorkerMetricsEvents(nsName.String())
	var metricsEventInterval time.Duration
	if enableMetricsEvents {
		metricsEventInterval = m.workerMetricsEventInterval(nsName.String())
		enableMetricsEvents = metricsEventInterval > 0
	}
	added, removed, heartbeatsFromNewWorkers, heartbeatsToEmitMetricsFor := b.upsertHeartbeats(nsID, nsName, principal, heartbeats, enableMetricsEvents, metricsEventInterval)
	m.total.Add(added - removed)
	if added > 0 {
		metrics.WorkerRegistryWorkersAdded.With(m.metricsHandler).Record(added)
	}
	if removed > 0 {
		metrics.WorkerRegistryWorkersRemoved.With(m.metricsHandler).Record(removed)
	}
	m.recordUtilizationMetric()
	// Emit config events only for newly seen workers, outside the bucket lock.
	if m.enableWorkerConfigEvents != nil && m.enableWorkerConfigEvents(nsName.String()) {
		for _, hb := range heartbeatsFromNewWorkers {
			emitWorkerConfigEvent(m.eventLogger, nsName, hb)
		}
	}
	for _, hb := range heartbeatsToEmitMetricsFor {
		m.metricsEmitter.emitWorkerMetricsEvent(nsName, hb)
	}
}

// recordUtilizationMetric records the overall capacity utilization ratio.
func (m *registryImpl) recordUtilizationMetric() {
	maxItems := int64(m.maxItemsFn())
	utilization := float64(m.total.Load()) / float64(maxItems)
	metrics.WorkerRegistryCapacityUtilizationMetric.With(m.metricsHandler).Record(utilization)
}

// recordEvictionMetric sets the eviction metric based on current capacity state.
// Assumes EvictByCapacity has already been called.
func (m *registryImpl) recordEvictionMetric() {
	maxItems := int64(m.maxItemsFn())
	if m.total.Load() > maxItems {
		// Still over capacity - eviction failed
		metrics.WorkerRegistryEvictionBlockedByAgeMetric.With(m.metricsHandler).Record(1)
	} else {
		// Back under capacity - clear the issue
		metrics.WorkerRegistryEvictionBlockedByAgeMetric.With(m.metricsHandler).Record(0)
	}
}

// recordWorkerCountMetric emits a gauge per namespace. When a namespace moves to a different
// matching node, the old node's gauge goes stale until its entries are evicted (up to TTL).
// Use max by (namespace) when querying to get the correct value.
func (m *registryImpl) recordWorkerCountMetric() {
	for _, b := range m.buckets {
		b.mu.Lock()
		for _, ns := range b.namespaces {
			if len(ns.workers) == 0 {
				continue
			}
			metrics.WorkerRegistryWorkerCount.With(m.metricsHandler).
				Record(float64(len(ns.workers)), metrics.NamespaceTag(string(ns.name)))
		}
		b.mu.Unlock()
	}
}

// filterWorkers returns all WorkerHeartbeats in a namespace
// for which predicate(hb) returns true. System workers are excluded
// unless includeSystemWorkers is true.
func (m *registryImpl) filterWorkers(
	nsID namespace.ID,
	includeSystemWorkers bool,
	predicate func(*workerpb.WorkerHeartbeat) bool,
) []*workerpb.WorkerHeartbeat {
	b := m.getBucket(nsID)

	if b == nil {
		return nil
	}
	return b.filterWorkers(nsID, includeSystemWorkers, predicate)
}

// evictLoop periodically triggers TTL and capacity-based eviction.
func (m *registryImpl) evictLoop() {
	for {
		select {
		case <-time.After(m.evictionIntervalFn()):
			m.evictByTTL()
			m.evictByCapacity()
			m.recordUtilizationMetric()
			m.recordWorkerCountMetric()
		case <-m.quit:
			return
		}
	}
}

// evictByTTL removes expired entries across all buckets.
func (m *registryImpl) evictByTTL() {
	ttl := m.ttlFn()
	expireBefore := time.Now().Add(-ttl)
	var expired []*entry
	for _, b := range m.buckets {
		expired = append(expired, b.evictByTTL(expireBefore)...)
	}
	if removed := int64(len(expired)); removed > 0 {
		m.total.Add(-removed)
		metrics.WorkerRegistryWorkersRemoved.With(m.metricsHandler).Record(removed)
	}
	if m.onExpired != nil && len(expired) > 0 {
		go func() {
			for _, e := range expired {
				m.onExpired(e.nsID, e.hb)
			}
		}()
	}
}

// evictByCapacity removes entries older than MinEvictAge until under capacity.
func (m *registryImpl) evictByCapacity() {
	defer m.recordEvictionMetric()

	maxItems := int64(m.maxItemsFn())
	minEvictAge := m.minEvictAgeFn()

	// Keep evicting until we are under capacity. In each iteration, we remove one entry from each
	// bucket for fairness.
	for m.total.Load() > maxItems {
		removedAny := false
		threshold := time.Now().Add(-minEvictAge)

		for _, b := range m.buckets {
			if m.total.Load() <= maxItems {
				return
			}
			if b.evictByCapacity(threshold) {
				removedAny = true
				m.total.Add(-1)
				metrics.WorkerRegistryWorkersRemoved.With(m.metricsHandler).Record(1)
			}
		}

		// To avoid infinite loops, we break if we didn't remove any entries in this iteration.
		if !removedAny {
			break
		}
	}
}

// Start begins the background eviction process.
func (m *registryImpl) Start() {
	go m.evictLoop()
}

// Stop halts background eviction.
func (m *registryImpl) Stop() {
	close(m.quit)
	m.heartbeatVersions.Stop()
}

func (m *registryImpl) RecordWorkerHeartbeats(nsID namespace.ID, nsName namespace.Name, principal *commonpb.Principal, workerHeartbeat []*workerpb.WorkerHeartbeat) {
	m.upsertHeartbeats(nsID, nsName, principal, workerHeartbeat)
	m.metricsEmitter.emit(nsID, nsName, workerHeartbeat)
}

func (m *registryImpl) RecordVersionedWorkerHeartbeats(
	nsID namespace.ID,
	nsName namespace.Name,
	principal *commonpb.Principal,
	group string,
	version int64,
	heartbeats []*workerpb.WorkerHeartbeat,
) {
	b := m.getBucket(nsID)
	b.versionedMu.Lock()
	defer b.versionedMu.Unlock()

	key := heartbeatGroupKey{namespaceID: nsID, group: group}
	if latest, ok := m.heartbeatVersions.Get(key).(int64); ok && latest >= version {
		return
	}
	m.RecordWorkerHeartbeats(nsID, nsName, principal, heartbeats)
	m.heartbeatVersions.Put(key, version)
}

func buildQueryPredicate(nsID namespace.ID, query string) (func(*workerpb.WorkerHeartbeat) bool, error) {
	if query == "" {
		return func(_ *workerpb.WorkerHeartbeat) bool { return true }, nil
	}
	queryEngine, err := newWorkerQueryEngine(nsID.String(), query)
	if err != nil {
		return nil, err
	}
	return func(heartbeat *workerpb.WorkerHeartbeat) bool {
		result, err := queryEngine.EvaluateWorker(heartbeat)
		return err == nil && result
	}, nil
}

func (m *registryImpl) ListWorkers(nsID namespace.ID, params ListWorkersParams) (ListWorkersResponse, error) {
	predicate, err := buildQueryPredicate(nsID, params.Query)
	if err != nil {
		return ListWorkersResponse{}, err
	}
	workers := m.filterWorkers(nsID, params.IncludeSystemWorkers, predicate)
	return paginateWorkers(workers, params.PageSize, params.NextPageToken)
}

func (m *registryImpl) CountWorkers(nsID namespace.ID, query string, includeSystemWorkers bool) (int64, error) {
	predicate, err := buildQueryPredicate(nsID, query)
	if err != nil {
		return 0, err
	}
	// Reuses filterWorkers (collects the full slice) for simplicity since the registry is in-memory.
	workers := m.filterWorkers(nsID, includeSystemWorkers, predicate)
	return int64(len(workers)), nil
}

// paginateWorkers applies cursor-based pagination to a list of workers.
// Workers are sorted by WorkerInstanceKey for deterministic ordering.
// Returns the paginated slice and a token for the next page (nil if no more pages).
func paginateWorkers(workers []*workerpb.WorkerHeartbeat, pageSize int, nextPageToken []byte) (ListWorkersResponse, error) {
	if len(workers) == 0 {
		return ListWorkersResponse{Workers: workers}, nil
	}

	// If pagination is not requested, return all workers without sorting.
	if pageSize == 0 && len(nextPageToken) == 0 {
		return ListWorkersResponse{Workers: workers}, nil
	}

	// Sort by WorkerInstanceKey for deterministic pagination
	slices.SortFunc(workers, func(a, b *workerpb.WorkerHeartbeat) int {
		return strings.Compare(a.WorkerInstanceKey, b.WorkerInstanceKey)
	})

	// Decode page token to find the cursor
	var cursor string
	if len(nextPageToken) > 0 {
		var token listWorkersPageToken
		if err := json.Unmarshal(nextPageToken, &token); err != nil {
			return ListWorkersResponse{}, serviceerror.NewInvalidArgument("invalid next_page_token")
		}
		cursor = token.LastWorkerInstanceKey
	}

	// Find the starting index using binary search (O(log n))
	startIdx := 0
	if cursor != "" {
		// BinarySearchFunc returns the index where cursor would be inserted.
		// We want the first worker with key > cursor.
		startIdx, _ = slices.BinarySearchFunc(workers, cursor, func(worker *workerpb.WorkerHeartbeat, target string) int {
			return strings.Compare(worker.WorkerInstanceKey, target)
		})
		// If exact match found, move past it to get first key > cursor
		if startIdx < len(workers) && workers[startIdx].WorkerInstanceKey == cursor {
			startIdx++
		}
		// If we've gone past the end, return empty
		if startIdx >= len(workers) {
			return ListWorkersResponse{}, nil
		}
	}

	// Apply page size (0 means no limit)
	endIdx := len(workers)
	if pageSize > 0 {
		endIdx = min(startIdx+pageSize, len(workers))
	}

	result := workers[startIdx:endIdx]

	// Generate next page token if there are more results
	var newNextPageToken []byte
	if endIdx < len(workers) {
		token := listWorkersPageToken{
			LastWorkerInstanceKey: result[len(result)-1].WorkerInstanceKey,
		}
		newNextPageToken, _ = json.Marshal(token)
	}

	return ListWorkersResponse{
		Workers:       result,
		NextPageToken: newNextPageToken,
	}, nil
}

func (m *registryImpl) DescribeWorker(nsID namespace.ID, workerInstanceKey string) (*workerpb.WorkerHeartbeat, error) {
	b := m.getBucket(nsID)
	if b == nil {
		return nil, serviceerror.NewNotFoundf("namespace not found: %s", nsID.String())
	}
	return b.getWorkerHeartbeat(nsID, workerInstanceKey)
}

// isSystemWorker determines if a worker is a system worker.
// If a principal is available, it checks whether the principal identifies
// the Temporal server itself (type="temporal"). Otherwise, it falls back to
// checking the task queue name prefix.
func isSystemWorker(principal *commonpb.Principal, taskQueue string) bool {
	if principal != nil {
		return principal.GetType() == authorization.InternalPrincipalType
	}
	return primitives.IsInternalTaskQueue(taskQueue)
}
