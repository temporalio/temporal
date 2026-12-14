package matching

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/service/matching/fc"
	"go.temporal.io/server/service/matching/simplelimiter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fcManager struct {
	partition                tqid.Partition
	userDataManager          userDataManager
	rateLimitManager         *rateLimitManager
	readiness                *fc.Readiness
	concurrencyLimitsEnabled dynamicconfig.BoolPropertyFn
	metricsHandler           metrics.Handler // namespace/taskqueue/partition tagged

	// cached values
	nsID                     namespace.ID
	wholeQueueConcurrencyKey string
	localKey                 string
}

func newFCManager(
	partition tqid.Partition,
	userDataManager userDataManager,
	rateLimitManager *rateLimitManager,
	readiness *fc.Readiness,
	concurrencyLimitsEnabled dynamicconfig.BoolPropertyFn,
	metricsHandler metrics.Handler,
) *fcManager {
	m := &fcManager{
		partition:                partition,
		userDataManager:          userDataManager,
		rateLimitManager:         rateLimitManager,
		readiness:                readiness,
		concurrencyLimitsEnabled: concurrencyLimitsEnabled,
		metricsHandler:           metricsHandler,
		nsID:                     namespace.ID(partition.NamespaceId()),
	}
	m.wholeQueueConcurrencyKey = m.wholeQueueConcurrencyLimiterKey()
	m.localKey = m.localLimiterKey()
	return m
}

// TaskReady checks if a task is ready to dispatch using the flow control system, using only
// local information at this phase. On error (not ready), cb will be registered to get a
// callback when it may be ready. On success, a flow control transaction will be registered on
// task.fcTx, it should eventually be Closed. Before dispatching the task the rest of the flow
// control protocol should be followed (see fc.Readiness.NewTx).
func (m *fcManager) TaskReady(task *internalTask, cb fc.ReadinessCallback) error {
	tx := m.readiness.NewTx(m.nsID, task, cb)

	var err error
	if task.isForwarded() {
		// The partition that forwarded this task already did Check, so we shouldn't Check
		// again here. If we successfully match it, we Reserve and Commit here, and pass hints
		// back to the forwarding partition.
		err = tx.SkipCheck()
	} else {
		err = tx.Check()
	}
	if err != nil {
		m.recordBlocked(task, tx, err)
		tx = nil // avoid holding reference to closed tx and limiter state
	}
	task.fcTx = tx // attach to task so we can use it in matching engine
	return err
}

// recordBlocked notes when and why a task was first blocked. Nothing is emitted until the task
// is dispatched (see recordDispatched), so a sync-match attempt that's spooled to the backlog
// after being blocked isn't counted along with the backlog task it becomes.
func (m *fcManager) recordBlocked(task *internalTask, tx *fc.Tx, err error) {
	if task.fcBlockedBy != 0 {
		return
	}
	limiterType := limiterErrorToLimiterType(err)
	if limiterType == enumsspb.LIMITER_TYPE_UNSPECIFIED {
		return
	}
	task.fcBlockedBy = uint8(limiterType)
	task.fcBlockedByFairnessKey = strings.HasPrefix(tx.BlockedLimiterKey(), m.localLimiterFairnessKey(""))
	task.fcBlockedAtMs = uint32(m.readiness.Now().UnixMilli())
}

// recordDispatched records how long a dispatched task was delayed by flow control, if it was
// blocked. It's called once the task is dispatched, not when it passes Check: a task that passes
// Check can still fail to dispatch (e.g. a concurrency Reserve fails), go back to the matcher, and
// be blocked again, and that should count as one delayed dispatch.
func (m *fcManager) recordDispatched(task *internalTask) {
	if task.fcBlockedBy == 0 {
		return
	}
	scope := "queue"
	if task.fcBlockedByFairnessKey {
		scope = "fairness_key"
	}
	// Unsigned subtraction stays correct when the truncated timestamp wraps.
	blockedMs := uint32(m.readiness.Now().UnixMilli()) - task.fcBlockedAtMs
	metrics.FlowControlBlockedLatency.With(m.metricsHandler).Record(
		time.Duration(blockedMs)*time.Millisecond,
		metrics.LimiterTypeTag(enumsspb.LimiterType(task.fcBlockedBy)),
		metrics.LimiterScopeTag(scope),
	)
	task.fcBlockedBy = 0
}

func (m *fcManager) CancelAllCallbacks(cb fc.ReadinessCallback) {
	m.readiness.CancelAllCallbacks(m.nsID, cb)
}

func (m *fcManager) grantEagerTokens(priority *commonpb.Priority, requested int32) int32 {
	if requested <= 0 {
		return 0
	}
	task := newInternalTaskForSyncMatch(&persistencespb.TaskInfo{
		Priority:   priority,
		CreateTime: timestamppb.Now(),
	}, nil, 0, nil)
	err := task.updateLimitersFromConfig(m)
	if err != nil {
		return 0
	}
	if len(task.limiters) == 0 {
		return requested
	}
	// For now, any limiters besides local rate limits are not supported for eager dispatch.
	// TODO(fc): Support full flow control for eager dispatch (e.g. call Reserve here, return
	// limiter refs to history, history calls Commit after committing its own transaction)
	for _, lim := range task.limiters {
		if lim.Type != enumsspb.LIMITER_TYPE_LOCAL_RATE_LIMIT {
			return 0
		}
	}
	// TODO(fc): Consider: optimize this to Check a batch at once instead of once at a time?
	granted := int32(0)
	for ; granted < requested; granted++ {
		tx := m.readiness.NewTx(m.nsID, task, nil)
		if err := tx.Check(); err != nil {
			break
		}
		tx.Close()
	}
	return granted
}

func (m *fcManager) UpdateLimitersFromConfig(limiters []fc.Limiter, task *internalTask) ([]fc.Limiter, error) {
	if task.isPollForwarder() {
		return nil, nil
	}
	task.queueType = m.partition.TaskType()
	// TODO(fc): decide which limiters should apply to query and nexus tasks. Currently they get
	// the same ones as workflow/activity tasks, but their dispatch paths only do Check, not
	// Reserve/Commit/release (see TODO(fc) in matchingEngineImpl).
	var cfg *taskqueuepb.TaskQueueConfig
	var cfgVersion int64
	tqType := m.partition.TaskType()
	// TODO(fc): relax this check for tqType when we support workflow tasks
	if tqType == enumspb.TASK_QUEUE_TYPE_ACTIVITY &&
		// TODO(fc): relax this check for GetComponentRef when we support SAA
		task.event != nil && len(task.event.GetData().GetComponentRef()) == 0 &&
		m.concurrencyLimitsEnabled() {
		userData, _, err := m.userDataManager.GetUserData()
		if err != nil {
			return nil, err
		}
		cfg = userData.GetData().GetPerType()[int32(tqType)].GetConfig()
		cfgVersion = userData.GetVersion()
	}
	limiters = m.updateWholeQueueConcurrencyLimiter(cfg, cfgVersion, limiters)
	limiters = m.updateLocalRateLimiter(limiters, m.rateLimitManager.GetWholeQueueLimit())
	limiters = m.updateFairnessRateLimiter(limiters, task.getPriority())
	return limiters, nil
}

func (m *fcManager) updateWholeQueueConcurrencyLimiter(cfg *taskqueuepb.TaskQueueConfig, cfgVersion int64, limiters []fc.Limiter) []fc.Limiter {
	lim := fc.Limiter{
		Type:   enumsspb.LIMITER_TYPE_CONCURRENCY,
		Key:    m.wholeQueueConcurrencyKey,
		Source: fc.LimiterSourceConfig,
	}
	if limit := cfg.GetQueueConcurrencyLimit().GetConcurrencyLimit(); limit != nil {
		lim.Config = limit
		lim.ConfigVersion = cfgVersion
		return m.addOrUpdateLimiter(lim, limiters)
	}
	return m.removeLimiter(lim, limiters)
}

func (m *fcManager) updateLocalRateLimiter(limiters []fc.Limiter, wholeQueueLimit *simplelimiter.Params) []fc.Limiter {
	lim := fc.Limiter{
		Type:   enumsspb.LIMITER_TYPE_LOCAL_RATE_LIMIT,
		Key:    m.localKey,
		Source: fc.LimiterSourceConfig,
	}
	if wholeQueueLimit == nil || !wholeQueueLimit.Limited() && !wholeQueueLimit.Never() {
		// currently there is always some whole queue limit (after Start), so this is unreachable
		return m.removeLimiter(lim, limiters)
	}
	lim.Config = wholeQueueLimit
	return m.addOrUpdateLimiter(lim, limiters)
}

func (m *fcManager) updateFairnessRateLimiter(limiters []fc.Limiter, pri *commonpb.Priority) []fc.Limiter {
	lim := fc.Limiter{
		Type:   enumsspb.LIMITER_TYPE_LOCAL_RATE_LIMIT,
		Key:    m.localLimiterFairnessKey(pri.GetFairnessKey()),
		Source: fc.LimiterSourceConfig,
	}
	fkeyLimit := m.rateLimitManager.GetPerKeyLimit(pri)
	if !fkeyLimit.Limited() && !fkeyLimit.Never() {
		return m.removeLimiter(lim, limiters)
	}
	lim.Config = &fkeyLimit
	return m.addOrUpdateLimiter(lim, limiters)
}

func (*fcManager) addOrUpdateLimiter(newLim fc.Limiter, limiters []fc.Limiter) []fc.Limiter {
	match := func(l fc.Limiter) bool {
		return l.Key == newLim.Key && l.Type == newLim.Type && l.Source == newLim.Source
	}
	if i := slices.IndexFunc(limiters, match); i >= 0 {
		// we found the one we previously set, update config
		limiters[i].Config = newLim.Config
		limiters[i].ConfigVersion = newLim.ConfigVersion
		return limiters
	} else if len(limiters) >= fc.MaxLimiters {
		// We get here if we already have the maximum number of limiters set and we also try
		// to add another from config. This should be an error, but it's quite awkward to
		// handle an error at our call sites. Even if we could "handle" the error, the behavior
		// would be to either drop the task or to block it forever, both of which are not
		// good. Ideally we should detect and surface this at a higher level. For now, at this
		// level, we just ignore the new limiter.
		// TODO(fc): surface this error at a higher level somehow
		return limiters
	}
	return append(limiters, newLim)
}

func (*fcManager) removeLimiter(oldLim fc.Limiter, limiters []fc.Limiter) []fc.Limiter {
	match := func(l fc.Limiter) bool {
		return l.Key == oldLim.Key && l.Type == oldLim.Type && l.Source == oldLim.Source
	}
	return slices.DeleteFunc(limiters, match)
}

func (m *fcManager) wholeQueueConcurrencyLimiterKey() string {
	// the "/0" at the end is for future extension for sharding limiters
	return fmt.Sprintf("wholequeue/%s/%d/0", m.partition.TaskQueue().Name(), m.partition.TaskType())
}

func (m *fcManager) localLimiterKey() string {
	partition := 0
	if normal, ok := m.partition.(*tqid.NormalPartition); ok {
		partition = normal.PartitionId()
	}
	name := m.partition.TaskQueue().Name()
	// Prefix the queue name with its length so slashes in queue names and fairness keys cannot collide.
	return fmt.Sprintf("lim/%d/%d/%d/%s", m.partition.TaskType(), partition, len(name), name)
}

func (m *fcManager) localLimiterFairnessKey(fkey string) string {
	return "fk" + m.localKey + "/" + fkey
}

// isFlowControlBlocked returns true if err is a Reserve failure from a concurrency limiter. A
// task that fails Reserve should go back to the matcher: the Reserve response already updated
// the readiness cache, so it will block in Check until the limiter has slots again.
func isFlowControlBlocked(err error) bool {
	_, ok := errors.AsType[*serviceerrors.FlowControlBlocked](err)
	return ok
}

func limiterErrorToLimiterType(err error) enumsspb.LimiterType {
	switch {
	case errors.Is(err, fc.ErrConcurrencyBlocked):
		return enumsspb.LIMITER_TYPE_CONCURRENCY
	case errors.Is(err, fc.ErrLocalLimiterBlocked):
		return enumsspb.LIMITER_TYPE_LOCAL_RATE_LIMIT
	default:
		return enumsspb.LIMITER_TYPE_UNSPECIFIED
	}
}

func limiterErrorToSyncMatchOutcome(err error) syncMatchOutcome {
	switch {
	case errors.Is(err, fc.ErrConcurrencyBlocked):
		return syncMatchConcurrencyLimited
	case errors.Is(err, fc.ErrLocalLimiterBlocked):
		return syncMatchRateLimited
	default:
		return syncMatchUnspecified
	}
}

// The "-bin" suffix instructs grpc to base64-encode the value, so we can use binary.
const limiterHintsTrailerName = "fchints-bin"

// setLimiterHintsTrailer sends hints back to a partition that forwarded a task to us.
func setLimiterHintsTrailer(ctx context.Context, hints []*taskqueuespb.LimiterHint) error {
	if len(hints) == 0 {
		return nil
	}
	b, err := proto.Marshal(&taskqueuespb.LimiterHints{Hints: hints})
	if err != nil {
		return err
	}
	return grpc.SetTrailer(ctx, metadata.Pairs(limiterHintsTrailerName, string(b)))
}

// getLimiterHintsFromTrailer parses hints from a trailer received from a forwarding rpc.
// Hints are advisory, so malformed hints are treated as absent.
func getLimiterHintsFromTrailer(trailer metadata.MD) []*taskqueuespb.LimiterHint {
	vals := trailer.Get(limiterHintsTrailerName)
	if len(vals) == 0 {
		return nil
	}
	var hints taskqueuespb.LimiterHints
	if err := proto.Unmarshal([]byte(vals[0]), &hints); err != nil {
		return nil
	}
	return hints.GetHints()
}
