package shard

import (
	"context"
	"fmt"
	"sync"

	"github.com/google/uuid"
	otellog "go.opentelemetry.io/otel/log"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common/cache"
	"go.temporal.io/server/common/callbacks"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/finalizer"
	"go.temporal.io/server/common/future"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/resourcetest"
	"go.temporal.io/server/common/softassert"
	test "go.temporal.io/server/common/testing"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/events"
	"go.temporal.io/server/service/history/hsm"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tasks"
	"go.uber.org/mock/gomock"
)

type ContextTest struct {
	*ContextImpl

	Resource *resourcetest.Test

	MockEventsCache *events.MockCache
}

var _ historyi.ShardContext = (*ContextTest)(nil)

func NewTestContextWithTimeSource(
	ctrl *gomock.Controller,
	shardInfo *persistencespb.ShardInfo,
	config *configs.Config,
	timeSource clock.TimeSource,
	eventLogger ...otellog.Logger,
) *ContextTest {
	result := NewTestContext(ctrl, shardInfo, config, eventLogger...)
	result.timeSource = timeSource
	result.taskKeyManager.generator.timeSource = timeSource
	result.Resource.TimeSource = timeSource
	return result
}

func NewTestContext(
	ctrl *gomock.Controller,
	shardInfo *persistencespb.ShardInfo,
	config *configs.Config,
	eventLogger ...otellog.Logger,
) *ContextTest {
	var logger otellog.Logger
	if len(eventLogger) > 0 {
		logger = eventLogger[0]
	}
	resourceTest := resourcetest.NewTest(ctrl, primitives.HistoryService)
	eventsCache := events.NewMockCache(ctrl)
	shard := newTestContext(
		resourceTest,
		eventsCache,
		ContextConfigOverrides{
			ShardInfo:   shardInfo,
			Config:      config,
			EventLogger: logger,
		},
	)
	return &ContextTest{
		Resource:        resourceTest,
		ContextImpl:     shard,
		MockEventsCache: eventsCache,
	}
}

type ContextConfigOverrides struct {
	ShardInfo        *persistencespb.ShardInfo
	Config           *configs.Config
	Registry         namespace.Registry
	ClusterMetadata  cluster.Metadata
	ExecutionManager persistence.ExecutionManager
	EventLogger      otellog.Logger
}

type StubContext struct {
	ContextTest
	engine historyi.Engine
}

func NewStubContext(
	ctrl *gomock.Controller,
	overrides ContextConfigOverrides,
	engine historyi.Engine,
) *StubContext {
	resourceTest := resourcetest.NewTest(ctrl, primitives.HistoryService)
	eventsCache := events.NewMockCache(ctrl)
	shard := newTestContext(resourceTest, eventsCache, overrides)

	result := &StubContext{
		ContextTest: ContextTest{
			Resource:        resourceTest,
			ContextImpl:     shard,
			MockEventsCache: eventsCache,
		},
		engine: engine,
	}
	return result
}

func newTestContext(t *resourcetest.Test, eventsCache events.Cache, config ContextConfigOverrides) *ContextImpl {
	hostInfoProvider := t.GetHostInfoProvider()
	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	if config.ShardInfo.QueueStates == nil {
		config.ShardInfo.QueueStates = make(map[int32]*persistencespb.QueueState)
	}
	registry := config.Registry
	if registry == nil {
		registry = t.GetNamespaceRegistry()
	}
	clusterMetadata := config.ClusterMetadata
	if clusterMetadata == nil {
		clusterMetadata = t.GetClusterMetadata()
	}
	executionManager := config.ExecutionManager
	if executionManager == nil {
		executionManager = t.ExecutionMgr
	}
	taskCategoryRegistry := tasks.NewDefaultTaskCategoryRegistry()
	taskCategoryRegistry.AddCategory(tasks.CategoryArchival)

	// A real shard context always has an owner unique to that instance.
	owner := fmt.Sprintf("test-shard-owner-%v-%v", config.ShardInfo.GetShardId(), uuid.NewString())
	if configured := config.ShardInfo.GetOwner(); configured != "" {
		owner = configured
	}

	// Tests that attach completion callbacks need the shard to hand out a validator. The
	// shared test limits apply; tests needing their own call SetCallbackValidator. Building
	// only fails when a limit getter is unset, which the shared config never leaves nil.
	callbackValidator, err := callbacks.NewValidator(test.NewCallbacksValidatorConfig(), nil)
	if err != nil {
		softassert.Fail(t.GetLogger(), "failed to build a callbacks validator for the test shard context", tag.Error(err))
	}

	ctx := &ContextImpl{
		shardID:             config.ShardInfo.GetShardId(),
		owner:               owner,
		stringRepr:          fmt.Sprintf("Shard(%d)", config.ShardInfo.GetShardId()),
		executionManager:    executionManager,
		metricsHandler:      t.MetricsHandler,
		eventsCache:         eventsCache,
		config:              config.Config,
		contextTaggedLogger: t.GetLogger(),
		throttledLogger:     t.GetThrottledLogger(),
		lifecycleCtx:        lifecycleCtx,
		lifecycleCancel:     lifecycleCancel,
		queueMetricEmitter:  sync.Once{},
		eventLogger:         config.EventLogger,

		state:              contextStateAcquired,
		engineFuture:       future.NewFuture[historyi.Engine](),
		shardInfo:          config.ShardInfo,
		remoteClusterInfos: make(map[string]*remoteClusterInfo),

		clusterMetadata:      clusterMetadata,
		timeSource:           t.TimeSource,
		namespaceRegistry:    registry,
		stateMachineRegistry: hsm.NewRegistry(),
		chasmRegistry:        chasm.NewRegistry(t.GetLogger()),
		callbackValidator:    callbackValidator,
		businessIDRateLimiters: cache.New(
			config.Config.BusinessIDReuseLimiterCacheSize(),
			&cache.Options{TTL: config.Config.BusinessIDReuseLimiterCacheTTL()},
		),
		persistenceShardManager: t.GetShardManager(),
		clientBean:              t.GetClientBean(),
		saProvider:              t.GetSearchAttributesProvider(),
		saMapperProvider:        t.GetSearchAttributesMapperProvider(),
		historyClient:           t.GetHistoryClient(),
		payloadSerializer:       t.GetPayloadSerializer(),
		archivalMetadata:        t.GetArchivalMetadata(),
		hostInfoProvider:        hostInfoProvider,
		taskCategoryRegistry:    taskCategoryRegistry,
		ioSemaphore:             locks.NewPrioritySemaphore(1),
	}
	ctx.taskKeyManager = newTaskKeyManager(
		ctx.taskCategoryRegistry,
		ctx.timeSource,
		config.Config,
		ctx.GetLogger(),
		func() error {
			return ctx.renewRangeLocked(false)
		},
	)
	ctx.taskKeyManager.setRangeID(config.ShardInfo.RangeId)
	ctx.handoverTracker = NewDefaultHandoverTrackerFactory()(HandoverTrackerParams{
		ClusterMetadata:         clusterMetadata,
		GetMaxReplicationTaskID: ctx.getMaxReplicationTaskID,
		ErrorByStateFn:          ctx.errorByState,
		NotifyReplicationFn:     ctx.notifyReplicationQueueProcessor,
		NamespaceRegistry:       registry,
		Logger:                  ctx.contextTaggedLogger,
	})
	return ctx
}

// SetEngineForTest sets s.engine. Only used by tests.
func (s *ContextTest) SetEngineForTesting(engine historyi.Engine) {
	s.engineFuture.Set(engine, nil)
}

// SetEventsCacheForTesting sets s.eventsCache. Only used by tests.
func (s *ContextTest) SetEventsCacheForTesting(c events.Cache) {
	// for testing only, will only be called immediately after initialization
	s.eventsCache = c
}

// SetLoggers sets both s.throttledLogger and s.contextTaggedLogger. Only used by tests.
func (s *ContextTest) SetLoggers(l log.Logger) {
	s.throttledLogger = l
	s.contextTaggedLogger = l
}

// SetMetricsHandler sets  s.metricsHandler. Only used by tests.
func (s *ContextTest) SetMetricsHandler(h metrics.Handler) {
	s.metricsHandler = h
}

// SetHistoryClientForTesting sets history client. Only used by tests.
func (s *ContextTest) SetHistoryClientForTesting(client historyservice.HistoryServiceClient) {
	s.historyClient = client
}

// SetStateMachineRegistry sets the state machine registry on this shard.
func (s *ContextTest) SetStateMachineRegistry(reg *hsm.Registry) {
	s.stateMachineRegistry = reg
}

func (s *ContextTest) SetChasmRegistry(reg *chasm.Registry) {
	s.chasmRegistry = reg
}

func (s *ContextTest) SetChasmWorkflowRegistry(reg *chasmworkflow.Registry) {
	s.chasmWorkflowRegistry = reg
}

// SetCallbackValidator sets s.callbackValidator. Only used by tests.
func (s *ContextTest) SetCallbackValidator(v callbacks.Validator) {
	s.callbackValidator = v
}

func (s *ContextTest) SetClusterMetadata(metadata cluster.Metadata) {
	s.clusterMetadata = metadata
}

// StopForTest calls FinishStop(). In general only the controller
// should call that, but integration tests need to do it also to clean up any
// background acquireShard goroutines that may exist.
func (s *ContextTest) StopForTest() {
	s.FinishStop()
}

// SetFinalizerForTest overrides the shard's finalizer. Production shards always have one, so
// tests that exercise cache paths gated on a finalizer being present must set it explicitly.
func (s *ContextTest) SetFinalizerForTest(f *finalizer.Finalizer) {
	s.finalizer = f
}

func (s *StubContext) GetEngine(_ context.Context) (historyi.Engine, error) {
	return s.engine, nil
}

// SetAndTrackPendingTaskKeys sets task keys for the given task maps and tracks them in the
// task key manager. This is useful for testing scenarios where tasks are being written but
// not yet checkpointed. Returns a completion function that can be called to mark the tasks
// as completed (and remove them from tracking).
//
// This method is intended for test use only.
func (s *ContextTest) SetAndTrackPendingTaskKeys(
	taskMaps ...map[tasks.Category][]tasks.Task,
) (func(error), error) {
	return s.taskKeyManager.setAndTrackTaskKeys(taskMaps...)
}

// GetQueueExclusiveHighReadWatermark returns the calculated exclusive reader high watermark
// for the given task category. This is useful for testing watermark calculations.
//
// This method is intended for test use only.
func (s *ContextTest) GetQueueExclusiveHighReadWatermark(category tasks.Category) tasks.Key {
	return s.taskKeyManager.getExclusiveReaderHighWatermark(category)
}
