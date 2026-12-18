package history

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/trace"
	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	workflowspb "go.temporal.io/server/api/workflow/v1"
	"go.temporal.io/server/chasm"
	chasmnexus "go.temporal.io/server/chasm/lib/nexusoperation"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/collection"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/common/searchattribute"
	commonsyncreplication "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/api/addtasks"
	"go.temporal.io/server/service/history/api/deleteworkflow"
	"go.temporal.io/server/service/history/api/describemutablestate"
	"go.temporal.io/server/service/history/api/describeworkflow"
	"go.temporal.io/server/service/history/api/getworkflowexecutionhistory"
	"go.temporal.io/server/service/history/api/getworkflowexecutionhistoryreverse"
	"go.temporal.io/server/service/history/api/getworkflowexecutionrawhistory"
	"go.temporal.io/server/service/history/api/getworkflowexecutionrawhistoryv2"
	"go.temporal.io/server/service/history/api/isactivitytaskvalid"
	"go.temporal.io/server/service/history/api/isworkflowtaskvalid"
	"go.temporal.io/server/service/history/api/listtasks"
	"go.temporal.io/server/service/history/api/multioperation"
	"go.temporal.io/server/service/history/api/pauseactivity"
	"go.temporal.io/server/service/history/api/pauseworkflow"
	"go.temporal.io/server/service/history/api/polltimeskipping"
	"go.temporal.io/server/service/history/api/pollupdate"
	"go.temporal.io/server/service/history/api/queryworkflow"
	"go.temporal.io/server/service/history/api/reapplyevents"
	"go.temporal.io/server/service/history/api/recordactivitytaskheartbeat"
	"go.temporal.io/server/service/history/api/recordactivitytaskstarted"
	"go.temporal.io/server/service/history/api/recordchildworkflowcompleted"
	"go.temporal.io/server/service/history/api/recordworkflowtaskstarted"
	"go.temporal.io/server/service/history/api/refreshworkflow"
	"go.temporal.io/server/service/history/api/removesignalmutablestate"
	replicationapi "go.temporal.io/server/service/history/api/replication"
	"go.temporal.io/server/service/history/api/replicationadmin"
	"go.temporal.io/server/service/history/api/requestcancelworkflow"
	"go.temporal.io/server/service/history/api/resetactivity"
	"go.temporal.io/server/service/history/api/resetstickytaskqueue"
	"go.temporal.io/server/service/history/api/resetworkflow"
	"go.temporal.io/server/service/history/api/respondactivitytaskcanceled"
	"go.temporal.io/server/service/history/api/respondactivitytaskcompleted"
	"go.temporal.io/server/service/history/api/respondactivitytaskfailed"
	"go.temporal.io/server/service/history/api/respondworkflowtaskcompleted"
	"go.temporal.io/server/service/history/api/respondworkflowtaskfailed"
	"go.temporal.io/server/service/history/api/scheduleworkflowtask"
	"go.temporal.io/server/service/history/api/signalwithstartworkflow"
	"go.temporal.io/server/service/history/api/signalworkflow"
	"go.temporal.io/server/service/history/api/startworkflow"
	"go.temporal.io/server/service/history/api/terminateworkflow"
	"go.temporal.io/server/service/history/api/unbindsession"
	"go.temporal.io/server/service/history/api/unpauseactivity"
	"go.temporal.io/server/service/history/api/unpauseworkflow"
	"go.temporal.io/server/service/history/api/updateactivityoptions"
	"go.temporal.io/server/service/history/api/updateworkflow"
	"go.temporal.io/server/service/history/api/updateworkflowoptions"
	"go.temporal.io/server/service/history/api/verifychildworkflowcompletionrecorded"
	"go.temporal.io/server/service/history/api/verifyfirstworkflowtaskscheduled"
	"go.temporal.io/server/service/history/api/workflowresend"
	"go.temporal.io/server/service/history/circuitbreakerpool"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/deletemanager"
	"go.temporal.io/server/service/history/events"
	"go.temporal.io/server/service/history/hsm"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/ndc"
	"go.temporal.io/server/service/history/notification"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/replication"
	"go.temporal.io/server/service/history/syncreplication"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/workflow"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.temporal.io/server/service/worker/workerdeployment"
)

type (
	engineOptions struct {
		workflowResendScheduler         workflowresend.Scheduler
		destinationThrottled            chasmnexus.DestinationThrottledFn
		replicationReadBufferSerializer serialization.Serializer
	}

	// EngineOption adds optional history engine dependencies without adding required parameters.
	EngineOption func(*engineOptions)

	historyEngineImpl struct {
		status                     int32
		currentClusterName         string
		shardContext               historyi.ShardContext
		timeSource                 clock.TimeSource
		clusterMetadata            cluster.Metadata
		executionManager           persistence.ExecutionManager
		queueProcessors            map[tasks.Category]queues.Queue
		replicationAckMgr          replication.AckManager
		nDCHistoryReplicator       ndc.HistoryReplicator
		nDCHistoryImporter         ndc.HistoryImporter
		nDCActivityStateReplicator ndc.ActivityStateReplicator
		nDCWorkflowStateReplicator ndc.WorkflowStateReplicator
		nDCHSMStateReplicator      ndc.HSMStateReplicator
		replicationProcessorMgr    replication.TaskProcessor
		eventNotifier              events.Notifier
		fastForwardNotifier        notification.TimeSkippingFastForwardNotifier
		tokenSerializer            *tasktoken.Serializer
		metricsHandler             metrics.Handler
		logger                     log.Logger
		throttledLogger            log.Logger
		config                     *configs.Config
		workflowRebuilder          workflowRebuilder
		workflowResetter           ndc.WorkflowResetter
		sdkClientFactory           sdk.ClientFactory
		eventsReapplier            ndc.EventsReapplier
		matchingClient             matchingservice.MatchingServiceClient
		rawMatchingClient          matchingservice.MatchingServiceClient
		replicationDLQHandler      replication.DLQHandler
		persistenceVisibilityMgr   manager.VisibilityManager
		searchAttributesValidator  *searchattribute.Validator
		workflowDeleteManager      deletemanager.DeleteManager
		serializer                 serialization.Serializer
		workflowConsistencyChecker api.WorkflowConsistencyChecker
		workflowResendScheduler    workflowresend.Scheduler
		chasmEngine                chasm.Engine
		versionChecker             headers.VersionChecker
		versionCache               worker_versioning.VersionMembershipAndReactivationStatusCache
		workerDeploymentClient     workerdeployment.Client
		routingInfoCache           worker_versioning.RoutingInfoCache
		tracer                     trace.Tracer
		taskCategoryRegistry       tasks.TaskCategoryRegistry
		commandHandlerRegistry     *workflow.CommandHandlerRegistry
		chasmWorkflowRegistry      *chasmworkflow.Registry
		workflowCache              wcache.Cache
		replicationProgressCache   replication.ProgressCache
		syncStateRetriever         replication.SyncStateRetriever
		outboundQueueCBPool        *circuitbreakerpool.OutboundQueueCircuitBreakerPool
		destinationThrottled       chasmnexus.DestinationThrottledFn
		testHooks                  testhooks.TestHooks
	}
)

// WithWorkflowResendScheduler configures the host-level workflow resend scheduler.
func WithWorkflowResendScheduler(scheduler workflowresend.Scheduler) EngineOption {
	return func(options *engineOptions) {
		options.workflowResendScheduler = scheduler
	}
}

// WithDestinationThrottled reports caller RPS throttling in Describe responses.
func WithDestinationThrottled(fn chasmnexus.DestinationThrottledFn) EngineOption {
	return func(options *engineOptions) {
		options.destinationThrottled = fn
	}
}

// WithReplicationReadBufferSerializer sets the serializer the replication read buffer holds queue
// rows with. It must round-trip every replication task type persistence returns. Defaults to the
// engine serializer.
func WithReplicationReadBufferSerializer(serializer serialization.Serializer) EngineOption {
	return func(options *engineOptions) {
		options.replicationReadBufferSerializer = serializer
	}
}

func applyEngineOptions(options []EngineOption) engineOptions {
	var result engineOptions
	for _, option := range options {
		option(&result)
	}
	return result
}

// NewEngineWithShardContext creates an instance of history engine
func NewEngineWithShardContext(
	shard historyi.ShardContext,
	clientBean client.Bean,
	matchingClient matchingservice.MatchingServiceClient,
	sdkClientFactory sdk.ClientFactory,
	eventNotifier events.Notifier,
	config *configs.Config,
	versionCache worker_versioning.VersionMembershipAndReactivationStatusCache,
	workerDeploymentClient workerdeployment.Client,
	routingInfoCache worker_versioning.RoutingInfoCache,
	rawMatchingClient matchingservice.MatchingServiceClient,
	workflowCache wcache.Cache,
	replicationProgressCache replication.ProgressCache,
	serializer serialization.Serializer,
	queueProcessorFactories []QueueFactory,
	replicationTaskFetcherFactory replication.TaskFetcherFactory,
	replicationTaskExecutorProvider replication.TaskExecutorProvider,
	workflowConsistencyChecker api.WorkflowConsistencyChecker,
	tracerProvider trace.TracerProvider,
	persistenceVisibilityMgr manager.VisibilityManager,
	eventBlobCache persistence.XDCCache,
	taskCategoryRegistry tasks.TaskCategoryRegistry,
	dlqWriter replication.DLQWriter,
	commandHandlerRegistry *workflow.CommandHandlerRegistry,
	chasmWorkflowRegistry *chasmworkflow.Registry,
	outboundQueueCBPool *circuitbreakerpool.OutboundQueueCircuitBreakerPool,
	persistenceRateLimiter quotas.RequestRateLimiter,
	testHooks testhooks.TestHooks,
	chasmEngine chasm.Engine,
	options ...EngineOption,
) historyi.Engine {
	engineOptions := applyEngineOptions(options)
	currentClusterName := shard.GetClusterMetadata().GetCurrentClusterName()

	logger := shard.GetLogger()
	executionManager := shard.GetExecutionManager()

	workflowDeleteManager := deletemanager.NewDeleteManager(
		shard,
		workflowCache,
		config,
		shard.GetTimeSource(),
		persistenceVisibilityMgr,
	)
	syncStateRetriever := replication.NewSyncStateRetriever(
		shard,
		workflowCache,
		workflowConsistencyChecker,
		eventBlobCache,
		shard.GetLogger(),
	)

	historyEngImpl := &historyEngineImpl{
		status:                     common.DaemonStatusInitialized,
		currentClusterName:         currentClusterName,
		shardContext:               shard,
		clusterMetadata:            shard.GetClusterMetadata(),
		timeSource:                 shard.GetTimeSource(),
		executionManager:           executionManager,
		tokenSerializer:            tasktoken.NewSerializer(),
		logger:                     log.With(logger, tag.ComponentHistoryEngine),
		throttledLogger:            log.With(shard.GetThrottledLogger(), tag.ComponentHistoryEngine),
		metricsHandler:             shard.GetMetricsHandler(),
		eventNotifier:              eventNotifier,
		fastForwardNotifier:        notification.NewTimeSkippingFastForwardNotifier(),
		config:                     config,
		workflowResendScheduler:    engineOptions.workflowResendScheduler,
		sdkClientFactory:           sdkClientFactory,
		matchingClient:             matchingClient,
		rawMatchingClient:          rawMatchingClient,
		persistenceVisibilityMgr:   persistenceVisibilityMgr,
		workflowDeleteManager:      workflowDeleteManager,
		serializer:                 serializer,
		workflowConsistencyChecker: workflowConsistencyChecker,
		versionChecker:             headers.NewDefaultVersionChecker(),
		tracer:                     tracerProvider.Tracer(consts.LibraryName),
		taskCategoryRegistry:       taskCategoryRegistry,
		commandHandlerRegistry:     commandHandlerRegistry,
		chasmWorkflowRegistry:      chasmWorkflowRegistry,
		workflowCache:              workflowCache,
		replicationProgressCache:   replicationProgressCache,
		syncStateRetriever:         syncStateRetriever,
		outboundQueueCBPool:        outboundQueueCBPool,
		destinationThrottled:       engineOptions.destinationThrottled,
		testHooks:                  testHooks,
		chasmEngine:                chasmEngine,
		versionCache:               versionCache,
		workerDeploymentClient:     workerDeploymentClient,
		routingInfoCache:           routingInfoCache,
	}

	historyEngImpl.queueProcessors = make(map[tasks.Category]queues.Queue)
	for _, factory := range queueProcessorFactories {
		processor := factory.CreateQueue(shard)
		historyEngImpl.queueProcessors[processor.Category()] = processor
	}

	eventsReapplier := ndc.NewEventsReapplier(shard.StateMachineRegistry(), shard.ChasmWorkflowRegistry(), shard.GetMetricsHandler(), logger)
	eventsReapplier.SignalRequestIDDedupe = func(ns string) bool {
		return config.EnableSyncReplication(ns) && config.EnableSyncReplicationSignals(ns)
	}
	eventsReapplier.TagReappliedSignals = func(ctx context.Context, ms historyi.MutableState, reapplied []*historypb.HistoryEvent) {
		syncreplication.TagReappliedSignals(shard, ms, reapplied)
		syncreplication.TagReappliedClientWrites(shard, ms, reapplied, commonsyncreplication.ReapplyProvenanceFrom(ctx))
	}
	historyEngImpl.eventsReapplier = eventsReapplier

	if shard.GetClusterMetadata().IsGlobalNamespaceEnabled() {
		readBufferSerializer := serializer
		if engineOptions.replicationReadBufferSerializer != nil {
			readBufferSerializer = engineOptions.replicationReadBufferSerializer
		}
		historyEngImpl.replicationAckMgr = replication.NewAckManager(
			shard,
			workflowCache,
			eventBlobCache,
			replicationProgressCache,
			executionManager,
			syncStateRetriever,
			readBufferSerializer,
			logger,
		)
		historyEngImpl.nDCHistoryReplicator = ndc.NewHistoryReplicator(
			shard,
			workflowCache,
			historyEngImpl.eventsReapplier,
			serializer,
			logger,
		)
		historyEngImpl.nDCHistoryImporter = ndc.NewHistoryImporter(
			shard,
			workflowCache,
			logger,
		)
		historyEngImpl.nDCActivityStateReplicator = ndc.NewActivityStateReplicator(
			shard,
			workflowCache,
			logger,
		)
		historyEngImpl.nDCWorkflowStateReplicator = ndc.NewWorkflowStateReplicator(
			shard,
			workflowCache,
			historyEngImpl.eventsReapplier,
			serializer,
			persistenceRateLimiter,
			logger,
			shard.GetEventLogger(),
			testHooks,
		)
		historyEngImpl.nDCHSMStateReplicator = ndc.NewHSMStateReplicator(
			shard,
			workflowCache,
			logger,
		)
	}
	historyEngImpl.workflowRebuilder = NewWorkflowRebuilder(
		shard,
		workflowCache,
		logger,
	)
	historyEngImpl.workflowResetter = ndc.NewWorkflowResetter(
		shard,
		workflowCache,
		logger,
	)

	historyEngImpl.searchAttributesValidator = searchattribute.NewValidator(
		shard.GetSearchAttributesProvider(),
		shard.GetSearchAttributesMapperProvider(),
		config.SearchAttributesNumberOfKeysLimit,
		config.SearchAttributesSizeOfValueLimit,
		config.SearchAttributesTotalSizeLimit,
		persistenceVisibilityMgr,
		visibility.AllowListForValidation(
			persistenceVisibilityMgr.GetStoreNames(),
			config.VisibilityAllowList,
		),
		config.SuppressErrorSetSystemSearchAttribute,
		shard.GetMetricsHandler(),
		logger,
	)

	historyEngImpl.replicationDLQHandler = replication.NewLazyDLQHandler(
		shard,
		workflowDeleteManager,
		workflowCache,
		clientBean,
		replicationTaskExecutorProvider,
	)
	historyEngImpl.replicationProcessorMgr = replication.NewTaskProcessorManager(
		config,
		shard,
		historyEngImpl,
		workflowCache,
		workflowDeleteManager,
		clientBean,
		serializer,
		replicationTaskFetcherFactory,
		replicationTaskExecutorProvider,
		testHooks,
		dlqWriter,
	)

	return historyEngImpl
}

// Start will spin up all the components needed to start serving this shard.
// Make sure all the components are loaded lazily so start can return immediately.  This is important because
// ShardController calls start sequentially for all the shards for a given host during startup.
func (e *historyEngineImpl) Start() {
	if !atomic.CompareAndSwapInt32(
		&e.status,
		common.DaemonStatusInitialized,
		common.DaemonStatusStarted,
	) {
		return
	}

	e.logger.Info("", tag.LifeCycleStarting)
	defer e.logger.Info("", tag.LifeCycleStarted)

	e.registerNamespaceStateChangeCallback()

	for _, queueProcessor := range e.queueProcessors {
		queueProcessor.Start()
	}
	e.replicationProcessorMgr.Start()
	// Sync replication: reschedule held tasks as soon as the passive confirms for their namespace.
	syncreplication.RegisterTaskRescheduler(e, func(namespaceID string) {
		for _, queueProcessor := range e.queueProcessors {
			queueProcessor.FailoverNamespace(namespaceID)
		}
	})
	// Operator escape hatch (history.syncReplicationReleaseHeldAsAsync): durable async release of
	// held barriers, written by the active as a normal (replicated) mutable-state transaction. Works on
	// closed runs too (G20 close barriers).
	syncreplication.RegisterDurableReleaser(e.shardContext, func(ctx context.Context, key definition.WorkflowKey, barrierKeys []string) ([]string, error) {
		var changed []string
		err := api.GetAndUpdateWorkflowWithNew(ctx, nil, key, func(lease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
			changed = syncreplication.MarkBarriersAsyncReleased(lease.GetMutableState(), barrierKeys)
			if len(changed) == 0 {
				return &api.UpdateWorkflowAction{Noop: true}, nil
			}
			return &api.UpdateWorkflowAction{}, nil
		}, nil, e.shardContext, e.workflowConsistencyChecker)
		return changed, err
	})
}

// Stop the service.
func (e *historyEngineImpl) Stop() {
	if !atomic.CompareAndSwapInt32(
		&e.status,
		common.DaemonStatusStarted,
		common.DaemonStatusStopped,
	) {
		return
	}

	e.logger.Info("", tag.LifeCycleStopping)
	defer e.logger.Info("", tag.LifeCycleStopped)

	syncreplication.UnregisterTaskRescheduler(e)
	syncreplication.UnregisterDurableReleaser(e.shardContext)
	for _, queueProcessor := range e.queueProcessors {
		queueProcessor.Stop()
	}
	e.replicationProcessorMgr.Stop()
	// unset the failover callback
	e.shardContext.GetNamespaceRegistry().UnregisterStateChangeCallback(e)
}

func (e *historyEngineImpl) registerNamespaceStateChangeCallback() {

	e.shardContext.GetNamespaceRegistry().RegisterStateChangeCallback(e, func(ns *namespace.Namespace, deletedFromDb bool) {
		if e.shardContext.GetClusterMetadata().IsGlobalNamespaceEnabled() {
			e.shardContext.UpdateHandoverNamespace(ns, deletedFromDb)
		}

		if deletedFromDb {
			return
		}

		if ns.IsGlobalNamespace() &&
			ns.ReplicationPolicy() == namespace.ReplicationPolicyMultiCluster &&
			//nolint:forbidigo // namespace state-change callback; FailoverNamespace operates per-namespace, no workflow context
			ns.ActiveInCluster(e.currentClusterName) {

			for _, queueProcessor := range e.queueProcessors {
				queueProcessor.FailoverNamespace(ns.ID().String())
			}
		}
	})
}

// StartWorkflowExecution starts a workflow execution
// Consistency guarantee: always write
func (e *historyEngineImpl) StartWorkflowExecution(
	ctx context.Context,
	startRequest *historyservice.StartWorkflowExecutionRequest,
) (*historyservice.StartWorkflowExecutionResponse, error) {
	starter, err := startworkflow.NewStarter(
		e.shardContext,
		e.workflowConsistencyChecker,
		e.tokenSerializer,
		startRequest,
		e.matchingClient,
		e.versionCache,
		e.workerDeploymentClient.SignalVersionReactivation,
		api.NewWorkflowLeaseAndContext,
		/* allowDerivedRunID */ true,
	)
	if err != nil {
		return nil, err
	}

	opts, isSync, err := commonsyncreplication.FromHeader(startRequest.GetStartRequest().GetHeader())
	if err != nil {
		return nil, serviceerror.NewInvalidArgument(err.Error())
	}
	if !isSync {
		resp, _, err := starter.Invoke(ctx)
		return resp, err
	}
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(startRequest.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	workflowID := startRequest.GetStartRequest().GetWorkflowId()
	plan, err := syncreplication.PlanStart(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, opts,
		workflowID, startRequest.GetStartRequest().GetRequestId())
	if err != nil {
		return nil, err
	}
	if !plan.Enabled && startRequest.GetParentExecutionInfo() == nil {
		// Fail closed (SURF-C-SDK1). A child start (history-originated) is exempt: its parent's command
		// was already checked against the parent's namespace.
		if err := syncreplication.RejectNotEnabled(e.shardContext, nsEntry, opts, "start"); err != nil {
			return nil, err
		}
	}
	starter.SetSyncReplication(plan.Spec)
	resp, outcome, err := starter.Invoke(ctx) // workflow locks are released when Invoke returns
	if err != nil || !plan.Enabled {
		return resp, err
	}
	status, err := syncreplication.FinishStart(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, plan, workflowID, resp.GetRunId(),
		outcome == startworkflow.StartDeduped)
	if err != nil {
		return nil, err
	}
	resp.ReplicationStatus = status
	return resp, nil
}

func (e *historyEngineImpl) ExecuteMultiOperation(
	ctx context.Context,
	request *historyservice.ExecuteMultiOperationRequest,
) (*historyservice.ExecuteMultiOperationResponse, error) {
	if plan, ok, err := e.planUpdateWithStart(ctx, request); err != nil || ok {
		if err != nil {
			return nil, err
		}
		return e.executeSyncUpdateWithStart(ctx, request, plan)
	}
	return multioperation.Invoke(
		ctx,
		request,
		e.shardContext,
		e.workflowConsistencyChecker,
		e.tokenSerializer,
		e.matchingClient,
		e.versionCache,
		e.workerDeploymentClient.SignalVersionReactivation,
		e.testHooks,
	)
}

// GetMutableState retrieves the mutable state of the workflow execution
func (e *historyEngineImpl) GetMutableState(
	ctx context.Context,
	request *historyservice.GetMutableStateRequest,
) (*historyservice.GetMutableStateResponse, error) {
	return api.GetOrPollWorkflowMutableState(ctx, e.shardContext, request, e.workflowConsistencyChecker, e.eventNotifier)
}

// PollMutableState retrieves the mutable state of the workflow execution with long polling
func (e *historyEngineImpl) PollMutableState(
	ctx context.Context,
	request *historyservice.PollMutableStateRequest,
) (*historyservice.PollMutableStateResponse, error) {

	response, err := api.GetOrPollWorkflowMutableState(
		ctx,
		e.shardContext,
		&historyservice.GetMutableStateRequest{
			NamespaceId:         request.GetNamespaceId(),
			Execution:           request.Execution,
			ExpectedNextEventId: request.ExpectedNextEventId,
			CurrentBranchToken:  request.CurrentBranchToken,
			VersionHistoryItem:  request.GetVersionHistoryItem(),
		},
		e.workflowConsistencyChecker,
		e.eventNotifier,
	)
	if err == nil {
		// Sync replication (G20): a long poll never observes an unconfirmed close of a replicated run.
		response = syncreplication.MaskUnconfirmedClose(ctx, e.shardContext, e.workflowConsistencyChecker, response,
			request.GetNamespaceId(), request.GetExpectedNextEventId() != 0)
	}
	if err != nil {
		return nil, err
	}

	return &historyservice.PollMutableStateResponse{
		Execution:                             response.Execution,
		WorkflowType:                          response.WorkflowType,
		NextEventId:                           response.NextEventId,
		PreviousStartedEventId:                response.PreviousStartedEventId,
		LastFirstEventId:                      response.LastFirstEventId,
		LastFirstEventTxnId:                   response.LastFirstEventTxnId,
		TaskQueue:                             response.TaskQueue,
		StickyTaskQueue:                       response.StickyTaskQueue,
		StickyTaskQueueScheduleToStartTimeout: response.StickyTaskQueueScheduleToStartTimeout,
		CurrentBranchToken:                    response.CurrentBranchToken,
		VersionHistories:                      response.VersionHistories,
		WorkflowState:                         response.WorkflowState,
		WorkflowStatus:                        response.WorkflowStatus,
		FirstExecutionRunId:                   response.FirstExecutionRunId,
	}, nil
}

func (e *historyEngineImpl) QueryWorkflow(
	ctx context.Context,
	request *historyservice.QueryWorkflowRequest,
) (_ *historyservice.QueryWorkflowResponse, retErr error) {
	return queryworkflow.Invoke(ctx, request, e.shardContext, e.workflowConsistencyChecker, e.rawMatchingClient, e.matchingClient)
}

func (e *historyEngineImpl) DescribeMutableState(
	ctx context.Context,
	request *historyservice.DescribeMutableStateRequest,
) (response *historyservice.DescribeMutableStateResponse, retError error) {
	return describemutablestate.Invoke(ctx, request, e.shardContext, e.workflowConsistencyChecker)
}

// ResetStickyTaskQueue reset the volatile information in mutable state of a given workflow.
// Volatile information are the information related to client, such as:
// 1. StickyTaskQueue
// 2. StickyScheduleToStartTimeout
func (e *historyEngineImpl) ResetStickyTaskQueue(
	ctx context.Context,
	resetRequest *historyservice.ResetStickyTaskQueueRequest,
) (*historyservice.ResetStickyTaskQueueResponse, error) {
	return resetstickytaskqueue.Invoke(ctx, resetRequest, e.shardContext, e.workflowConsistencyChecker)
}

func (e *historyEngineImpl) UnbindSession(
	ctx context.Context,
	request *historyservice.UnbindSessionRequest,
) (*historyservice.UnbindSessionResponse, error) {
	return unbindsession.Invoke(ctx, request, e.shardContext, e.workflowConsistencyChecker)
}

// DescribeWorkflowExecution returns information about the specified workflow execution.
func (e *historyEngineImpl) DescribeWorkflowExecution(
	ctx context.Context,
	request *historyservice.DescribeWorkflowExecutionRequest,
) (_ *historyservice.DescribeWorkflowExecutionResponse, retError error) {
	invoke := func() (*historyservice.DescribeWorkflowExecutionResponse, error) {
		return describeworkflow.Invoke(
			ctx,
			request,
			e.shardContext,
			e.workflowConsistencyChecker,
			e.persistenceVisibilityMgr,
			e.outboundQueueCBPool,
			e.destinationThrottled,
		)
	}
	if _, isSync, _ := syncreplication.OptionsFromIncoming(ctx); !isSync {
		return invoke()
	}
	// Replication-consistent describe (surface-client SURF-C-7): reply only once everything the
	// answer could reflect is on the passive.
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(request.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	var resp *historyservice.DescribeWorkflowExecutionResponse
	execution := request.GetRequest().GetExecution()
	status, _, err := syncreplication.ReadConsistent(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry,
		execution.GetWorkflowId(), execution.GetRunId(), func() error {
			var rerr error
			resp, rerr = invoke()
			return rerr
		})
	if err != nil {
		return nil, err
	}
	resp.ReplicationStatus = status
	return resp, nil
}

func (e *historyEngineImpl) RecordActivityTaskStarted(
	ctx context.Context,
	request *historyservice.RecordActivityTaskStartedRequest,
) (*historyservice.RecordActivityTaskStartedResponse, error) {
	return recordactivitytaskstarted.Invoke(ctx, request, e.shardContext, e.workflowConsistencyChecker, e.matchingClient, e.routingInfoCache)
}

// ScheduleWorkflowTask schedules a workflow task if no outstanding workflow task found
func (e *historyEngineImpl) ScheduleWorkflowTask(
	ctx context.Context,
	req *historyservice.ScheduleWorkflowTaskRequest,
) error {
	return scheduleworkflowtask.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
}

func (e *historyEngineImpl) VerifyFirstWorkflowTaskScheduled(
	ctx context.Context,
	request *historyservice.VerifyFirstWorkflowTaskScheduledRequest,
) (retError error) {
	return verifyfirstworkflowtaskscheduled.Invoke(
		ctx,
		request,
		e.workflowConsistencyChecker,
		e.shardContext,
		e.workflowResendScheduler,
	)
}

// RecordWorkflowTaskStarted starts a workflow task
func (e *historyEngineImpl) RecordWorkflowTaskStarted(
	ctx context.Context,
	request *historyservice.RecordWorkflowTaskStartedRequest,
) (*historyservice.RecordWorkflowTaskStartedResponseWithRawHistory, error) {
	return recordworkflowtaskstarted.Invoke(
		ctx,
		request,
		e.shardContext,
		e.config,
		e.eventNotifier,
		e.persistenceVisibilityMgr,
		e.workflowConsistencyChecker,
	)
}

// RespondWorkflowTaskCompleted completes a workflow task
func (e *historyEngineImpl) RespondWorkflowTaskCompleted(
	ctx context.Context,
	req *historyservice.RespondWorkflowTaskCompletedRequest,
) (*historyservice.RespondWorkflowTaskCompletedResponse, error) {
	h := respondworkflowtaskcompleted.NewWorkflowTaskCompletedHandler(
		e.shardContext,
		e.tokenSerializer,
		e.eventNotifier,
		e.commandHandlerRegistry,
		e.chasmWorkflowRegistry,
		e.searchAttributesValidator,
		e.persistenceVisibilityMgr,
		e.workflowConsistencyChecker,
		e.matchingClient,
		e.versionCache,
	)
	return h.Invoke(ctx, req)
}

// RespondWorkflowTaskFailed fails a workflow task
func (e *historyEngineImpl) RespondWorkflowTaskFailed(
	ctx context.Context,
	req *historyservice.RespondWorkflowTaskFailedRequest,
) error {
	return respondworkflowtaskfailed.Invoke(ctx, req, e.shardContext, e.tokenSerializer, e.workflowConsistencyChecker)
}

// RespondActivityTaskCompleted completes an activity task.
func (e *historyEngineImpl) RespondActivityTaskCompleted(
	ctx context.Context,
	req *historyservice.RespondActivityTaskCompletedRequest,
) (*historyservice.RespondActivityTaskCompletedResponse, error) {
	call, err := e.planActivityResponse(ctx, req.GetNamespaceId())
	if err != nil || call == nil {
		if err != nil {
			return nil, err
		}
		return respondactivitytaskcompleted.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
	}
	resp, err := respondactivitytaskcompleted.Invoke(api.WithTransactionHook(ctx, call), req, e.shardContext, e.workflowConsistencyChecker)
	if err != nil {
		return nil, err
	}
	resp.ReplicationStatus, err = e.finishClientWrite(ctx, req.GetNamespaceId(), call)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// planActivityResponse plans a replicated activity response sent by a client (CompleteActivity /
// async completion; surface-client SURF-C-8). nil: not replicated. No dedupe before the degraded
// check: an activity response has no request id (a retry of a committed response finds the
// activity closed and fails as today).
func (e *historyEngineImpl) planActivityResponse(ctx context.Context, namespaceID string) (*syncreplication.SignalCall, error) {
	if _, isSync, err := syncreplication.OptionsFromIncoming(ctx); err != nil || !isSync {
		return nil, err
	}
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(namespaceID))
	if err != nil {
		return nil, err
	}
	return syncreplication.PlanClientWrite(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry,
		commonsyncreplication.PurposeActivityResp, syncreplication.ClientWriteInput, "", "", nil)
}

// finishClientWrite waits for the passive to confirm a committed replicated client write.
func (e *historyEngineImpl) finishClientWrite(ctx context.Context, namespaceID string, call *syncreplication.SignalCall) (enumsspb.SyncReplicationStatus, error) {
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(namespaceID))
	if err != nil {
		return enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED, err
	}
	return syncreplication.FinishClientWrite(ctx, e.shardContext, nsEntry, call, call.WorkflowID)
}

// RespondActivityTaskFailed completes an activity task failure.
func (e *historyEngineImpl) RespondActivityTaskFailed(
	ctx context.Context,
	req *historyservice.RespondActivityTaskFailedRequest,
) (*historyservice.RespondActivityTaskFailedResponse, error) {
	call, err := e.planActivityResponse(ctx, req.GetNamespaceId())
	if err != nil || call == nil {
		if err != nil {
			return nil, err
		}
		return respondactivitytaskfailed.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
	}
	resp, err := respondactivitytaskfailed.Invoke(api.WithTransactionHook(ctx, call), req, e.shardContext, e.workflowConsistencyChecker)
	if err != nil {
		return nil, err
	}
	resp.ReplicationStatus, err = e.finishClientWrite(ctx, req.GetNamespaceId(), call)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// RespondActivityTaskCanceled completes an activity task failure.
func (e *historyEngineImpl) RespondActivityTaskCanceled(
	ctx context.Context,
	req *historyservice.RespondActivityTaskCanceledRequest,
) (*historyservice.RespondActivityTaskCanceledResponse, error) {
	call, err := e.planActivityResponse(ctx, req.GetNamespaceId())
	if err != nil || call == nil {
		if err != nil {
			return nil, err
		}
		return respondactivitytaskcanceled.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
	}
	resp, err := respondactivitytaskcanceled.Invoke(api.WithTransactionHook(ctx, call), req, e.shardContext, e.workflowConsistencyChecker)
	if err != nil {
		return nil, err
	}
	resp.ReplicationStatus, err = e.finishClientWrite(ctx, req.GetNamespaceId(), call)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// RecordActivityTaskHeartbeat records an hearbeat for a task.
// This method can be used for two purposes.
// - For reporting liveness of the activity.
// - For reporting progress of the activity, this can be done even if the liveness is not configured.
func (e *historyEngineImpl) RecordActivityTaskHeartbeat(
	ctx context.Context,
	req *historyservice.RecordActivityTaskHeartbeatRequest,
) (*historyservice.RecordActivityTaskHeartbeatResponse, error) {
	return recordactivitytaskheartbeat.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
}

// RequestCancelWorkflowExecution records request cancellation event for workflow execution
func (e *historyEngineImpl) RequestCancelWorkflowExecution(
	ctx context.Context,
	req *historyservice.RequestCancelWorkflowExecutionRequest,
) (resp *historyservice.RequestCancelWorkflowExecutionResponse, retError error) {
	// Replicated cancel request (SIG-3): only a history-to-history request from a replicated
	// RequestCancelExternal carries the options, in the internal request (the public API has no header).
	// A client cancel carries them in the temporal-replication request header (surface-client).
	sr := req.GetSyncReplication()
	if sr == nil {
		return e.requestCancelFromClient(ctx, req)
	}
	opts := commonsyncreplication.OptionsFromInternal(sr)
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(req.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	execution := req.GetCancelRequest().GetWorkflowExecution()
	// No signal request id to dedupe against before the degraded check: a degraded FAIL rejection is
	// retried by the requester's transfer task.
	call, err := syncreplication.PlanSignal(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, opts,
		execution.GetWorkflowId(), execution.GetRunId(), "")
	if err != nil {
		return nil, err
	}
	resp, err = requestcancelworkflow.Invoke(syncreplication.WithSignalCall(ctx, call), req, e.shardContext, e.workflowConsistencyChecker)
	if err != nil || call == nil || call.RunID == "" {
		return resp, err
	}
	if _, err := syncreplication.FinishSignal(ctx, e.shardContext, nsEntry, call, execution.GetWorkflowId(), call.RunID); err != nil {
		return nil, err
	}
	return resp, nil
}

// requestCancelFromClient handles a client RequestCancelWorkflowExecution, replicated when the
// request carries the temporal-replication header (surface-client SURF-C-1): the cancel request is
// tagged like a replicated signal (the workflow task that delivers it is held) and the reply waits
// for the passive. A retry (cancel already requested, or the run closed) re-runs the barrier.
func (e *historyEngineImpl) requestCancelFromClient(
	ctx context.Context,
	req *historyservice.RequestCancelWorkflowExecutionRequest,
) (*historyservice.RequestCancelWorkflowExecutionResponse, error) {
	if _, isSync, err := syncreplication.OptionsFromIncoming(ctx); err != nil || !isSync {
		if err != nil {
			return nil, err
		}
		return requestcancelworkflow.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
	}
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(req.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	execution := req.GetCancelRequest().GetWorkflowExecution()
	call, err := syncreplication.PlanClientWrite(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry,
		commonsyncreplication.PurposeCancel, syncreplication.ClientWriteInput, execution.GetWorkflowId(), execution.GetRunId(),
		func(ms historyi.MutableState) bool { return !ms.IsWorkflowExecutionRunning() || ms.IsCancelRequested() })
	if err != nil {
		return nil, err
	}
	if call == nil {
		return requestcancelworkflow.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
	}
	resp, err := requestcancelworkflow.Invoke(api.WithTransactionHook(ctx, call), req, e.shardContext, e.workflowConsistencyChecker)
	if err != nil {
		return nil, err
	}
	resp.ReplicationStatus, err = syncreplication.FinishClientWrite(ctx, e.shardContext, nsEntry, call, execution.GetWorkflowId())
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (e *historyEngineImpl) SignalWorkflowExecution(
	ctx context.Context,
	req *historyservice.SignalWorkflowExecutionRequest,
) (resp *historyservice.SignalWorkflowExecutionResponse, retError error) {
	opts, isSync, err := commonsyncreplication.FromHeader(req.GetSignalRequest().GetHeader())
	if err != nil {
		return nil, serviceerror.NewInvalidArgument(err.Error())
	}
	if !isSync {
		return signalworkflow.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
	}
	// Replicated signal (phase 2): plan before commit, tag inside the transaction, wait for the
	// passive's confirmation after the workflow lock is released.
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(req.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	execution := req.GetSignalRequest().GetWorkflowExecution()
	call, err := syncreplication.PlanSignal(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, opts,
		execution.GetWorkflowId(), execution.GetRunId(), req.GetSignalRequest().GetRequestId())
	if err != nil {
		return nil, err
	}
	if call == nil && req.GetExternalWorkflowExecution() == nil {
		// Fail closed (SURF-C-SDK1) for a client signal. A SignalExternal (history-originated) is exempt:
		// its sender's command was checked against the sender's namespace.
		if err := syncreplication.RejectNotEnabled(e.shardContext, nsEntry, opts, "signal"); err != nil {
			return nil, err
		}
	}
	// pauseAdmit + fifoAdmit (SURF-W-PAUSEADMIT): wait, uncommitted and without the lock, while the run's next
	// workflow task is held by the signal barrier.
	admitted, err := syncreplication.PauseAdmit(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, call,
		execution.GetWorkflowId(), execution.GetRunId(), req.GetSignalRequest().GetRequestId())
	if err != nil {
		return nil, err
	}
	resp, err = signalworkflow.Invoke(syncreplication.WithSignalCall(ctx, call), req, e.shardContext, e.workflowConsistencyChecker)
	admitted()
	if err != nil || call == nil {
		return resp, err
	}
	runID := call.RunID
	if runID == "" {
		runID = runIDFromSignalLink(resp)
	}
	status, err := syncreplication.FinishSignal(ctx, e.shardContext, nsEntry, call, execution.GetWorkflowId(), runID)
	if err != nil {
		return nil, err
	}
	resp.ReplicationStatus = status
	return resp, nil
}

// runIDFromSignalLink extracts the signaled run id from the response link (Invoke resolves it).
func runIDFromSignalLink(resp *historyservice.SignalWorkflowExecutionResponse) string {
	return resp.GetLink().GetWorkflowEvent().GetRunId()
}

// SignalWithStartWorkflowExecution signals current workflow (if running) or creates & signals a new workflow
// Consistency guarantee: always write
func (e *historyEngineImpl) SignalWithStartWorkflowExecution(
	ctx context.Context,
	req *historyservice.SignalWithStartWorkflowExecutionRequest,
) (_ *historyservice.SignalWithStartWorkflowExecutionResponse, retError error) {
	opts, isSync, err := commonsyncreplication.FromHeader(req.GetSignalWithStartRequest().GetHeader())
	if err != nil {
		return nil, serviceerror.NewInvalidArgument(err.Error())
	}
	if !isSync {
		return signalwithstartworkflow.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker, e.matchingClient, e.versionCache, e.workerDeploymentClient.SignalVersionReactivation)
	}
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(req.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	workflowID := req.GetSignalWithStartRequest().GetWorkflowId()
	plan, err := syncreplication.PlanStart(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, opts,
		workflowID, req.GetSignalWithStartRequest().GetRequestId())
	if err != nil {
		return nil, err
	}
	if !plan.Enabled || (!syncreplication.SignalsEnabled(e.shardContext, nsEntry) &&
		syncreplication.RunningRunExists(ctx, e.workflowConsistencyChecker, nsEntry.ID().String(), workflowID)) {
		// Fail closed (SURF-C-SDK1): the start is not replicable, or the request would only signal a running
		// run and replicated signals are off. (A run that appears/closes between this check and the commit
		// is decided by the commit: the window is the same as any SignalWithStart race.)
		if err := syncreplication.RejectNotEnabled(e.shardContext, nsEntry, opts, "signal-with-start"); err != nil {
			return nil, err
		}
	}
	// The signal part, when it lands on an existing run, is a replicated signal (the start plan already
	// applied the degraded check: FAIL rejects before commit, ASYNC proceeds untagged).
	var sigCall *syncreplication.SignalCall
	if plan.Enabled && syncreplication.SignalsEnabled(e.shardContext, nsEntry) {
		sigCall = &syncreplication.SignalCall{Options: opts, Timeout: plan.Timeout, Spec: plan.Spec, AsyncDegraded: plan.AsyncDegraded,
			Policy: e.shardContext.GetConfig().SyncReplicationSignalInFlightPolicy(nsEntry.Name().String())}
	}
	admitted, err := syncreplication.PauseAdmit(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, sigCall,
		workflowID, "", req.GetSignalWithStartRequest().GetRequestId())
	if err != nil {
		return nil, err
	}
	resp, err := signalwithstartworkflow.Invoke(syncreplication.WithSignalCall(commonsyncreplication.WithStartSpec(ctx, plan.Spec), sigCall), req, e.shardContext,
		e.workflowConsistencyChecker, e.matchingClient, e.versionCache, e.workerDeploymentClient.SignalVersionReactivation)
	admitted()
	if err != nil || !plan.Enabled {
		return resp, err
	}
	if !resp.GetStarted() {
		// Only signaled an existing run.
		if sigCall == nil {
			// Replicated signals disabled: the signal is replicated asynchronously. RT-4: only an ASYNC
			// request is told async_fallback. A FAIL request normally failed closed before commit
			// (SURF-C-SDK1); if a run appeared between that check and the commit, run a FAIL barrier on
			// the run's current state (it contains the signal): CONFIRMED or ReplicationUnconfirmed.
			if opts.OnUnavailableEnum() == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC {
				resp.ReplicationStatus = enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK
				return resp, nil
			}
			barrier := &syncreplication.SignalCall{Options: opts, Timeout: plan.Timeout, Purpose: "signal-with-start"}
			status, err := syncreplication.BarrierCurrentState(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, barrier, workflowID, resp.GetRunId())
			if err != nil {
				return nil, err
			}
			resp.ReplicationStatus = status
			return resp, nil
		}
		status, err := syncreplication.FinishSignal(ctx, e.shardContext, nsEntry, sigCall, workflowID, resp.GetRunId())
		if err != nil {
			return nil, err
		}
		resp.ReplicationStatus = status
		return resp, nil
	}
	status, err := syncreplication.FinishStart(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, plan, workflowID, resp.GetRunId(), false)
	if err != nil {
		return nil, err
	}
	resp.ReplicationStatus = status
	return resp, nil
}

func (e *historyEngineImpl) UpdateWorkflowExecution(
	ctx context.Context,
	req *historyservice.UpdateWorkflowExecutionRequest,
) (*historyservice.UpdateWorkflowExecutionResponse, error) {
	updater := updateworkflow.NewUpdater(
		e.shardContext,
		e.workflowConsistencyChecker,
		e.matchingClient,
		req,
	)
	header := req.GetRequest().GetRequest().GetInput().GetHeader()
	if header.GetFields()[commonsyncreplication.HeaderKey] == nil {
		return updater.Invoke(ctx)
	}
	// Sync replication (phase 2, UPD-1..3): plan before admission, wait after the stage is reached.
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(req.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	exec := req.GetRequest().GetWorkflowExecution()
	updateID := req.GetRequest().GetRequest().GetMeta().GetUpdateId()
	plan, err := syncreplication.PlanUpdate(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, header,
		definition.NewWorkflowKey(req.GetNamespaceId(), exec.GetWorkflowId(), exec.GetRunId()), updateID)
	if err != nil {
		return nil, err
	}
	if plan.AsyncDegraded {
		syncreplication.StripSyncRequest(header)
	}
	resp, err := updater.Invoke(ctx) // workflow lock released when Invoke returns
	if err != nil && plan.Enabled {
		// UPD-6 (C) rule 2: "workflow completed" on a replicated run is final, but only once the close is confirmed.
		return resp, syncreplication.HoldFinalClosedReply(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry,
			exec.GetWorkflowId(), exec.GetRunId(), plan.Timeout, err)
	}
	if err != nil || !plan.Enabled {
		return resp, err
	}
	ref := resp.GetResponse().GetUpdateRef().GetWorkflowExecution()
	status, err := syncreplication.FinishUpdate(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, plan,
		syncreplication.UpdateResponse{
			Key:      definition.NewWorkflowKey(req.GetNamespaceId(), ref.GetWorkflowId(), ref.GetRunId()),
			UpdateID: updateID,
			Stage:    resp.GetResponse().GetStage(),
		})
	if err != nil {
		return nil, err
	}
	resp.ReplicationStatus = status
	return resp, nil
}

func (e *historyEngineImpl) PollWorkflowExecutionUpdate(
	ctx context.Context,
	req *historyservice.PollWorkflowExecutionUpdateRequest,
) (*historyservice.PollWorkflowExecutionUpdateResponse, error) {
	resp, err := pollupdate.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
	if err != nil {
		// UPD-6 (C) rule 2: a poll for an update that is not on a closed replicated run (e.g. dropped from
		// reapply because the winner closed) gets the final NotFound answer, held until the close is confirmed.
		if nsEntry, nsErr := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(req.GetNamespaceId())); nsErr == nil {
			exec := req.GetRequest().GetUpdateRef().GetWorkflowExecution()
			err = syncreplication.HoldFinalClosedReply(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry,
				exec.GetWorkflowId(), exec.GetRunId(), e.shardContext.GetConfig().SyncReplicationDefaultTimeout(nsEntry.Name().String()), err)
		}
		return resp, err
	}
	// Sync replication (UPD-1): an outcome of a replicated update is only handed out once it is on the
	// passive. The poll carries no header: the update's own barrier says whether it was replicated.
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(req.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	plan := syncreplication.PollPlan(e.shardContext, nsEntry)
	if !plan.Enabled {
		return resp, nil
	}
	ref := resp.GetResponse().GetUpdateRef()
	status, err := syncreplication.FinishUpdate(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, plan,
		syncreplication.UpdateResponse{
			Key: definition.NewWorkflowKey(req.GetNamespaceId(), ref.GetWorkflowExecution().GetWorkflowId(),
				ref.GetWorkflowExecution().GetRunId()),
			UpdateID:      ref.GetUpdateId(),
			Stage:         resp.GetResponse().GetStage(),
			RequireTagged: true,
		})
	if err != nil {
		return nil, err
	}
	resp.ReplicationStatus = status
	return resp, nil
}

func (e *historyEngineImpl) PollWorkflowExecutionTimeSkipping(
	ctx context.Context,
	req *historyservice.PollWorkflowExecutionTimeSkippingRequest,
) (*historyservice.PollWorkflowExecutionTimeSkippingResponse, error) {
	return polltimeskipping.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker, e.fastForwardNotifier)
}

// RemoveSignalMutableState remove the signal request id in signal_requested for deduplicate
func (e *historyEngineImpl) RemoveSignalMutableState(
	ctx context.Context,
	req *historyservice.RemoveSignalMutableStateRequest,
) (*historyservice.RemoveSignalMutableStateResponse, error) {
	return removesignalmutablestate.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
}

func (e *historyEngineImpl) TerminateWorkflowExecution(
	ctx context.Context,
	req *historyservice.TerminateWorkflowExecutionRequest,
) (*historyservice.TerminateWorkflowExecutionResponse, error) {
	if _, isSync, err := syncreplication.OptionsFromIncoming(ctx); err != nil || !isSync {
		if err != nil {
			return nil, err
		}
		return terminateworkflow.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
	}
	// Replicated terminate (surface-client SURF-C-2): the terminating transition is the run's close
	// barrier (G20), so every consumer of the close is held, and the reply waits for the passive.
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(req.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	execution := req.GetTerminateRequest().GetWorkflowExecution()
	runID := execution.GetRunId()
	if req.GetTerminateRequest().GetFirstExecutionRunId() != "" {
		runID = ""
	}
	closed := func(ms historyi.MutableState) bool { return !ms.IsWorkflowExecutionRunning() }
	call, err := syncreplication.PlanClientWrite(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry,
		commonsyncreplication.PurposeTerminate, syncreplication.ClientWriteClose, execution.GetWorkflowId(), runID, closed)
	if err != nil {
		return nil, err
	}
	if call == nil {
		return terminateworkflow.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
	}
	resp, err := terminateworkflow.Invoke(api.WithTransactionHook(ctx, call), req, e.shardContext, e.workflowConsistencyChecker)
	if errors.Is(err, consts.ErrWorkflowCompleted) {
		// The run is already closed. Confirm its close first, so the answer is durable. A run closed
		// by termination answers success: a replicated terminate is idempotent (its own earlier
		// attempt may have committed and been reported ReplicationUnconfirmed). Otherwise the usual error.
		status, berr := syncreplication.BarrierCurrentState(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, call,
			execution.GetWorkflowId(), runID)
		if berr != nil {
			return nil, berr
		}
		if syncreplication.TerminatedRun(ctx, e.workflowConsistencyChecker, nsEntry.ID().String(), execution.GetWorkflowId(), call.RunID) {
			return &historyservice.TerminateWorkflowExecutionResponse{ReplicationStatus: status}, nil
		}
		return nil, err
	}
	if err != nil {
		return nil, err
	}
	resp.ReplicationStatus, err = syncreplication.FinishClientWrite(ctx, e.shardContext, nsEntry, call, execution.GetWorkflowId())
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (e *historyEngineImpl) DeleteWorkflowExecution(
	ctx context.Context,
	request *historyservice.DeleteWorkflowExecutionRequest,
) (*historyservice.DeleteWorkflowExecutionResponse, error) {
	return deleteworkflow.Invoke(ctx, request, e.shardContext, e.workflowConsistencyChecker, e.workflowDeleteManager)
}

// RecordChildExecutionCompleted records the completion of child execution into parent execution history
func (e *historyEngineImpl) RecordChildExecutionCompleted(
	ctx context.Context,
	req *historyservice.RecordChildExecutionCompletedRequest,
) (*historyservice.RecordChildExecutionCompletedResponse, error) {
	return recordchildworkflowcompleted.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
}

// IsActivityTaskValid - whether activity task is still valid
func (e *historyEngineImpl) IsActivityTaskValid(
	ctx context.Context,
	req *historyservice.IsActivityTaskValidRequest,
) (*historyservice.IsActivityTaskValidResponse, error) {
	return isactivitytaskvalid.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
}

// IsWorkflowTaskValid - whether workflow task is still valid
func (e *historyEngineImpl) IsWorkflowTaskValid(
	ctx context.Context,
	req *historyservice.IsWorkflowTaskValidRequest,
) (*historyservice.IsWorkflowTaskValidResponse, error) {
	return isworkflowtaskvalid.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
}

func (e *historyEngineImpl) VerifyChildExecutionCompletionRecorded(
	ctx context.Context,
	req *historyservice.VerifyChildExecutionCompletionRecordedRequest,
) (*historyservice.VerifyChildExecutionCompletionRecordedResponse, error) {
	return verifychildworkflowcompletionrecorded.Invoke(
		ctx,
		req,
		e.workflowConsistencyChecker,
		e.shardContext,
		e.workflowResendScheduler,
	)
}

func (e *historyEngineImpl) ReplicateEventsV2(
	ctx context.Context,
	replicateRequest *historyservice.ReplicateEventsV2Request,
) error {
	return e.nDCHistoryReplicator.ApplyEvents(ctx, replicateRequest)
}

func (e *historyEngineImpl) ReplicateHistoryEvents(
	ctx context.Context,
	workflowKey definition.WorkflowKey,
	baseExecutionInfo *workflowspb.BaseExecutionInfo,
	versionHistoryItems []*historyspb.VersionHistoryItem,
	historyEvents [][]*historypb.HistoryEvent,
	newEvents []*historypb.HistoryEvent,
	newRunID string,
) error {
	return e.nDCHistoryReplicator.ReplicateHistoryEvents(
		ctx,
		workflowKey,
		baseExecutionInfo,
		versionHistoryItems,
		historyEvents,
		newEvents,
		newRunID,
	)
}

func (e *historyEngineImpl) SyncActivity(
	ctx context.Context,
	request *historyservice.SyncActivityRequest,
) error {
	return e.nDCActivityStateReplicator.SyncActivityState(ctx, request)
}

func (e *historyEngineImpl) SyncActivities(
	ctx context.Context,
	request *historyservice.SyncActivitiesRequest,
) error {
	return e.nDCActivityStateReplicator.SyncActivitiesState(ctx, request)
}

func (e *historyEngineImpl) SyncHSM(
	ctx context.Context,
	request *historyi.SyncHSMRequest,
) error {
	return e.nDCHSMStateReplicator.SyncHSMState(ctx, request)
}

func (e *historyEngineImpl) BackfillHistoryEvents(
	ctx context.Context,
	request *historyi.BackfillHistoryEventsRequest,
) error {
	return e.nDCHistoryReplicator.BackfillHistoryEvents(ctx, request)
}

// ReplicateWorkflowState is an experimental method to replicate workflow state. This should not expose outside of history service role.
func (e *historyEngineImpl) ReplicateWorkflowState(
	ctx context.Context,
	request *historyservice.ReplicateWorkflowStateRequest,
) error {
	return e.nDCWorkflowStateReplicator.SyncWorkflowState(ctx, request)
}

func (e *historyEngineImpl) ReplicateVersionedTransition(
	ctx context.Context,
	archetypeID chasm.ArchetypeID,
	artifact *replicationspb.VersionedTransitionArtifact,
	sourceClusterName string,
) error {
	return e.nDCWorkflowStateReplicator.ReplicateVersionedTransition(ctx, archetypeID, artifact, sourceClusterName)
}

func (e *historyEngineImpl) ImportWorkflowExecution(
	ctx context.Context,
	request *historyservice.ImportWorkflowExecutionRequest,
) (*historyservice.ImportWorkflowExecutionResponse, error) {
	historyEvents, err := ndc.DeserializeBlobs(e.serializer, request.HistoryBatches)
	if err != nil {
		return nil, err
	}
	token, eventsApplied, err := e.nDCHistoryImporter.ImportWorkflow(
		ctx,
		definition.NewWorkflowKey(
			request.NamespaceId,
			request.Execution.GetWorkflowId(),
			request.Execution.GetRunId(),
		),
		request.VersionHistory.Items,
		historyEvents,
		request.Token,
	)
	if err != nil {
		return nil, err
	}
	return &historyservice.ImportWorkflowExecutionResponse{
		Token:         token,
		EventsApplied: eventsApplied,
	}, nil
}

func (e *historyEngineImpl) SyncShardStatus(
	ctx context.Context,
	request *historyservice.SyncShardStatusRequest,
) error {

	clusterName := request.GetSourceCluster()
	now := timestamp.TimeValue(request.GetStatusTime())

	// here there are 3 main things
	// 1. update the view of remote cluster's shard time
	// 2. notify the timer gate in the timer queue standby processor
	// 3, notify the transfer (essentially a no op, just put it here so it looks symmetric)
	e.shardContext.SetCurrentTime(clusterName, now)
	for _, processor := range e.queueProcessors {
		processor.NotifyNewTasks([]tasks.Task{})
	}
	return nil
}

// ResetWorkflowExecution terminates current workflow (if running) and replay & create new workflow
// Consistency guarantee: always write
func (e *historyEngineImpl) ResetWorkflowExecution(
	ctx context.Context,
	req *historyservice.ResetWorkflowExecutionRequest,
) (*historyservice.ResetWorkflowExecutionResponse, error) {
	invoke := func(ctx context.Context) (*historyservice.ResetWorkflowExecutionResponse, error) {
		return resetworkflow.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker, e.matchingClient, e.versionCache, e.workerDeploymentClient.SignalVersionReactivation)
	}
	if _, isSync, err := syncreplication.OptionsFromIncoming(ctx); err != nil || !isSync {
		if err != nil {
			return nil, err
		}
		return invoke(ctx)
	}
	// Replicated reset (surface-client SURF-C-3): the reset run is held like a sync start (its first
	// workflow task waits for the passive), the current run's termination is a replicated close, and
	// the reply waits for the passive to confirm the reset run. A retry with the same request id
	// dedupes to the reset run (existing reset dedupe) and re-runs the barrier.
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(req.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	workflowID := req.GetResetRequest().GetWorkflowExecution().GetWorkflowId()
	requestID := req.GetResetRequest().GetRequestId()
	call, err := syncreplication.PlanClientWrite(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry,
		commonsyncreplication.PurposeReset, syncreplication.ClientWriteInput, workflowID, "",
		func(ms historyi.MutableState) bool {
			return requestID != "" && ms.GetExecutionState().GetCreateRequestId() == requestID
		})
	if err != nil {
		return nil, err
	}
	if call == nil {
		return invoke(ctx)
	}
	resp, err := invoke(commonsyncreplication.WithStartSpec(ctx, call.Spec))
	if err != nil {
		return nil, err
	}
	if call.AsyncDegraded {
		resp.ReplicationStatus = enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK
		return resp, nil
	}
	resp.ReplicationStatus, err = syncreplication.BarrierKey(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, call,
		workflowID, resp.GetRunId(), commonsyncreplication.KeyStart)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// UpdateWorkflowExecutionOptions updates the options of a specific workflow execution.
// Can be used to set and unset versioning behavior override.
func (e *historyEngineImpl) UpdateWorkflowExecutionOptions(
	ctx context.Context,
	req *historyservice.UpdateWorkflowExecutionOptionsRequest,
) (*historyservice.UpdateWorkflowExecutionOptionsResponse, error) {
	invoke := func(ctx context.Context) (*historyservice.UpdateWorkflowExecutionOptionsResponse, error) {
		return updateworkflowoptions.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker, e.matchingClient, e.versionCache, e.workerDeploymentClient.SignalVersionReactivation)
	}
	if _, isSync, err := syncreplication.OptionsFromIncoming(ctx); err != nil || !isSync {
		if err != nil {
			return nil, err
		}
		return invoke(ctx)
	}
	// Replicated options update (surface-client SURF-C-5): tagged like a replicated signal (the next
	// workflow task, which is routed by the new options, is held) and the reply waits for the passive.
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(req.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	execution := req.GetUpdateRequest().GetWorkflowExecution()
	call, err := syncreplication.PlanClientWrite(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry,
		commonsyncreplication.PurposeUpdateOptions, syncreplication.ClientWriteInput, execution.GetWorkflowId(), execution.GetRunId(), nil)
	if err != nil {
		return nil, err
	}
	if call == nil {
		return invoke(ctx)
	}
	resp, err := invoke(api.WithTransactionHook(ctx, call))
	if err != nil {
		return nil, err
	}
	resp.ReplicationStatus, err = syncreplication.FinishClientWrite(ctx, e.shardContext, nsEntry, call, execution.GetWorkflowId())
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (e *historyEngineImpl) NotifyNewHistoryEvent(
	notification *events.Notification,
) {

	e.eventNotifier.NotifyNewHistoryEvent(notification)
}

func (e *historyEngineImpl) NotifyFastForwardUpdate(
	key notification.TimeSkippingNotificationKey,
	fastforwardNotification *notification.TimeSkippingFastForwardNotification,
) {
	if e.fastForwardNotifier == nil {
		// Always set by NewEngineWithShardContext; a nil here means a hand-built engine.
		// Fast-forward notification is best-effort (waiters re-poll on timeout), so log and
		// skip rather than panic.
		e.logger.Warn("fastForwardNotifier is not configured; skipping time skipping fast-forward notification",
			tag.WorkflowNamespaceID(key.NamespaceID),
			tag.WorkflowID(key.WorkflowID))
		return
	}
	e.fastForwardNotifier.Notify(key, fastforwardNotification)
}

func (e *historyEngineImpl) NotifyChasmExecution(executionKey chasm.ExecutionKey, componentRef []byte) {
	if e.chasmEngine != nil {
		e.chasmEngine.NotifyExecution(executionKey)
	}
}

func (e *historyEngineImpl) NotifyNewTasks(
	newTasks map[tasks.Category][]tasks.Task,
) {
	for category, tasksByCategory := range newTasks {
		// TODO: make replicatorProcessor part of queueProcessors list
		// and get rid of the special case here.
		if category == tasks.CategoryReplication {
			if e.replicationAckMgr != nil {
				e.replicationAckMgr.NotifyNewTasks(tasksByCategory)
			}
			continue
		}

		if len(tasksByCategory) > 0 {
			proc, ok := e.queueProcessors[category]
			if !ok {
				// On shard reload it sends fake tasks to wake up the queue processors. Only log if there are "real"
				// tasks that can't be processed.
				if _, ok := tasksByCategory[0].(*tasks.FakeTask); !ok {
					e.logger.Error("Skipping notification for new tasks, processor not registered", tag.TaskCategoryID(category.ID()))
				}
				continue
			}
			proc.NotifyNewTasks(tasksByCategory)
		}
	}
}

func (e *historyEngineImpl) GetReplicationMessages(
	ctx context.Context,
	pollingCluster string,
	ackMessageID int64,
	ackTimestamp time.Time,
	queryMessageID int64,
) (*replicationspb.ReplicationMessages, error) {
	return replicationapi.GetTasks(ctx, e.shardContext, e.replicationAckMgr, pollingCluster, ackMessageID, ackTimestamp, queryMessageID)
}

func (e *historyEngineImpl) SubscribeReplicationNotification(
	clusterName string,
) (notifyCh <-chan struct{}, subscribeId string) {
	return e.replicationAckMgr.SubscribeNotification(clusterName)
}

func (e *historyEngineImpl) UnsubscribeReplicationNotification(subscriberID string) {
	e.replicationAckMgr.UnsubscribeNotification(subscriberID)
}

func (e *historyEngineImpl) ConvertReplicationTask(
	ctx context.Context,
	task tasks.Task,
	clusterID int32,
) (*replicationspb.ReplicationTask, error) {
	if testhooks.Enabled {
		hook, ok := testhooks.Get(
			e.testHooks,
			testhooks.HistoryReplicationTaskConversionInterceptor,
			namespace.ID(task.GetNamespaceID()),
		)
		if ok {
			return hook(task, func() (*replicationspb.ReplicationTask, error) {
				return e.replicationAckMgr.ConvertTaskByCluster(ctx, task, clusterID)
			})
		}
	}
	return e.replicationAckMgr.ConvertTaskByCluster(ctx, task, clusterID)
}

func (e *historyEngineImpl) GetReplicationTasksIter(
	ctx context.Context,
	pollingCluster string,
	minInclusiveTaskID int64,
	maxExclusiveTaskID int64,
) (collection.Iterator[tasks.Task], error) {
	return e.replicationAckMgr.GetReplicationTasksIter(ctx, pollingCluster, minInclusiveTaskID, maxExclusiveTaskID)
}

func (e *historyEngineImpl) GetMaxReplicationTaskInfo() (int64, time.Time) {
	return e.replicationAckMgr.GetMaxTaskInfo()
}

func (e *historyEngineImpl) GetDLQReplicationMessages(
	ctx context.Context,
	taskInfos []*replicationspb.ReplicationTaskInfo,
) ([]*replicationspb.ReplicationTask, error) {
	return replicationapi.GetDLQTasks(ctx, e.shardContext, e.replicationAckMgr, taskInfos)
}

func (e *historyEngineImpl) ReapplyEvents(
	ctx context.Context,
	namespaceUUID namespace.ID,
	workflowID string,
	runID string,
	reapplyEvents []*historypb.HistoryEvent,
) error {
	return reapplyevents.Invoke(ctx, namespaceUUID, workflowID, runID, reapplyEvents, e.shardContext, e.workflowConsistencyChecker, e.workflowResetter, e.eventsReapplier)
}

func (e *historyEngineImpl) GetDLQMessages(
	ctx context.Context,
	request *historyservice.GetDLQMessagesRequest,
) (*historyservice.GetDLQMessagesResponse, error) {
	return replicationadmin.GetDLQ(ctx, request, e.shardContext, e.replicationDLQHandler)
}

func (e *historyEngineImpl) PurgeDLQMessages(
	ctx context.Context,
	request *historyservice.PurgeDLQMessagesRequest,
) (*historyservice.PurgeDLQMessagesResponse, error) {
	return replicationadmin.PurgeDLQ(ctx, request, e.shardContext, e.replicationDLQHandler)
}

func (e *historyEngineImpl) MergeDLQMessages(
	ctx context.Context,
	request *historyservice.MergeDLQMessagesRequest,
) (*historyservice.MergeDLQMessagesResponse, error) {
	return replicationadmin.MergeDLQ(ctx, request, e.shardContext, e.replicationDLQHandler)
}

func (e *historyEngineImpl) RebuildMutableState(
	ctx context.Context,
	namespaceUUID namespace.ID,
	execution *commonpb.WorkflowExecution,
) error {
	return e.workflowRebuilder.rebuild(
		ctx,
		definition.NewWorkflowKey(
			namespaceUUID.String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
		),
	)
}

func (e *historyEngineImpl) RefreshWorkflowTasks(
	ctx context.Context,
	namespaceUUID namespace.ID,
	execution *commonpb.WorkflowExecution,
	archetypeID chasm.ArchetypeID,
) (retError error) {
	return refreshworkflow.Invoke(
		ctx,
		definition.NewWorkflowKey(namespaceUUID.String(), execution.WorkflowId, execution.RunId),
		archetypeID,
		e.shardContext,
		e.workflowConsistencyChecker,
	)
}

func (e *historyEngineImpl) GenerateLastHistoryReplicationTasks(
	ctx context.Context,
	request *historyservice.GenerateLastHistoryReplicationTasksRequest,
) (_ *historyservice.GenerateLastHistoryReplicationTasksResponse, retError error) {
	return replicationapi.GenerateTask(ctx, request, e.shardContext, e.workflowConsistencyChecker)
}

func (e *historyEngineImpl) GetReplicationStatus(
	ctx context.Context,
	request *historyservice.GetReplicationStatusRequest,
) (_ *historyservice.ShardReplicationStatus, retError error) {
	return replicationapi.GetStatus(ctx, request, e.shardContext, e.replicationAckMgr)
}

func (e *historyEngineImpl) GetWorkflowExecutionHistory(
	ctx context.Context,
	request *historyservice.GetWorkflowExecutionHistoryRequest,
) (_ *historyservice.GetWorkflowExecutionHistoryResponseWithRaw, retError error) {
	return getworkflowexecutionhistory.Invoke(ctx, e.shardContext, e.workflowConsistencyChecker, e.versionChecker, e.eventNotifier, request, e.persistenceVisibilityMgr)
}

func (e *historyEngineImpl) GetWorkflowExecutionHistoryReverse(
	ctx context.Context,
	request *historyservice.GetWorkflowExecutionHistoryReverseRequest,
) (_ *historyservice.GetWorkflowExecutionHistoryReverseResponse, retError error) {
	return getworkflowexecutionhistoryreverse.Invoke(ctx, e.shardContext, e.workflowConsistencyChecker, e.eventNotifier, request, e.persistenceVisibilityMgr)
}

func (e *historyEngineImpl) GetWorkflowExecutionRawHistory(ctx context.Context, request *historyservice.GetWorkflowExecutionRawHistoryRequest) (*historyservice.GetWorkflowExecutionRawHistoryResponse, error) {
	return getworkflowexecutionrawhistory.Invoke(ctx, e.shardContext, e.workflowConsistencyChecker, e.eventNotifier, request)
}

func (e *historyEngineImpl) GetWorkflowExecutionRawHistoryV2(
	ctx context.Context,
	request *historyservice.GetWorkflowExecutionRawHistoryV2Request,
) (_ *historyservice.GetWorkflowExecutionRawHistoryV2Response, retError error) {
	return getworkflowexecutionrawhistoryv2.Invoke(ctx, e.shardContext, e.workflowConsistencyChecker, e.eventNotifier, request)
}

func (e *historyEngineImpl) AddTasks(
	ctx context.Context,
	request *historyservice.AddTasksRequest,
) (_ *historyservice.AddTasksResponse, retError error) {
	return addtasks.Invoke(
		ctx,
		e.shardContext,
		e.serializer,
		int(e.config.NumberOfShards),
		request,
		e.taskCategoryRegistry,
	)
}

func (e *historyEngineImpl) ListTasks(
	ctx context.Context,
	request *historyservice.ListTasksRequest,
) (_ *historyservice.ListTasksResponse, retError error) {
	return listtasks.Invoke(
		ctx,
		e.taskCategoryRegistry,
		e.executionManager,
		request,
	)
}

// StateMachineEnvironment implements shard.Engine.
func (e *historyEngineImpl) StateMachineEnvironment(
	operationTag metrics.Tag,
) hsm.Environment {
	return &stateMachineEnvironment{
		shardContext:   e.shardContext,
		cache:          e.workflowCache,
		metricsHandler: e.metricsHandler.WithTags(operationTag),
		logger:         e.logger,
	}
}

func (e *historyEngineImpl) SyncWorkflowState(ctx context.Context, request *historyservice.SyncWorkflowStateRequest) (_ *historyservice.SyncWorkflowStateResponse, retErr error) {
	return replicationapi.SyncWorkflowState(ctx, request, e.replicationProgressCache, e.syncStateRetriever, e.logger)
}

// EnsureReplicated answers a sync replication barrier request (passive side).
func (e *historyEngineImpl) EnsureReplicated(ctx context.Context, request *historyservice.EnsureReplicatedRequest) (*historyservice.EnsureReplicatedResponse, error) {
	return syncreplication.WrapPassiveEnsure(ctx, e.shardContext.GetClusterMetadata().GetCurrentClusterName(), request.GetNamespaceId(), request,
		func() (*historyservice.EnsureReplicatedResponse, error) { return e.ensureReplicated(ctx, request) })
}

func (e *historyEngineImpl) ensureReplicated(ctx context.Context, request *historyservice.EnsureReplicatedRequest) (*historyservice.EnsureReplicatedResponse, error) {
	return syncreplication.HandleEnsureReplicated(ctx, request, e.shardContext, e.workflowConsistencyChecker,
		func(ctx context.Context, archetypeID chasm.ArchetypeID, artifact *replicationspb.VersionedTransitionArtifact, sourceCluster string) error {
			return e.ReplicateVersionedTransition(ctx, archetypeID, artifact, sourceCluster)
		},
		func(ctx context.Context, key definition.WorkflowKey) error {
			_, err := e.DeleteWorkflowExecution(ctx, &historyservice.DeleteWorkflowExecutionRequest{
				NamespaceId:       key.NamespaceID,
				WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: key.WorkflowID, RunId: key.RunID},
			})
			return err
		}, e.logger)
}

func (e *historyEngineImpl) UpdateActivityOptions(
	ctx context.Context,
	request *historyservice.UpdateActivityOptionsRequest,
) (*historyservice.UpdateActivityOptionsResponse, error) {
	return updateactivityoptions.Invoke(ctx, request, e.shardContext, e.workflowConsistencyChecker)
}

func (e *historyEngineImpl) PauseActivity(
	ctx context.Context,
	request *historyservice.PauseActivityRequest,
) (*historyservice.PauseActivityResponse, error) {
	return pauseactivity.Invoke(ctx, request, e.shardContext, e.workflowConsistencyChecker)
}

func (e *historyEngineImpl) UnpauseActivity(
	ctx context.Context,
	request *historyservice.UnpauseActivityRequest,
) (*historyservice.UnpauseActivityResponse, error) {
	return unpauseactivity.Invoke(ctx, request, e.shardContext, e.workflowConsistencyChecker)
}

func (e *historyEngineImpl) ResetActivity(
	ctx context.Context,
	request *historyservice.ResetActivityRequest,
) (*historyservice.ResetActivityResponse, error) {
	return resetactivity.Invoke(ctx, request, e.shardContext, e.workflowConsistencyChecker)
}

func (e *historyEngineImpl) PauseWorkflowExecution(
	ctx context.Context,
	req *historyservice.PauseWorkflowExecutionRequest,
) (resp *historyservice.PauseWorkflowExecutionResponse, retError error) {
	return pauseworkflow.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
}

func (e *historyEngineImpl) UnpauseWorkflowExecution(
	ctx context.Context,
	req *historyservice.UnpauseWorkflowExecutionRequest,
) (resp *historyservice.UnpauseWorkflowExecutionResponse, retError error) {
	return unpauseworkflow.Invoke(ctx, req, e.shardContext, e.workflowConsistencyChecker)
}

// planUpdateWithStart decides whether an Update-with-Start is a sync replication request (UPD-7):
// a replication header on EITHER operation makes the start a sync start and the reply wait for the
// update's reported stage. ok=false: run it as usual.
func (e *historyEngineImpl) planUpdateWithStart(
	ctx context.Context,
	request *historyservice.ExecuteMultiOperationRequest,
) (syncreplication.StartPlan, bool, error) {
	if len(request.GetOperations()) != 2 {
		return syncreplication.StartPlan{}, false, nil
	}
	startReq := request.GetOperations()[0].GetStartWorkflow().GetStartRequest()
	updReq := request.GetOperations()[1].GetUpdateWorkflow().GetRequest().GetRequest()
	opts, isSync, err := commonsyncreplication.FromHeader(startReq.GetHeader())
	if err != nil {
		return syncreplication.StartPlan{}, false, serviceerror.NewInvalidArgument(err.Error())
	}
	if !isSync {
		if opts, isSync, err = commonsyncreplication.FromHeader(updReq.GetInput().GetHeader()); err != nil {
			return syncreplication.StartPlan{}, false, serviceerror.NewInvalidArgument(err.Error())
		}
	}
	if !isSync {
		return syncreplication.StartPlan{}, false, nil
	}
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(request.GetNamespaceId()))
	if err != nil {
		return syncreplication.StartPlan{}, false, err
	}
	if !syncreplication.UpdatesEnabled(e.shardContext, nsEntry) {
		// Fail closed (SURF-C-SDK1).
		return syncreplication.StartPlan{}, false, syncreplication.RejectNotEnabled(e.shardContext, nsEntry, opts, "update-with-start")
	}
	plan, err := syncreplication.PlanStart(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, opts,
		startReq.GetWorkflowId(), startReq.GetRequestId())
	if err != nil {
		// Degraded + FAIL: nothing committed, the update was never admitted.
		return syncreplication.StartPlan{}, false, err
	}
	return plan, plan.Enabled, nil
}

func (e *historyEngineImpl) executeSyncUpdateWithStart(
	ctx context.Context,
	request *historyservice.ExecuteMultiOperationRequest,
	plan syncreplication.StartPlan,
) (*historyservice.ExecuteMultiOperationResponse, error) {
	nsEntry, err := e.shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(request.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	startReq := request.GetOperations()[0].GetStartWorkflow().GetStartRequest()
	updReq := request.GetOperations()[1].GetUpdateWorkflow().GetRequest().GetRequest()
	if plan.AsyncDegraded {
		// Neither the start nor the update is tagged.
		syncreplication.StripSyncRequest(startReq.GetHeader())
		syncreplication.StripSyncRequest(updReq.GetInput().GetHeader())
	} else if _, tagged, _ := commonsyncreplication.FromHeader(updReq.GetInput().GetHeader()); !tagged {
		// Only the start op carried the header: the update is replicated too (UPD-7 A).
		if updReq.GetInput() != nil {
			if updReq.Input.Header == nil {
				updReq.Input.Header = &commonpb.Header{}
			}
			if updReq.Input.Header.Fields == nil {
				updReq.Input.Header.Fields = map[string]*commonpb.Payload{}
			}
			updReq.Input.Header.Fields[commonsyncreplication.HeaderKey] = commonsyncreplication.NewHeaderPayload(plan.Options)
		}
	}
	resp, err := multioperation.Invoke(
		syncreplication.WithStartSpec(ctx, plan.Spec),
		request,
		e.shardContext,
		e.workflowConsistencyChecker,
		e.tokenSerializer,
		e.matchingClient,
		e.versionCache,
		e.workerDeploymentClient.SignalVersionReactivation,
		e.testHooks,
	)
	if err != nil || len(resp.GetResponses()) != 2 {
		return resp, err
	}
	startResp := resp.GetResponses()[0].GetStartWorkflow()
	updResp := resp.GetResponses()[1].GetUpdateWorkflow().GetResponse()
	workflowID := startReq.GetWorkflowId()
	startStatus, err := syncreplication.FinishStart(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry, plan,
		workflowID, startResp.GetRunId(), !startResp.GetStarted())
	if err != nil {
		return nil, err
	}
	updStatus, err := syncreplication.FinishUpdate(ctx, e.shardContext, e.workflowConsistencyChecker, nsEntry,
		syncreplication.UpdatePlan{Enabled: true, AsyncDegraded: plan.AsyncDegraded, Options: plan.Options, Timeout: plan.Timeout},
		syncreplication.UpdateResponse{
			Key:      definition.NewWorkflowKey(request.GetNamespaceId(), workflowID, startResp.GetRunId()),
			UpdateID: updReq.GetMeta().GetUpdateId(),
			Stage:    updResp.GetStage(),
		})
	if err != nil {
		return nil, err
	}
	resp.ReplicationStatus = syncreplication.CombineStatus(startStatus, updStatus)
	return resp, nil
}
