package history

import (
	"context"
	"time"

	"go.temporal.io/server/common/namespace/nsregistry"

	"go.temporal.io/server/service/history/syncreplication"
	"go.temporal.io/testx/failpoint"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/sony/gobreaker"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	"go.temporal.io/server/chasm/lib/callback"
	"go.temporal.io/server/chasm/lib/flowcontrol"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"go.temporal.io/server/chasm/lib/namespacereplication"
	chasmnexus "go.temporal.io/server/chasm/lib/nexusoperation"
	"go.temporal.io/server/chasm/lib/scheduler"
	chasmtests "go.temporal.io/server/chasm/lib/tests"
	chasmworker "go.temporal.io/server/chasm/lib/worker"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common"
	commoncache "go.temporal.io/server/common/cache"
	commoncallbacks "go.temporal.io/server/common/callbacks"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/links"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	persistenceClient "go.temporal.io/server/common/persistence/client"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/esconfig"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/quotas/calculator"
	"go.temporal.io/server/common/resource"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/api/workflowresend"
	"go.temporal.io/server/service/history/archival"
	"go.temporal.io/server/service/history/circuitbreakerpool"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/events"
	"go.temporal.io/server/service/history/hsm"
	"go.temporal.io/server/service/history/hsm/callbacks"
	hsmnexusoperations "go.temporal.io/server/service/history/hsm/nexusoperations"
	hsmnexusworkflow "go.temporal.io/server/service/history/hsm/nexusoperations/workflow"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/replication"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/workflow"
	"go.temporal.io/server/service/history/workflow/cache"
	"go.temporal.io/server/service/worker/workerdeployment"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

var Module = fx.Options(
	resource.Module,
	fx.Provide(resource.SearchAttributeValidatorProvider),
	fx.Provide(hsm.NewRegistry),
	workflow.Module,

	shard.Module,
	events.Module,
	cache.Module,
	archival.Module,
	ChasmEngineModule,
	chasmtests.Module,
	fx.Provide(CallbackDestinationBlockedProvider),
	fx.Provide(CallbackValidatorProvider),
	fx.Provide(links.ValidatorProvider),
	fx.Provide(NexusOperationDestinationBlockedProvider),
	fx.Provide(NexusOperationDestinationThrottledProvider),
	fx.Provide(fcpb.NewConcurrencyServiceLayeredClient),
	fx.Provide(ConfigProvider), // might be worth just using provider for configs.Config directly
	fx.Provide(workflow.NewCommandHandlerRegistry),
	fx.Provide(ServiceErrorInterceptorProvider),
	fx.Provide(RetryableInterceptorProvider),
	fx.Provide(ErrorHandlerProvider),
	fx.Provide(TelemetryInterceptorProvider),
	fx.Provide(NamespaceRateLimitInterceptorProvider),
	fx.Provide(RateLimitInterceptorProvider),
	fx.Provide(HealthSignalAggregatorProvider),
	fx.Provide(HealthCheckInterceptorProvider),
	fx.Provide(ContextMetadataInterceptorProvider),
	fx.Provide(chasm.ChasmEngineInterceptorProvider),
	fx.Provide(chasm.ChasmVisibilityInterceptorProvider),
	fx.Provide(HistoryAdditionalInterceptorsProvider),
	fx.Provide(service.GrpcServerOptionsProvider),
	fx.Provide(ESProcessorConfigProvider),
	fx.Provide(VisibilityManagerConfigProvider),
	fx.Provide(VisibilityManagerProvider),
	fx.Provide(visibility.ChasmVisibilityManagerProvider),
	fx.Provide(ThrottledLoggerRpsFnProvider),
	fx.Provide(PersistenceRateLimitingParamsProvider),
	service.PersistenceLazyLoadedServiceResolverModule,
	fx.Provide(ServiceResolverProvider),
	fx.Provide(EventNotifierProvider),
	fx.Provide(WorkflowResendSchedulerProvider),
	fx.Provide(HistoryEngineFactoryProvider),
	fx.Provide(HandlerProvider),
	fx.Provide(HistoryServiceServerProvider),
	fx.Provide(ServerProvider),
	fx.Provide(NewService),
	fx.Provide(ReplicationProgressCacheProvider),
	fx.Provide(VersionMembershipCacheProvider),
	workerdeployment.ClientModule,
	fx.Provide(RoutingInfoCacheProvider),
	fx.Invoke(ServiceLifetimeHooks),
	// Sync replication failpoints are looked up per cluster (in-process multi-cluster tests run
	// several clusters in one process). The registry is nil unless failpoints are enabled.
	fx.Invoke(func(registry *failpoint.Registry, clusterMetadata cluster.Metadata) {
		if registry == nil {
			return // never clobber a registry an embedder registered directly (e.g. a CDS test node)
		}
		syncreplication.SetFailpointRegistry(clusterMetadata.GetCurrentClusterName(), registry)
		nsregistry.SetFailpointRegistry(clusterMetadata.GetCurrentClusterName(), registry)
	}),
	fx.Invoke(RegisterPreallocatedSearchAttributeMappings),
	fx.Invoke(func(
		chasmEngine chasm.Engine,
		chasmVisibilityManager chasm.VisibilityManager,
		chasmRegistry *chasm.Registry,
		testHooks testhooks.TestHooks,
	) {
		if hook, ok := testhooks.Get(
			testHooks,
			testhooks.HistoryChasmRuntimeProvider,
			testhooks.GlobalScope,
		); ok {
			hook(chasmEngine, chasmVisibilityManager, chasmRegistry)
		}
	}),

	callbacks.Module,
	hsmnexusoperations.Module,
	fx.Invoke(hsmnexusworkflow.RegisterCommandHandlers),
	activity.HistoryModule,
	chasmworker.Module,
	scheduler.Module,
	callback.Module,
	namespacereplication.Module,
	chasmnexus.Module,
	chasmworkflow.Module,
	chasmworkflow.HistoryHandlerModule,
	flowcontrol.HistoryModule,
)

// CallbackDestinationBlockedProvider lets the callback library report a callback as BLOCKED while
// the outbound queue's circuit breaker for its destination is open. Only the history service runs
// that queue, so only it can answer.
func CallbackDestinationBlockedProvider(
	outboundQueueCBPool *circuitbreakerpool.OutboundQueueCircuitBreakerPool,
) callback.DestinationBlockedFn {
	return func(namespaceID string, destination string) bool {
		cb := outboundQueueCBPool.Get(tasks.TaskGroupNamespaceIDAndDestination{
			TaskGroup:   callback.InvocationTaskGroup,
			NamespaceID: namespaceID,
			Destination: destination,
		})
		return cb.State() != gobreaker.StateClosed
	}
}

func NexusOperationDestinationBlockedProvider(
	outboundQueueCBPool *circuitbreakerpool.OutboundQueueCircuitBreakerPool,
) chasmnexus.DestinationBlockedFn {
	return func(namespaceID string, destination string) bool {
		cb := outboundQueueCBPool.Get(tasks.TaskGroupNamespaceIDAndDestination{
			TaskGroup:   chasmnexus.TaskGroupName,
			NamespaceID: namespaceID,
			Destination: destination,
		})
		return cb.State() != gobreaker.StateClosed
	}
}

func NexusOperationDestinationThrottledProvider(
	throttleState *queues.ThrottleState,
) chasmnexus.DestinationThrottledFn {
	return func(namespaceName namespace.Name, destination string) bool {
		return throttleState.IsThrottled(queues.ThrottleKey{
			Cause:         enumspb.RESOURCE_EXHAUSTED_CAUSE_CALLER_RPS_LIMIT,
			NamespaceName: namespaceName,
			Destination:   destination,
		})
	}
}

// CallbackValidatorProvider creates a callback Validator using the production dynamic config keys
// so that existing operator configurations (callback.allowedAddresses) are honored.
func CallbackValidatorProvider(dc *dynamicconfig.Collection, namespaceRegistry namespace.Registry, metricsHandler metrics.Handler, logger log.Logger) (commoncallbacks.Validator, error) {
	cfg := commoncallbacks.ValidatorConfig{
		MaxCallbacksPerExecution:         callback.MaxPerExecution.Get(dc),
		TotalCallbacksMaxSize:            callback.TotalMaxSizePerExecution.Get(dc),
		MaxIDLengthLimit:                 dynamicconfig.MaxIDLengthLimit.Get(dc),
		URLMaxLength:                     dynamicconfig.FrontendCallbackURLMaxLength.Get(dc),
		HeaderMaxSize:                    dynamicconfig.FrontendCallbackHeaderMaxSize.Get(dc),
		RejectNexusSystemHeaders:         dynamicconfig.FrontendRejectNexusSystemCallbackHeaders.Get(dc),
		MetricsHandler:                   metricsHandler,
		Logger:                           logger,
		EndpointRules:                    callback.AllowedAddresses.Get(dc),
		MaxServiceNameLength:             chasmnexus.MaxServiceNameLength.Get(dc),
		MaxOperationNameLength:           chasmnexus.MaxOperationNameLength.Get(dc),
		NexusHandlerSourceContextMaxSize: callback.NexusHandlerSourceContextMaxSize.Get(dc),
	}
	return commoncallbacks.NewValidator(cfg, namespaceRegistry)
}

func ServerProvider(grpcServerOptions []grpc.ServerOption) *grpc.Server {
	return grpc.NewServer(grpcServerOptions...)
}

func HistoryServiceServerProvider(handler *Handler) historyservice.HistoryServiceServer {
	return handler
}

func ServiceResolverProvider(
	membershipMonitor membership.Monitor,
) (membership.ServiceResolver, error) {
	return membershipMonitor.GetResolver(primitives.HistoryService)
}

func HandlerProvider(args NewHandlerArgs, lc fx.Lifecycle) (*Handler, error) {
	handler := &Handler{
		status:                 common.DaemonStatusInitialized,
		config:                 args.Config,
		nexusCompletionHandler: args.NexusCompletionHandler,
		tokenSerializer:        tasktoken.NewSerializer(),
		deepHealthCheckHandler: deepHealthCheckHandler{
			healthServer:            args.HealthServer,
			metricsHandler:          args.MetricsHandler,
			config:                  args.Config,
			historyHealthSignal:     args.HistoryHealthSignal,
			persistenceHealthSignal: args.PersistenceHealthSignal,
			startupTime:             time.Now(),
		},
		logger:                       args.Logger,
		throttledLogger:              args.ThrottledLogger,
		persistenceExecutionManager:  args.PersistenceExecutionManager,
		persistenceShardManager:      args.PersistenceShardManager,
		persistenceVisibilityManager: args.PersistenceVisibilityManager,
		historyServiceResolver:       args.HistoryServiceResolver,
		metricsHandler:               args.MetricsHandler,
		payloadSerializer:            args.PayloadSerializer,
		timeSource:                   args.TimeSource,
		namespaceRegistry:            args.NamespaceRegistry,
		saProvider:                   args.SaProvider,
		clusterMetadata:              args.ClusterMetadata,
		archivalMetadata:             args.ArchivalMetadata,
		hostInfoProvider:             args.HostInfoProvider,
		controller:                   args.ShardController,
		workflowCache:                args.WorkflowCache,
		eventNotifier:                args.EventNotifier,
		tracer:                       args.TracerProvider.Tracer(consts.LibraryName),
		taskQueueManager:             args.TaskQueueManager,
		taskCategoryRegistry:         args.TaskCategoryRegistry,
		dlqMetricsEmitter:            args.DLQMetricsEmitter,
		chasmEngine:                  args.ChasmEngine,
		chasmRegistry:                args.ChasmRegistry,
		testHooks:                    args.TestHooks,

		replicationTaskFetcherFactory:    args.ReplicationTaskFetcherFactory,
		replicationTaskConverterProvider: args.ReplicationTaskConverterFactory,
		streamReceiverMonitor:            args.StreamReceiverMonitor,
		replicationServerRateLimiter:     args.ReplicationServerRateLimiter,
		schedulerRateLimiter:             args.SchedulerRateLimiter,
	}

	// Build the Nexus handler in OnStart rather than here so that it runs after all
	// fx.Invoke functions have completed. If we built it eagerly, the dependency chain
	//
	//   activity.HistoryModule (fx.Invoke)
	//     → *library → *handler → historyservice.HistoryServiceServer
	//       → HistoryServiceServerProvider → HandlerProvider (this function)
	//
	// would force HandlerProvider to run before modules like chasmtests.Module have had
	// a chance to register their nexus services via their own fx.Invoke calls. As a
	// result, buildNexusHandler would snapshot an empty registry and h.nexusHandler
	// would remain nil, causing all StartNexusOperation calls to the system endpoint to
	// return "no nexus services registered". OnStart hooks run after ALL invokes are
	// done, so the registry is fully populated by the time we call buildNexusHandler.
	lc.Append(fx.Hook{
		OnStart: func(_ context.Context) error {
			h, err := buildNexusHandler(args.ChasmRegistry)
			if err != nil {
				return err
			}
			handler.nexusHandler = h
			return nil
		},
	})

	return handler, nil
}

func buildNexusHandler(chasmRegistry *chasm.Registry) (nexus.Handler, error) {
	nexusServices := chasmRegistry.NexusServices()
	if len(nexusServices) == 0 {
		return nil, nil
	}
	serviceRegistry := nexus.NewServiceRegistry()
	for _, svc := range nexusServices {
		// No chance of collision here since the registry would have errored out earlier.
		serviceRegistry.MustRegister(svc)
	}

	return serviceRegistry.NewHandler()
}

func HistoryEngineFactoryProvider(
	params HistoryEngineFactoryParams,
) shard.EngineFactory {
	return &historyEngineFactory{
		HistoryEngineFactoryParams: params,
	}
}

func ConfigProvider(
	dc *dynamicconfig.Collection,
	persistenceConfig config.Persistence,
) *configs.Config {
	return configs.NewConfig(
		dc,
		persistenceConfig.NumHistoryShards,
	)
}

func ServiceErrorInterceptorProvider(
	dc *dynamicconfig.Collection,
	metricsHandler metrics.Handler,
	logger log.Logger,
) *interceptor.ServiceErrorInterceptor {
	return interceptor.NewServiceErrorInterceptor(
		dynamicconfig.MaxServiceErrorMessageLength.Get(dc),
		metricsHandler,
		logger,
	)
}

func ThrottledLoggerRpsFnProvider(serviceConfig *configs.Config) resource.ThrottledLoggerRpsFn {
	return func() float64 { return float64(serviceConfig.ThrottledLogRPS()) }
}

func RetryableInterceptorProvider() *interceptor.RetryableInterceptor {
	return interceptor.NewRetryableInterceptor(
		common.CreateHistoryHandlerRetryPolicy(),
		api.IsRetryableError,
	)
}

func ErrorHandlerProvider(
	logger log.Logger,
	serviceConfig *configs.Config,
) *interceptor.RequestErrorHandler {
	return interceptor.NewRequestErrorHandler(
		logger,
		serviceConfig.LogAllReqErrors,
	)
}

func TelemetryInterceptorProvider(
	logger log.Logger,
	namespaceRegistry namespace.Registry,
	metricsHandler metrics.Handler,
	serviceConfig *configs.Config,
	requestErrorHandler *interceptor.RequestErrorHandler,
) *interceptor.TelemetryInterceptor {
	return interceptor.NewTelemetryInterceptor(
		namespaceRegistry,
		metricsHandler,
		logger,
		serviceConfig.LogAllReqErrors,
		requestErrorHandler,
	)
}

func HealthSignalAggregatorProvider(
	lc fx.Lifecycle,
	dynamicCollection *dynamicconfig.Collection,
	logger log.ThrottledLogger,
) interceptor.HealthSignalAggregator {
	aggregator := interceptor.NewHealthSignalAggregator(
		logger,
		dynamicconfig.HistoryHealthSignalMetricsEnabled.Get(dynamicCollection),
		dynamicconfig.HistoryHealthSignalUsePercentiles.Get(dynamicCollection),
		dynamicconfig.HealthCheckHistoryGRPCSettings.Get(dynamicCollection),
		dynamicconfig.PersistenceHealthSignalWindowSize.Get(dynamicCollection)(),
		dynamicconfig.PersistenceHealthSignalBufferSize.Get(dynamicCollection)(),
	)
	lc.Append(fx.StopHook(aggregator.Stop))

	return aggregator
}

func HealthCheckInterceptorProvider(
	healthSignalAggregator interceptor.HealthSignalAggregator,
) *interceptor.HealthCheckInterceptor {
	return interceptor.NewHealthCheckInterceptor(
		healthSignalAggregator,
	)
}

func ContextMetadataInterceptorProvider(logger log.Logger) *interceptor.ContextMetadataInterceptor {
	return interceptor.NewContextMetadataInterceptor(true, logger)
}

func HistoryAdditionalInterceptorsProvider(
	healthCheckInterceptor *interceptor.HealthCheckInterceptor,
	chasmRequestEngineInterceptor *chasm.ChasmEngineInterceptor,
	chasmRequestVisibilityInterceptor *chasm.ChasmVisibilityInterceptor,
) []grpc.UnaryServerInterceptor {
	return []grpc.UnaryServerInterceptor{
		healthCheckInterceptor.UnaryIntercept,
		chasmRequestEngineInterceptor.Intercept,
		chasmRequestVisibilityInterceptor.Intercept,
	}
}

func NamespaceRateLimitInterceptorProvider(
	serviceConfig *configs.Config,
	namespaceRegistry namespace.Registry,
	metricsHandler metrics.Handler,
) interceptor.NamespaceRateLimitInterceptor {

	namespaceRateFn := func(namespaceName string) float64 {
		if namespaceRPS := serviceConfig.NamespaceRPS(namespaceName); namespaceRPS > 0 {
			return float64(namespaceRPS)
		}
		// This fallback to host level rps limit when NamespaceRPS is not configured (i.e. 0)
		return float64(serviceConfig.RPS())
	}

	return interceptor.NewNamespaceRateLimitInterceptor(
		namespaceRegistry,
		configs.NewNamespaceRateLimiter(
			namespaceRateFn,
			serviceConfig.OperatorRPSRatio,
		),
		map[string]struct{}{}, // no long polls on history service
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false), // no long poll methods
		metricsHandler,
	)
}

func RateLimitInterceptorProvider(
	serviceConfig *configs.Config,
) *interceptor.RateLimitInterceptor {
	return interceptor.NewRateLimitInterceptor(
		configs.NewPriorityRateLimiter(func() float64 { return float64(serviceConfig.RPS()) }, serviceConfig.OperatorRPSRatio),
		map[string]int{
			healthpb.Health_Check_FullMethodName:                         0, // exclude health check requests from rate limiting.
			historyservice.HistoryService_DeepHealthCheck_FullMethodName: 0, // exclude deep health check requests from rate limiting.
		},
	)
}

func ESProcessorConfigProvider(
	serviceConfig *configs.Config,
) *esconfig.ProcessorConfig {
	return &esconfig.ProcessorConfig{
		IndexerConcurrency:       serviceConfig.IndexerConcurrency,
		ESProcessorNumOfWorkers:  serviceConfig.ESProcessorNumOfWorkers,
		ESProcessorBulkActions:   serviceConfig.ESProcessorBulkActions,
		ESProcessorBulkSize:      serviceConfig.ESProcessorBulkSize,
		ESProcessorFlushInterval: serviceConfig.ESProcessorFlushInterval,
		ESProcessorAckTimeout:    serviceConfig.ESProcessorAckTimeout,
	}
}

func PersistenceRateLimitingParamsProvider(
	serviceConfig *configs.Config,
	persistenceLazyLoadedServiceResolver service.PersistenceLazyLoadedServiceResolver,
	ownershipBasedQuotaScaler shard.LazyLoadedOwnershipBasedQuotaScaler,
	logger log.SnTaggedLogger,
) service.PersistenceRateLimitingParams {
	hostCalculator := calculator.NewLoggedCalculator(
		shard.NewOwnershipAwareQuotaCalculator(
			ownershipBasedQuotaScaler,
			persistenceLazyLoadedServiceResolver,
			serviceConfig.PersistenceMaxQPS,
			serviceConfig.PersistenceGlobalMaxQPS,
		),
		log.With(logger, tag.ComponentPersistence, tag.ScopeHost),
	)
	namespaceCalculator := calculator.NewLoggedNamespaceCalculator(
		shard.NewOwnershipAwareNamespaceQuotaCalculator(
			ownershipBasedQuotaScaler,
			persistenceLazyLoadedServiceResolver,
			serviceConfig.PersistenceNamespaceMaxQPS,
			serviceConfig.PersistenceGlobalNamespaceMaxQPS,
		),
		log.With(logger, tag.ComponentPersistence, tag.ScopeNamespace),
	)
	return service.PersistenceRateLimitingParams{
		PersistenceMaxQps: func() int {
			return int(hostCalculator.GetQuota())
		},
		PersistenceNamespaceMaxQps: func(namespace string) int {
			return int(namespaceCalculator.GetQuota(namespace))
		},
		PersistencePerShardNamespaceMaxQPS: persistenceClient.PersistencePerShardNamespaceMaxQPS(serviceConfig.PersistencePerShardNamespaceMaxQPS),
		OperatorRPSRatio:                   persistenceClient.OperatorRPSRatio(serviceConfig.OperatorRPSRatio),
		PersistenceBurstRatio:              persistenceClient.PersistenceBurstRatio(serviceConfig.PersistenceQPSBurstRatio),
		DynamicRateLimitingParams:          persistenceClient.DynamicRateLimitingParams(serviceConfig.PersistenceDynamicRateLimitingParams),
	}
}

func VisibilityManagerConfigProvider(
	esProcessorConfig *esconfig.ProcessorConfig,
	serviceConfig *configs.Config,
) *visibility.ManagerConfig {
	return &visibility.ManagerConfig{
		EsProcessorConfig: esProcessorConfig,

		MaxReadQPS:                     serviceConfig.VisibilityPersistenceMaxReadQPS,
		MaxWriteQPS:                    serviceConfig.VisibilityPersistenceMaxWriteQPS,
		OperatorRPSRatio:               serviceConfig.OperatorRPSRatio,
		SlowQueryThreshold:             serviceConfig.VisibilityPersistenceSlowQueryThreshold,
		EnableReadFromSecondary:        serviceConfig.EnableReadFromSecondaryVisibility,
		EnableShadowReadMode:           serviceConfig.VisibilityEnableShadowReadMode,
		SecondaryVisibilityWritingMode: serviceConfig.SecondaryVisibilityWritingMode,
		DisableOrderByClause:           serviceConfig.VisibilityDisableOrderByClause,
		EnableManualPagination:         serviceConfig.VisibilityEnableManualPagination,
	}
}

func VisibilityManagerProvider(
	managerParams visibility.ManagerParams,
	managerConfig *visibility.ManagerConfig,
) (manager.VisibilityManager, error) {
	return visibility.NewManager(&managerParams, managerConfig)
}

func ChasmVisibilityManagerProvider(
	chasmRegistry *chasm.Registry,
	nsRegistry namespace.Registry,
	visibilityManager manager.VisibilityManager,
) chasm.VisibilityManager {
	return visibility.NewChasmVisibilityManager(
		chasmRegistry,
		nsRegistry,
		visibilityManager,
	)
}

func EventNotifierProvider(
	timeSource clock.TimeSource,
	metricsHandler metrics.Handler,
	config *configs.Config,
) events.Notifier {
	return events.NewNotifier(
		timeSource,
		metricsHandler,
		config.GetShardID,
	)
}

func ServiceLifetimeHooks(lc fx.Lifecycle, svc *Service) {
	lc.Append(fx.StartStopHook(svc.Start, svc.Stop))
}

func WorkflowResendSchedulerProvider(
	lc fx.Lifecycle,
	serviceConfig *configs.Config,
	metricsHandler metrics.Handler,
	logger log.ThrottledLogger,
) workflowresend.Scheduler {
	schedulerLogger := log.With(
		logger,
		tag.ComponentTaskScheduler,
		tag.ScopeHost,
		tag.Operation(workflowresend.OperationName),
	)
	workflowResendScheduler := workflowresend.NewBoundedWorkflowScheduler(
		serviceConfig.WorkflowResendHostMaxInFlight,
		schedulerLogger,
		metricsHandler,
	)
	lc.Append(fx.Hook{
		OnStop: func(ctx context.Context) error {
			workflowResendScheduler.InitiateShutdown()

			shutdownCtx, cancel := context.WithTimeout(ctx, time.Minute)
			defer cancel()
			stopped := make(chan struct{})
			go func() {
				workflowResendScheduler.WaitShutdown()
				close(stopped)
			}()
			select {
			case <-stopped:
				return nil
			case <-shutdownCtx.Done():
				schedulerLogger.Warn("Workflow resend scheduler timed out during shutdown", tag.Error(shutdownCtx.Err()))
				return shutdownCtx.Err()
			}
		},
	})
	return workflowResendScheduler
}

func ReplicationProgressCacheProvider(
	lc fx.Lifecycle,
	serviceConfig *configs.Config,
	logger log.Logger,
	handler metrics.Handler,
) replication.ProgressCache {
	c := replication.NewProgressCache(serviceConfig, logger, handler)
	lc.Append(fx.StartStopHook(c.Start, c.Stop))
	return c
}

func VersionMembershipCacheProvider(
	lc fx.Lifecycle,
	serviceConfig *configs.Config,
	metricsHandler metrics.Handler,
) worker_versioning.VersionMembershipAndReactivationStatusCache {
	c := commoncache.New(serviceConfig.VersionMembershipCacheMaxSize(), &commoncache.Options{
		TTL: max(1*time.Second, serviceConfig.VersionMembershipCacheTTL()),
	})
	lc.Append(fx.Hook{
		OnStop: func(context.Context) error {
			c.Stop()
			return nil
		},
	})
	return worker_versioning.NewVersionMembershipAndReactivationStatusCache(c, metricsHandler)
}

func RoutingInfoCacheProvider(
	lc fx.Lifecycle,
	serviceConfig *configs.Config,
	metricsHandler metrics.Handler,
) worker_versioning.RoutingInfoCache {
	c := commoncache.New(serviceConfig.RoutingInfoCacheMaxSize(), &commoncache.Options{
		TTL: max(1*time.Second, serviceConfig.RoutingInfoCacheTTL()),
	})
	lc.Append(fx.Hook{
		OnStop: func(context.Context) error {
			c.Stop()
			return nil
		},
	})
	return worker_versioning.NewRoutingInfoCache(c, metricsHandler)
}
