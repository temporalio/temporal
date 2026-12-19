package frontend

import (
	"fmt"
	"net"

	"github.com/gorilla/mux"
	otellog "go.opentelemetry.io/otel/log"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	chasmcallback "go.temporal.io/server/chasm/lib/callback"
	"go.temporal.io/server/chasm/lib/namespacereplication"
	namespacereplicationpb "go.temporal.io/server/chasm/lib/namespacereplication/gen/namespacereplicationpb/v1"
	chasmnexus "go.temporal.io/server/chasm/lib/nexusoperation"
	chasmscheduler "go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	chasmtests "go.temporal.io/server/chasm/lib/tests"
	chasmworker "go.temporal.io/server/chasm/lib/worker"
	workerstatepb "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/archiver"
	"go.temporal.io/server/common/archiver/provider"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/callbacks"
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
	"go.temporal.io/server/common/namespace/nsreplication"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/common/quotas/calculator"
	"go.temporal.io/server/common/resource"
	"go.temporal.io/server/common/rpc"
	"go.temporal.io/server/common/rpc/encryption"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/telemetry"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/service"
	"go.temporal.io/server/service/frontend/configs"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/worker/scheduler"
	"go.temporal.io/server/service/worker/workerdeployment"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
)

type (
	FEReplicatorNamespaceReplicationQueue persistence.NamespaceReplicationQueue

	namespaceChecker struct {
		r namespace.Registry
	}

	// NamespaceRateLimiters holds the three per-category namespace rate limiters that
	// NamespaceRateLimitInterceptorProvider combines into a single routing rate limiter, and the
	// limiter for per-namespace system worker runtime requests.
	NamespaceRateLimiters struct {
		Execution                    quotas.RequestRateLimiter
		Visibility                   quotas.RequestRateLimiter
		NamespaceReplicationInducing quotas.RequestRateLimiter
		InternalPerNSExecution       quotas.RequestRateLimiter
	}

	// RateLimiters holds the three per-category pod-level rate limiters that
	// RateLimitInterceptorProvider combines into a single routing rate limiter.
	RateLimiters struct {
		Execution                    quotas.RequestRateLimiter
		Visibility                   quotas.RequestRateLimiter
		NamespaceReplicationInducing quotas.RequestRateLimiter
	}
)

var Module = fx.Options(
	resource.Module,
	chasmtests.Module,
	chasmworker.FrontendModule,
	scheduler.Module,
	workerdeployment.Module,
	// Note that with this approach routes may be registered in arbitrary order.
	// This is okay because our routes don't have overlapping matches.
	// The only important detail is that the PathPrefix("/") route registered in the HTTPAPIServerProvider comes last.
	// Coincidentally, this is the case today, likely because it has more dependencies that the other dependencies.
	// This approach isn't perfect but at it allows the router to be pluggable and we have enough functional test
	// coverage to catch misconfiguration.
	// A more robust approach would require using fx groups but we shouldn't overcomplicate until this becomes an issue.
	fx.Provide(MuxRouterProvider),
	fx.Provide(ConfigProvider),
	fx.Provide(ServiceErrorInterceptorProvider),
	fx.Provide(NamespaceLogInterceptorProvider),
	fx.Provide(NamespaceHandoverInterceptorProvider),
	fx.Provide(interceptor.NewRoutingKeyExtractor),
	fx.Provide(BusinessIDInterceptorProvider),
	fx.Provide(RedirectionInterceptorProvider),
	fx.Provide(ErrorHandlerProvider),
	fx.Provide(TelemetryInterceptorProvider),
	fx.Provide(RetryableInterceptorProvider),
	fx.Provide(RateLimitersProvider),
	fx.Provide(RateLimitInterceptorProvider),
	fx.Provide(interceptor.NewHealthInterceptor),
	fx.Provide(NamespaceCountLimitInterceptorProvider),
	fx.Provide(RetryDelayFloorInterceptorProvider),
	fx.Provide(NamespaceValidatorInterceptorProvider),
	fx.Provide(NamespaceRateLimitersProvider),
	fx.Provide(NamespaceRateLimitInterceptorProvider),
	fx.Provide(interceptor.NewNoopCallerRateLimitInterceptor),
	fx.Provide(SDKVersionInterceptorProvider),
	fx.Provide(CallerInfoInterceptorProvider),
	fx.Provide(SlowRequestLoggerInterceptorProvider),
	fx.Provide(MaskInternalErrorDetailsInterceptorProvider),
	fx.Provide(ContextMetadataInterceptorProvider),
	fx.Provide(GrpcServerOptionsProvider),
	fx.Provide(VisibilityManagerConfigProvider),
	fx.Provide(VisibilityManagerProvider),
	fx.Provide(AdminVisibilityManagerProvider),
	fx.Provide(ThrottledLoggerRpsFnProvider),
	fx.Provide(PersistenceRateLimitingParamsProvider),
	service.PersistenceLazyLoadedServiceResolverModule,
	fx.Provide(FEReplicatorNamespaceReplicationQueueProvider),
	fx.Provide(nsreplication.NewNoopDataMerger),
	fx.Provide(nsreplication.NewDefaultMutationDataMerger),
	fx.Provide(nsreplication.NewDefaultAdmitter),
	fx.Provide(nsreplication.NewDefaultDeliveryPolicy),
	fx.Provide(nsreplication.NewDefaultRepairPolicy),
	fx.Provide(AuthorizationInterceptorProvider),
	fx.Provide(NamespaceCheckerProvider),
	fx.Provide(func(so GrpcServerOptions) *grpc.Server { return grpc.NewServer(so.Options...) }),
	fx.Provide(CallbackValidatorProvider),
	fx.Provide(links.ValidatorProvider),
	fx.Provide(HandlerProvider),
	fx.Provide(AdminHandlerProvider),
	fx.Provide(NamespaceMutationTaskExecutorProvider),
	fx.Provide(NamespaceDLQHandlerProvider),
	fx.Provide(NamespaceHandlerProvider),
	fx.Provide(OperatorHandlerProvider),
	fx.Provide(NewVersionChecker),
	fx.Provide(ServiceResolverProvider),
	fx.Provide(newNexusCompletionHandler),
	fx.Provide(NewNexusOperationHTTPHandler),
	fx.Provide(newNexusCompletionHTTPHandler),
	fx.Invoke(RegisterNexusOperationHTTPHandler),
	fx.Invoke(RegisterNexusCompletionHTTPHandler),
	fx.Invoke(RegisterOpenAPIHTTPHandler),
	fx.Provide(HTTPAPIServerProvider),
	fx.Provide(NewServiceProvider),
	fx.Provide(NexusEndpointClientProvider),
	fx.Invoke(ServiceLifetimeHooks),
	fx.Provide(schedulerpb.NewSchedulerServiceLayeredClient),
	fx.Provide(namespacereplicationpb.NewNamespaceReplicationServiceLayeredClient),
	chasmnexus.FrontendModule,
	chasmscheduler.Module,
	chasmworkflow.Module,
	chasmcallback.Module,
	namespacereplication.Module,
	activity.FrontendModule,
	fx.Provide(visibility.ChasmVisibilityManagerProvider),
	fx.Provide(chasm.ChasmVisibilityInterceptorProvider),
)

func NewServiceProvider(
	serviceConfig *Config,
	server *grpc.Server,
	healthServer *health.Server,
	httpAPIServer *HTTPAPIServer,
	handler Handler,
	adminHandler *AdminHandler,
	operatorHandler *OperatorHandlerImpl,
	versionChecker *VersionChecker,
	visibilityMgr manager.VisibilityManager,
	logger log.SnTaggedLogger,
	grpcListener net.Listener,
	metricsHandler metrics.Handler,
	membershipMonitor membership.Monitor,
) *Service {
	return NewService(
		serviceConfig,
		server,
		healthServer,
		httpAPIServer,
		handler,
		adminHandler,
		operatorHandler,
		versionChecker,
		visibilityMgr,
		logger,
		grpcListener,
		metricsHandler,
		membershipMonitor,
	)
}

// GrpcServerOptions are the options to build the frontend gRPC server along
// with the interceptors that are already set in the options.
type GrpcServerOptions struct {
	Options           []grpc.ServerOption
	UnaryInterceptors []grpc.UnaryServerInterceptor
}

func AuthorizationInterceptorProvider(
	cfg *config.Config,
	serviceConfig *Config,
	logger log.Logger,
	namespaceChecker authorization.NamespaceChecker,
	metricsHandler metrics.Handler,
	authorizer authorization.Authorizer,
	claimMapper authorization.ClaimMapper,
	audienceGetter authorization.JWTAudienceMapper,
	dc *dynamicconfig.Collection,
) *authorization.Interceptor {
	return authorization.NewInterceptor(
		claimMapper,
		authorizer,
		metricsHandler,
		logger,
		namespaceChecker,
		audienceGetter,
		cfg.Global.Authorization.AuthHeaderName,
		cfg.Global.Authorization.AuthExtraHeaderName,
		serviceConfig.ExposeAuthorizerErrors,
		dynamicconfig.EnableCrossNamespaceCommands.Get(dc),
		dynamicconfig.EnablePrincipalHeader.Get(dc),
		dynamicconfig.DisableStreamingAuthorizer.Get(dc),
	)
}

func NamespaceCheckerProvider(registry namespace.Registry) authorization.NamespaceChecker {
	return &namespaceChecker{r: registry}
}

func (n *namespaceChecker) Exists(name namespace.Name) error {
	// This will get called before the namespace state validation interceptor. We want to
	// disable readthrough to avoid polluting the negative lookup cache, e.g. if this call is
	// for RegisterNamespace and the namespace doesn't exist yet.
	opts := namespace.GetNamespaceOptions{DisableReadthrough: true}
	_, err := n.r.GetNamespaceWithOptions(name, opts)
	return err
}

func GrpcServerOptionsProvider(
	logger log.Logger,
	cfg *config.Config,
	serviceConfig *Config,
	serviceName primitives.ServiceName,
	rpcFactory common.RPCFactory,
	serviceErrorInterceptor *interceptor.ServiceErrorInterceptor,
	namespaceLogInterceptor *interceptor.NamespaceLogInterceptor,
	namespaceRateLimiterInterceptor interceptor.NamespaceRateLimitInterceptor,
	namespaceCountLimiterInterceptor *interceptor.ConcurrentRequestLimitInterceptor,
	namespaceValidatorInterceptor *interceptor.NamespaceValidatorInterceptor,
	namespaceHandoverInterceptor *interceptor.NamespaceHandoverInterceptor,
	businessIDInterceptor *interceptor.RoutingKeyInterceptor,
	redirectionInterceptor *interceptor.Redirection,
	retryDelayFloorInterceptor *interceptor.RetryDelayFloorInterceptor,
	telemetryInterceptor *interceptor.TelemetryInterceptor,
	retryableInterceptor *interceptor.RetryableInterceptor,
	healthInterceptor *interceptor.HealthInterceptor,
	rateLimitInterceptor *interceptor.RateLimitInterceptor,
	traceStatsHandler telemetry.ServerStatsHandler,
	metricsStatsHandler metrics.ServerStatsHandler,
	sdkVersionInterceptor *interceptor.SDKVersionInterceptor,
	callerInfoInterceptor *interceptor.CallerInfoInterceptor,
	authInterceptor *authorization.Interceptor,
	maskInternalErrorDetailsInterceptor *interceptor.MaskInternalErrorDetailsInterceptor,
	contextMetadataInterceptor *interceptor.ContextMetadataInterceptor,
	slowRequestLoggerInterceptor *interceptor.SlowRequestLoggerInterceptor,
	chasmRequestVisibilityInterceptor *chasm.ChasmVisibilityInterceptor,
	customInterceptors []grpc.UnaryServerInterceptor,
	customStreamInterceptors []grpc.StreamServerInterceptor,
	metricsHandler metrics.Handler,
	failpoints *failpoint.Registry,
	namespaceRegistry namespace.Registry,
) GrpcServerOptions {
	kep := keepalive.EnforcementPolicy{
		MinTime:             serviceConfig.KeepAliveMinTime(),
		PermitWithoutStream: serviceConfig.KeepAlivePermitWithoutStream(),
	}
	kp := keepalive.ServerParameters{
		MaxConnectionIdle:     serviceConfig.KeepAliveMaxConnectionIdle(),
		MaxConnectionAge:      serviceConfig.KeepAliveMaxConnectionAge(),
		MaxConnectionAgeGrace: serviceConfig.KeepAliveMaxConnectionAgeGrace(),
		Time:                  serviceConfig.KeepAliveTime(),
		Timeout:               serviceConfig.KeepAliveTimeout(),
	}
	var grpcServerOptions []grpc.ServerOption
	var err error
	switch serviceName {
	case primitives.FrontendService:
		grpcServerOptions, err = rpcFactory.GetFrontendGRPCServerOptions()
	case primitives.InternalFrontendService:
		grpcServerOptions, err = rpcFactory.GetInternodeGRPCServerOptions()
	default:
		err = fmt.Errorf("unexpected frontend service name %q", serviceName)
	}
	if err != nil {
		logger.Fatal("creating gRPC server options failed", tag.Error(err))
	}
	unaryInterceptors := []grpc.UnaryServerInterceptor{
		// Order of interceptors is important
		// Mask error interceptor should be the most outer interceptor since it handle the errors format
		// Service Error Interceptor should be the next most outer interceptor on error handling
		maskInternalErrorDetailsInterceptor.Intercept,
		serviceErrorInterceptor.Intercept,
		interceptor.NewFrontendServiceErrorInterceptor(logger),
		// BusinessID interceptor extracts business ID and adds it to context for use, must be before any interceptor that touches namespaces (namespaceValidator, handoverInterceptor)
		businessIDInterceptor.Intercept,
		namespaceValidatorInterceptor.NamespaceValidateIntercept,
		namespaceLogInterceptor.Intercept, // TODO: Deprecate this with a outer custom interceptor
		metrics.NewServerMetricsContextInjectorInterceptor(),
		authInterceptor.Intercept,
		// Handover interceptor has to above redirection because the request will route to the correct cluster after handover completed.
		// And retry cannot be performed before customInterceptors.
		namespaceHandoverInterceptor.Intercept,
		redirectionInterceptor.Intercept,
		// Keep this outside telemetry so error metrics see the original limiter errors.
		retryDelayFloorInterceptor.Intercept,
		// Telemetry interceptor must be after redirection to ensure metrics are recorded in the correct cluster
		telemetryInterceptor.UnaryIntercept,
		healthInterceptor.Intercept,
		namespaceValidatorInterceptor.StateValidationIntercept,
		namespaceCountLimiterInterceptor.Intercept,
		namespaceRateLimiterInterceptor.Intercept,
		rateLimitInterceptor.Intercept,
		sdkVersionInterceptor.Intercept,
		callerInfoInterceptor.Intercept,
		slowRequestLoggerInterceptor.Intercept,
		chasmRequestVisibilityInterceptor.Intercept,
		contextMetadataInterceptor.Intercept,
	}
	if len(customInterceptors) > 0 {
		// TODO: Deprecate WithChainedFrontendGrpcInterceptors and provide a inner custom interceptor
		unaryInterceptors = append(unaryInterceptors, customInterceptors...)
	}
	resolveNamespaceID := func(name namespace.Name) namespace.ID {
		ns, err := namespaceRegistry.GetNamespaceWithOptions(name, namespace.GetNamespaceOptions{DisableReadthrough: true})
		if err != nil {
			return ""
		}
		return ns.ID()
	}
	if faultInterceptor := grpcfaults.UnaryServerInterceptor(failpoints, resolveNamespaceID); faultInterceptor != nil {
		unaryInterceptors = append(unaryInterceptors, faultInterceptor)
	}
	// retry interceptor should be the most inner interceptor
	unaryInterceptors = append(unaryInterceptors, retryableInterceptor.Intercept)

	streamInterceptor := []grpc.StreamServerInterceptor{
		authInterceptor.InterceptStream,
		telemetryInterceptor.StreamIntercept,
	}
	if len(customStreamInterceptors) > 0 {
		streamInterceptor = append(streamInterceptor, customStreamInterceptors...)
	}
	if faultInterceptor := grpcfaults.StreamServerInterceptor(failpoints, resolveNamespaceID); faultInterceptor != nil {
		streamInterceptor = append(streamInterceptor, faultInterceptor)
	}

	grpcServerOptions = append(
		grpcServerOptions,
		grpc.KeepaliveParams(kp),
		grpc.KeepaliveEnforcementPolicy(kep),
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptor...),
	)

	multiStats := rpc.MultiStatsHandler{}
	if traceStatsHandler != nil {
		multiStats = append(multiStats, traceStatsHandler)
	}
	if metricsStatsHandler != nil {
		multiStats = append(multiStats, metricsStatsHandler)
	}
	if len(multiStats) > 0 {
		grpcServerOptions = append(grpcServerOptions, grpc.StatsHandler(multiStats))
	}
	return GrpcServerOptions{Options: grpcServerOptions, UnaryInterceptors: unaryInterceptors}
}

func ConfigProvider(
	dc *dynamicconfig.Collection,
	persistenceConfig config.Persistence,
) *Config {
	return NewConfig(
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

func ThrottledLoggerRpsFnProvider(serviceConfig *Config) resource.ThrottledLoggerRpsFn {
	return func() float64 { return float64(serviceConfig.ThrottledLogRPS()) }
}

func NamespaceLogInterceptorProvider(
	namespaceLogger resource.NamespaceLogger,
	namespaceRegistry namespace.Registry,
) *interceptor.NamespaceLogInterceptor {
	return interceptor.NewNamespaceLogInterceptor(
		namespaceRegistry,
		namespaceLogger)
}

func RetryableInterceptorProvider() *interceptor.RetryableInterceptor {
	return interceptor.NewRetryableInterceptor(
		common.CreateFrontendHandlerRetryPolicy(),
		common.IsServiceHandlerRetryableError,
	)
}

func RedirectionInterceptorProvider(
	configuration *Config,
	namespaceCache namespace.Registry,
	policy config.DCRedirectionPolicy,
	logger log.Logger,
	clientBean client.Bean,
	metricsHandler metrics.Handler,
	timeSource clock.TimeSource,
	clusterMetadata cluster.Metadata,
) *interceptor.Redirection {
	return interceptor.NewRedirection(
		configuration.EnableNamespaceNotActiveAutoForwarding,
		configuration.ForceNamespaceSelectedAPIAutoForwarding,
		namespaceCache,
		policy,
		logger,
		clientBean,
		metricsHandler,
		timeSource,
		clusterMetadata,
	)
}

func BusinessIDInterceptorProvider(
	extractor interceptor.RoutingKeyExtractor,
	logger log.Logger,
) *interceptor.RoutingKeyInterceptor {
	return interceptor.NewRoutingKeyInterceptor(
		[]interceptor.RoutingKeyExtractorFunc{
			interceptor.WorkflowServiceExtractor(extractor),
		},
		logger,
	)
}

type NamespaceHandoverInterceptorParams struct {
	fx.In
	DynamicConfig                          *dynamicconfig.Collection
	NamespaceRegistry                      namespace.Registry
	Logger                                 log.Logger
	MetricsHandler                         metrics.Handler
	TimeSource                             clock.TimeSource
	RequestErrorHandler                    *interceptor.RequestErrorHandler
	AdditionalAllowedMethodsDuringHandover []string `group:"additionalAllowedMethodsDuringHandover"`
}

func NamespaceHandoverInterceptorProvider(
	params NamespaceHandoverInterceptorParams,
) *interceptor.NamespaceHandoverInterceptor {
	return interceptor.NewNamespaceHandoverInterceptor(
		params.DynamicConfig,
		params.NamespaceRegistry,
		params.MetricsHandler,
		params.Logger,
		params.TimeSource,
		params.RequestErrorHandler,
		params.AdditionalAllowedMethodsDuringHandover,
	)
}

func ErrorHandlerProvider(
	logger log.Logger,
	serviceConfig *Config,
) *interceptor.RequestErrorHandler {
	return interceptor.NewRequestErrorHandler(
		logger,
		serviceConfig.LogAllReqErrors,
	)
}

func TelemetryInterceptorProvider(
	logger log.Logger,
	metricsHandler metrics.Handler,
	namespaceRegistry namespace.Registry,
	serviceConfig *Config,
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

func getRateFnWithMetrics(rateFn quotas.RateFn, handler metrics.Handler) quotas.RateFn {
	return func() float64 {
		rate := rateFn()
		metrics.HostRPSLimit.With(handler).Record(rate)
		return rate
	}
}

func RateLimitersProvider(
	serviceConfig *Config,
	frontendServiceResolver membership.ServiceResolver,
	handler metrics.Handler,
	logger log.SnTaggedLogger,
) RateLimiters {
	rateFn := calculator.NewLoggedCalculator(
		calculator.ClusterAwareQuotaCalculator{
			MemberCounter:    frontendServiceResolver,
			PerInstanceQuota: serviceConfig.RPS,
			GlobalQuota:      serviceConfig.GlobalRPS,
		},
		log.With(logger, tag.ComponentRPCHandler, tag.ScopeHost),
	).GetQuota
	rateFnWithMetrics := getRateFnWithMetrics(rateFn, handler)

	namespaceReplicationInducingRateFn := func() float64 {
		return float64(serviceConfig.NamespaceReplicationInducingAPIsRPS())
	}

	return RateLimiters{
		Execution: configs.NewExecutionPriorityRateLimiter(
			quotas.NewDefaultIncomingRateBurst(rateFnWithMetrics), serviceConfig.OperatorRPSRatio),
		Visibility: configs.NewVisibilityPriorityRateLimiter(
			quotas.NewDefaultIncomingRateBurst(rateFn), serviceConfig.OperatorRPSRatio),
		NamespaceReplicationInducing: configs.NewNamespaceReplicationInducingAPIPriorityRateLimiter(
			quotas.NewDefaultIncomingRateBurst(namespaceReplicationInducingRateFn), serviceConfig.OperatorRPSRatio),
	}
}

func RateLimitInterceptorProvider(
	serviceConfig *Config,
	rateLimiters RateLimiters,
) *interceptor.RateLimitInterceptor {
	mapping := make(map[string]quotas.RequestRateLimiter)
	for api := range configs.APIToPriority {
		mapping[api] = rateLimiters.Execution
	}
	for api := range configs.VisibilityAPIToPriority {
		mapping[api] = rateLimiters.Visibility
	}
	for api := range configs.NamespaceReplicationInducingAPIToPriority {
		mapping[api] = rateLimiters.NamespaceReplicationInducing
	}
	for api := range configs.PodOnlyAPIToPriority { // do not mirror this loop in NamespaceRateLimitInterceptorProvider
		mapping[api] = rateLimiters.Execution
	}
	// EnableAdminPodLevelRateLimit is read once, here, at fx-graph construction time — toggling
	// it in production requires bouncing frontend pods to pick up the new value. Once the admin APIs'
	// rollout is complete, move their entries into PodOnlyAPIToPriority above and delete this branch.
	if serviceConfig.EnableAdminPodLevelRateLimit() {
		for api := range configs.AdminAPIToPriority { // do not mirror this loop in NamespaceRateLimitInterceptorProvider
			mapping[api] = rateLimiters.Execution
		}
	}

	return interceptor.NewRateLimitInterceptor(
		quotas.NewRoutingRateLimiter(mapping),
		map[string]int{
			healthpb.Health_Check_FullMethodName:                     0, // exclude health check requests from rate limiting.
			adminservice.AdminService_DeepHealthCheck_FullMethodName: 0, // exclude deep health check requests from rate limiting.
		},
	)
}

func ContextMetadataInterceptorProvider(
	logger log.Logger,
	dc *dynamicconfig.Collection,
) *interceptor.ContextMetadataInterceptor {
	setTrailer := dynamicconfig.FrontendContextMetadataSetTrailer.Get(dc)()
	return interceptor.NewContextMetadataInterceptor(setTrailer, logger)
}

func MaskInternalErrorDetailsInterceptorProvider(
	logger log.Logger,
	serviceConfig *Config,
	namespaceRegistry namespace.Registry,
) *interceptor.MaskInternalErrorDetailsInterceptor {
	return interceptor.NewMaskInternalErrorDetailsInterceptor(
		serviceConfig.MaskInternalErrorDetails, namespaceRegistry, logger,
	)
}

func NamespaceRateLimitersProvider(
	serviceName primitives.ServiceName,
	serviceConfig *Config,
	frontendServiceResolver membership.ServiceResolver,
	logger log.SnTaggedLogger,
) NamespaceRateLimiters {
	var globalNamespaceRPS, globalNamespaceVisibilityRPS, globalNamespaceNamespaceReplicationInducingAPIsRPS dynamicconfig.IntPropertyFnWithNamespaceFilter

	switch serviceName {
	case primitives.FrontendService:
		globalNamespaceRPS = serviceConfig.GlobalNamespaceRPS
		globalNamespaceVisibilityRPS = serviceConfig.GlobalNamespaceVisibilityRPS
		globalNamespaceNamespaceReplicationInducingAPIsRPS = serviceConfig.GlobalNamespaceNamespaceReplicationInducingAPIsRPS
	case primitives.InternalFrontendService:
		globalNamespaceRPS = serviceConfig.InternalFEGlobalNamespaceRPS
		globalNamespaceVisibilityRPS = serviceConfig.InternalFEGlobalNamespaceVisibilityRPS
		// Internal frontend has no special limit for this set of APIs
		globalNamespaceNamespaceReplicationInducingAPIsRPS = serviceConfig.InternalFEGlobalNamespaceRPS
	default:
		panic("invalid service name")
	}

	namespaceRateFn := calculator.NewLoggedNamespaceCalculator(
		calculator.ClusterAwareNamespaceQuotaCalculator{
			MemberCounter:    frontendServiceResolver,
			PerInstanceQuota: serviceConfig.MaxNamespaceRPSPerInstance,
			GlobalQuota:      globalNamespaceRPS,
		},
		log.With(logger, tag.ComponentRPCHandler, tag.ScopeNamespace),
	).GetQuota
	visibilityRateFn := calculator.NewLoggedNamespaceCalculator(
		calculator.ClusterAwareNamespaceQuotaCalculator{
			MemberCounter:    frontendServiceResolver,
			PerInstanceQuota: serviceConfig.MaxNamespaceVisibilityRPSPerInstance,
			GlobalQuota:      globalNamespaceVisibilityRPS,
		},
		log.With(logger, tag.ComponentVisibilityHandler, tag.ScopeNamespace),
	).GetQuota
	namespaceReplicationInducingRateFn := calculator.NewLoggedNamespaceCalculator(
		calculator.ClusterAwareNamespaceQuotaCalculator{
			MemberCounter:    frontendServiceResolver,
			PerInstanceQuota: serviceConfig.MaxNamespaceNamespaceReplicationInducingAPIsRPSPerInstance,
			GlobalQuota:      globalNamespaceNamespaceReplicationInducingAPIsRPS,
		},
		log.With(logger, tag.ComponentNamespaceReplication, tag.ScopeNamespace),
	).GetQuota
	internalPerNSRateFn := calculator.NewLoggedNamespaceCalculator(
		calculator.ClusterAwareNamespaceQuotaCalculator{
			MemberCounter:    frontendServiceResolver,
			PerInstanceQuota: serviceConfig.MaxInternalPerNSNamespaceRPSPerInstance,
			GlobalQuota:      serviceConfig.GlobalInternalPerNSNamespaceRPS,
		},
		log.With(logger, tag.ComponentRPCHandler, tag.ScopeNamespace),
	).GetQuota

	return NamespaceRateLimiters{
		Execution: quotas.NewNamespaceRequestRateLimiter(
			func(req quotas.Request) quotas.RequestRateLimiter {
				return configs.NewExecutionPriorityRateLimiter(
					quotas.NewNamespaceRateBurst(
						req.Caller,
						namespaceRateFn,
						quotas.NamespaceBurstRatioFn(serviceConfig.MaxNamespaceBurstRatioPerInstance),
					),
					serviceConfig.OperatorRPSRatio,
				)
			},
		),
		Visibility: quotas.NewNamespaceRequestRateLimiter(
			func(req quotas.Request) quotas.RequestRateLimiter {
				return configs.NewVisibilityPriorityRateLimiter(
					quotas.NewNamespaceRateBurst(
						req.Caller,
						visibilityRateFn,
						quotas.NamespaceBurstRatioFn(serviceConfig.MaxNamespaceVisibilityBurstRatioPerInstance),
					),
					serviceConfig.OperatorRPSRatio,
				)
			},
		),
		NamespaceReplicationInducing: quotas.NewNamespaceRequestRateLimiter(
			func(req quotas.Request) quotas.RequestRateLimiter {
				return configs.NewNamespaceReplicationInducingAPIPriorityRateLimiter(
					quotas.NewNamespaceRateBurst(
						req.Caller,
						namespaceReplicationInducingRateFn,
						quotas.NamespaceBurstRatioFn(serviceConfig.MaxNamespaceNamespaceReplicationInducingAPIsBurstRatioPerInstance),
					),
					serviceConfig.OperatorRPSRatio,
				)
			},
		),
		InternalPerNSExecution: quotas.NewNamespaceRequestRateLimiter(
			func(req quotas.Request) quotas.RequestRateLimiter {
				return configs.NewExecutionPriorityRateLimiter(
					quotas.NewNamespaceRateBurst(
						req.Caller,
						internalPerNSRateFn,
						quotas.NamespaceBurstRatioFn(serviceConfig.MaxNamespaceBurstRatioPerInstance),
					),
					serviceConfig.OperatorRPSRatio,
				)
			},
		),
	}
}

func NamespaceRateLimitInterceptorProvider(
	serviceName primitives.ServiceName,
	namespaceRegistry namespace.Registry,
	rateLimiters NamespaceRateLimiters,
	serviceConfig *Config,
	metricsHandler metrics.Handler,
) interceptor.NamespaceRateLimitInterceptor {
	mapping := make(map[string]quotas.RequestRateLimiter)
	for api := range configs.APIToPriority {
		mapping[api] = rateLimiters.Execution
	}
	for api := range configs.VisibilityAPIToPriority {
		mapping[api] = rateLimiters.Visibility
	}
	for api := range configs.NamespaceReplicationInducingAPIToPriority {
		mapping[api] = rateLimiters.NamespaceReplicationInducing
	}

	regular := interceptor.NewNamespaceRateLimitInterceptor(
		namespaceRegistry,
		quotas.NewRoutingRateLimiter(mapping),
		configs.PollTaskAPISet,
		serviceConfig.PollWaitForNamespaceRateLimitToken,
		metricsHandler,
	)
	// Internal-frontend serves only internal callers, so its limiter already keeps system worker traffic off the
	// public frontend's customer quota.
	if serviceName != primitives.FrontendService {
		return regular
	}
	return interceptor.NewInternalPerNSNamespaceRateLimitInterceptor(
		regular,
		// Classified runtime requests are all execution APIs, so they share one priority limiter instead of routing.
		interceptor.NewNamespaceRateLimitInterceptor(
			namespaceRegistry,
			rateLimiters.InternalPerNSExecution,
			configs.PollTaskAPISet,
			serviceConfig.PollWaitForNamespaceRateLimitToken,
			metricsHandler,
		),
		serviceConfig.EnableInternalPerNSNamespaceRPS,
	)
}

func RetryDelayFloorInterceptorProvider(
	serviceConfig *Config,
	namespaceRegistry namespace.Registry,
	metricsHandler metrics.Handler,
) *interceptor.RetryDelayFloorInterceptor {
	return interceptor.NewRetryDelayFloorInterceptor(
		namespaceRegistry,
		serviceConfig.ResourceExhaustedRetryDelayFloor,
		metricsHandler,
		[]*serviceerror.ResourceExhausted{
			interceptor.ErrNamespaceRateLimitServerBusy,
			interceptor.ErrInternalPerNSNamespaceRateLimitServerBusy,
			interceptor.ErrNamespaceCountLimitServerBusy,
		},
	)
}

func NamespaceCountLimitInterceptorProvider(
	serviceConfig *Config,
	namespaceRegistry namespace.Registry,
	serviceResolver membership.ServiceResolver,
	logger log.SnTaggedLogger,
) *interceptor.ConcurrentRequestLimitInterceptor {
	return interceptor.NewConcurrentRequestLimitInterceptor(
		namespaceRegistry,
		serviceResolver,
		logger,
		interceptor.ConcurrentRequestQuotas{
			PerInstance: serviceConfig.MaxConcurrentLongRunningRequestsPerInstance,
			Global:      serviceConfig.MaxGlobalConcurrentLongRunningRequests,
		},
		interceptor.ConcurrentRequestQuotas{
			PerInstance: serviceConfig.MaxInternalPerNSConcurrentLongRunningRequestsPerInstance,
			Global:      serviceConfig.MaxGlobalInternalPerNSConcurrentLongRunningRequests,
		},
		configs.ExecutionAPICountLimitOverride,
	)
}

type NamespaceValidatorInterceptorParams struct {
	fx.In
	ServiceConfig                          *Config
	NamespaceRegistry                      namespace.Registry
	AdditionalAllowedMethodsDuringHandover []string `group:"additionalAllowedMethodsDuringHandover"`
}

func NamespaceValidatorInterceptorProvider(
	params NamespaceValidatorInterceptorParams,
) *interceptor.NamespaceValidatorInterceptor {
	return interceptor.NewNamespaceValidatorInterceptor(
		params.NamespaceRegistry,
		params.ServiceConfig.EnableTokenNamespaceEnforcement,
		params.ServiceConfig.MaxIDLengthLimit,
		params.AdditionalAllowedMethodsDuringHandover,
	)
}

func SDKVersionInterceptorProvider() *interceptor.SDKVersionInterceptor {
	return interceptor.NewSDKVersionInterceptor()
}

func CallerInfoInterceptorProvider(
	namespaceRegistry namespace.Registry,
) *interceptor.CallerInfoInterceptor {
	return interceptor.NewCallerInfoInterceptor(namespaceRegistry)
}

func SlowRequestLoggerInterceptorProvider(
	logger log.Logger,
	dc *dynamicconfig.Collection,
) *interceptor.SlowRequestLoggerInterceptor {
	return interceptor.NewSlowRequestLoggerInterceptor(
		logger,
		dynamicconfig.SlowRequestLoggingThreshold.Get(dc),
	)
}

func PersistenceRateLimitingParamsProvider(
	serviceConfig *Config,
	persistenceLazyLoadedServiceResolver service.PersistenceLazyLoadedServiceResolver,
	logger log.SnTaggedLogger,
) service.PersistenceRateLimitingParams {
	return service.NewPersistenceRateLimitingParams(
		serviceConfig.PersistenceMaxQPS,
		serviceConfig.PersistenceGlobalMaxQPS,
		serviceConfig.PersistenceNamespaceMaxQPS,
		serviceConfig.PersistenceGlobalNamespaceMaxQPS,
		serviceConfig.PersistencePerShardNamespaceMaxQPS,
		serviceConfig.OperatorRPSRatio,
		serviceConfig.PersistenceQPSBurstRatio,
		serviceConfig.PersistenceDynamicRateLimitingParams,
		persistenceLazyLoadedServiceResolver,
		logger,
	)
}

func VisibilityManagerConfigProvider(serviceConfig *Config) *visibility.ManagerConfig {
	return &visibility.ManagerConfig{
		EsProcessorConfig: nil, // frontend visibility never write

		MaxReadQPS:                     serviceConfig.VisibilityPersistenceMaxReadQPS,
		MaxWriteQPS:                    serviceConfig.VisibilityPersistenceMaxWriteQPS,
		OperatorRPSRatio:               serviceConfig.OperatorRPSRatio,
		SlowQueryThreshold:             serviceConfig.VisibilityPersistenceSlowQueryThreshold,
		EnableReadFromSecondary:        serviceConfig.EnableReadFromSecondaryVisibility,
		EnableShadowReadMode:           serviceConfig.VisibilityEnableShadowReadMode,
		SecondaryVisibilityWritingMode: dynamicconfig.GetStringPropertyFn(visibility.SecondaryVisibilityWritingModeOff), // frontend visibility never write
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

func AdminVisibilityManagerProvider(
	visManager manager.VisibilityManager,
) (manager.AdminVisibilityManager, error) {
	adminVisManager, ok := visManager.(manager.AdminVisibilityManager)
	if !ok {
		return nil, manager.ErrNotAdminVisibilityManager
	}
	return adminVisManager, nil
}

func FEReplicatorNamespaceReplicationQueueProvider(
	namespaceReplicationQueue persistence.NamespaceReplicationQueue,
	clusterMetadata cluster.Metadata,
) FEReplicatorNamespaceReplicationQueue {
	var replicatorNamespaceReplicationQueue persistence.NamespaceReplicationQueue
	if clusterMetadata.IsGlobalNamespaceEnabled() {
		replicatorNamespaceReplicationQueue = namespaceReplicationQueue
	}
	return replicatorNamespaceReplicationQueue
}

func ServiceResolverProvider(
	membershipMonitor membership.Monitor,
	serviceName primitives.ServiceName,
) (membership.ServiceResolver, error) {
	return membershipMonitor.GetResolver(serviceName)
}

func AdminHandlerProvider(
	persistenceConfig *config.Persistence,
	configuration *Config,
	replicatorNamespaceReplicationQueue FEReplicatorNamespaceReplicationQueue,
	visibilityMgr manager.AdminVisibilityManager,
	logger log.SnTaggedLogger,
	eventLogger otellog.Logger,
	namespaceReplicationQueue persistence.NamespaceReplicationQueue,
	taskManager persistence.TaskManager,
	fairTaskManager persistence.FairTaskManager,
	persistenceExecutionManager persistence.ExecutionManager,
	clusterMetadataManager persistence.ClusterMetadataManager,
	persistenceMetadataManager persistence.MetadataManager,
	clientFactory client.Factory,
	historyClient resource.HistoryClient,
	sdkClientFactory sdk.ClientFactory,
	membershipMonitor membership.Monitor,
	hostInfoProvider membership.HostInfoProvider,
	namespaceRegistry namespace.Registry,
	saMapperProvider searchattribute.MapperProvider,
	saValidator *searchattribute.Validator,
	clusterMetadata cluster.Metadata,
	healthServer *health.Server,
	eventSerializer serialization.Serializer,
	timeSource clock.TimeSource,
	taskCategoryRegistry tasks.TaskCategoryRegistry,
	matchingClient resource.MatchingClient,
	chasmRegistry *chasm.Registry,
	namespaceDataMerger nsreplication.NamespaceDataMerger,
	repairPolicy nsreplication.RepairPolicy,
	schedulerClient schedulerpb.SchedulerServiceClient,
	metricsHandler metrics.Handler,
	namespaceDLQHandler nsreplication.DLQMessageHandler,
	namespaceMutationExecutor nsreplication.MutationTaskExecutor,
	deliveryPolicy nsreplication.DeliveryPolicy,
	nsHandler *namespaceHandler,
) *AdminHandler {
	args := NewAdminHandlerArgs{
		persistenceConfig,
		configuration,
		namespaceReplicationQueue,
		replicatorNamespaceReplicationQueue,
		visibilityMgr,
		logger,
		eventLogger,
		taskManager,
		fairTaskManager,
		persistenceExecutionManager,
		clusterMetadataManager,
		persistenceMetadataManager,
		clientFactory,
		historyClient,
		sdkClientFactory,
		membershipMonitor,
		hostInfoProvider,
		namespaceRegistry,
		saMapperProvider,
		saValidator,
		clusterMetadata,
		healthServer,
		eventSerializer,
		timeSource,
		chasmRegistry,
		namespaceDataMerger,
		repairPolicy,
		schedulerClient,
		metricsHandler,
		taskCategoryRegistry,
		matchingClient,
		deliveryPolicy,
	}
	return NewAdminHandler(args, namespaceDLQHandler, namespaceMutationExecutor, nsHandler)
}

func NamespaceMutationTaskExecutorProvider(
	configuration *Config,
	clusterMetadata cluster.Metadata,
	persistenceMetadataManager persistence.MetadataManager,
	namespaceDataMerger nsreplication.MutationDataMerger,
	namespaceAdmitter nsreplication.NamespaceReplicationAdmitter,
	logger log.SnTaggedLogger,
	eventLogger otellog.Logger,
	metricsHandler metrics.Handler,
	testHooks testhooks.TestHooks,
	repairPolicy nsreplication.RepairPolicy,
) nsreplication.MutationTaskExecutor {
	return nsreplication.NewMutationTaskExecutor(
		clusterMetadata.GetCurrentClusterName(),
		persistenceMetadataManager,
		namespaceDataMerger,
		namespaceAdmitter,
		logger,
		testHooks,
		nsreplication.WithNamespaceReplicationMetrics(metricsHandler),
		nsreplication.WithNamespaceReplicationLifecycleEvents(
			eventLogger,
			configuration.EmitNamespaceLifecycleEvents,
		),
		nsreplication.WithOperatorRepairPolicy(repairPolicy),
	)
}

// NamespaceDLQHandlerProvider provides the default namespace DLQ message handler.
func NamespaceDLQHandlerProvider(
	clusterMetadata cluster.Metadata,
	persistenceMetadataManager persistence.MetadataManager,
	namespaceDataMerger nsreplication.NamespaceDataMerger,
	namespaceAdmitter nsreplication.NamespaceReplicationAdmitter,
	namespaceReplicationQueue persistence.NamespaceReplicationQueue,
	logger log.SnTaggedLogger,
	testHooks testhooks.TestHooks,
) nsreplication.DLQMessageHandler {
	taskExecutor := nsreplication.NewTaskExecutor(
		clusterMetadata.GetCurrentClusterName(),
		persistenceMetadataManager,
		namespaceDataMerger,
		namespaceAdmitter,
		logger,
		testHooks,
	)
	return nsreplication.NewDLQMessageHandler(
		taskExecutor,
		namespaceReplicationQueue,
		logger,
	)
}

// NamespaceHandlerProvider builds the namespace handler that the workflow, operator, and admin
// handlers share.
func NamespaceHandlerProvider(
	configuration *Config,
	logger log.SnTaggedLogger,
	eventLogger otellog.Logger,
	metricsHandler metrics.Handler,
	clusterMetadata cluster.Metadata,
	namespaceRegistry namespace.Registry,
	persistenceMetadataManager persistence.MetadataManager,
	namespaceReplicationQueue FEReplicatorNamespaceReplicationQueue,
	archivalMetadata archiver.ArchivalMetadata,
	archiverProvider provider.ArchiverProvider,
	visibilityMgr manager.VisibilityManager,
	saProvider searchattribute.Provider,
	timeSource clock.TimeSource,
	chasmNsReplClient namespacereplicationpb.NamespaceReplicationServiceClient,
	replicationResolverFactory namespace.ReplicationResolverFactory,
) *namespaceHandler {
	return newNamespaceHandler(
		logger,
		eventLogger,
		persistenceMetadataManager,
		namespaceRegistry,
		clusterMetadata,
		nsreplication.NewReplicator(
			namespaceReplicationQueue,
			logger,
			eventLogger,
			configuration.EmitNamespaceLifecycleEvents,
			clusterMetadata.GetCurrentClusterName(),
		),
		archivalMetadata,
		archiverProvider,
		visibilityMgr,
		saProvider,
		timeSource,
		configuration,
		chasmNsReplClient,
		metricsHandler,
		replicationResolverFactory,
	)
}

func OperatorHandlerProvider(
	configuration *Config,
	logger log.SnTaggedLogger,
	eventLogger otellog.Logger,
	sdkClientFactory sdk.ClientFactory,
	metricsHandler metrics.Handler,
	visibilityMgr manager.VisibilityManager,
	saManager searchattribute.Manager,
	healthServer *health.Server,
	historyClient resource.HistoryClient,
	clusterMetadataManager persistence.ClusterMetadataManager,
	clusterMetadata cluster.Metadata,
	clientFactory client.Factory,
	namespaceRegistry namespace.Registry,
	nexusEndpointClient *NexusEndpointClient,
	nsHandler *namespaceHandler,
	clientBean client.Bean,
	authInterceptor *authorization.Interceptor,
) *OperatorHandlerImpl {
	args := NewOperatorHandlerImplArgs{
		configuration,
		logger,
		eventLogger,
		sdkClientFactory,
		metricsHandler,
		visibilityMgr,
		saManager,
		healthServer,
		historyClient,
		clusterMetadataManager,
		clusterMetadata,
		clientFactory,
		namespaceRegistry,
		nexusEndpointClient,
		nsHandler,
		clientBean,
		authInterceptor,
	}
	return NewOperatorHandlerImpl(args)
}

// CallbackValidatorProvider creates a callback Validator using the production dynamic config keys
// so that existing operator configurations (callback.allowedAddresses) are honored.
func CallbackValidatorProvider(dc *dynamicconfig.Collection, namespaceRegistry namespace.Registry, metricsHandler metrics.Handler, logger log.Logger) (callbacks.Validator, error) {
	cfg := callbacks.ValidatorConfig{
		MaxCallbacksPerExecution:         chasmcallback.MaxPerExecution.Get(dc),
		TotalCallbacksMaxSize:            chasmcallback.TotalMaxSizePerExecution.Get(dc),
		MaxIDLengthLimit:                 dynamicconfig.MaxIDLengthLimit.Get(dc),
		URLMaxLength:                     dynamicconfig.FrontendCallbackURLMaxLength.Get(dc),
		HeaderMaxSize:                    dynamicconfig.FrontendCallbackHeaderMaxSize.Get(dc),
		RejectNexusSystemHeaders:         dynamicconfig.FrontendRejectNexusSystemCallbackHeaders.Get(dc),
		MetricsHandler:                   metricsHandler,
		Logger:                           logger,
		EndpointRules:                    chasmcallback.AllowedAddresses.Get(dc),
		MaxServiceNameLength:             chasmnexus.MaxServiceNameLength.Get(dc),
		MaxOperationNameLength:           chasmnexus.MaxOperationNameLength.Get(dc),
		NexusHandlerSourceContextMaxSize: chasmcallback.NexusHandlerSourceContextMaxSize.Get(dc),
	}
	return callbacks.NewValidator(cfg, namespaceRegistry)
}

func HandlerProvider(
	dc *dynamicconfig.Collection,
	cfg *config.Config,
	serviceName primitives.ServiceName,
	dcRedirectionPolicy config.DCRedirectionPolicy,
	serviceConfig *Config,
	versionChecker *VersionChecker,
	visibilityMgr manager.VisibilityManager,
	chasmVisibilityMgr chasm.VisibilityManager,
	logger log.SnTaggedLogger,
	throttledLogger log.ThrottledLogger,
	persistenceExecutionManager persistence.ExecutionManager,
	clusterMetadataManager persistence.ClusterMetadataManager,
	clientBean client.Bean,
	historyClient resource.HistoryClient,
	matchingClient resource.MatchingClient,
	workerClient workerstatepb.WorkerServiceClient,
	workerDeploymentStoreClient workerdeployment.Client,
	schedulerClient schedulerpb.SchedulerServiceClient,
	archiverProvider provider.ArchiverProvider,
	payloadSerializer serialization.Serializer,
	namespaceRegistry namespace.Registry,
	saMapperProvider searchattribute.MapperProvider,
	saProvider searchattribute.Provider,
	saValidator *searchattribute.Validator,
	clusterMetadata cluster.Metadata,
	archivalMetadata archiver.ArchivalMetadata,
	healthServer *health.Server,
	membershipMonitor membership.Monitor,
	healthInterceptor *interceptor.HealthInterceptor,
	scheduleSpecBuilder *scheduler.SpecBuilder,
	activityHandler activity.FrontendHandler,
	callbackValidator callbacks.Validator,
	linkValidator links.Validator,
	nexusOperationHandler chasmnexus.FrontendHandler,
	registry *chasm.Registry,
	frontendServiceResolver membership.ServiceResolver,
	nsHandler *namespaceHandler,
) Handler {
	workerDeploymentReadRateLimiter := configs.NewGlobalNamespaceRateLimiter(
		frontendServiceResolver,
		serviceConfig.GlobalWorkerDeploymentReadRPS,
		serviceConfig.GlobalWorkerDeploymentReadBurstRatio,
		log.With(logger, tag.ComponentRPCHandler, tag.ScopeNamespace),
	)

	wfHandler := NewWorkflowHandler(
		callbackValidator,
		linkValidator,
		serviceConfig,
		nsHandler,
		visibilityMgr,
		logger,
		throttledLogger,
		persistenceExecutionManager.GetName(),
		clusterMetadataManager,
		historyClient,
		matchingClient,
		workerClient,
		workerDeploymentStoreClient,
		schedulerClient,
		archiverProvider,
		payloadSerializer,
		namespaceRegistry,
		saMapperProvider,
		saProvider,
		saValidator,
		clusterMetadata,
		archivalMetadata,
		healthServer,
		membershipMonitor,
		healthInterceptor,
		scheduleSpecBuilder,
		httpEnabled(cfg, serviceName),
		activityHandler,
		nexusOperationHandler,
		registry,
		workerDeploymentReadRateLimiter,
		chasmworkflow.NewValidator(
			chasmworkflow.NewConfig(dc),
			saMapperProvider,
			saValidator,
			linkValidator,
		),
	)
	return wfHandler
}

func RegisterNexusOperationHTTPHandler(
	h *NexusOperationHTTPHandler,
	router *mux.Router,
) {
	h.RegisterRoutes(router)
}

func RegisterNexusCompletionHTTPHandler(
	h *nexusCompletionHTTPHandler,
	router *mux.Router,
) {
	h.RegisterRoutes(router)
}

func RegisterOpenAPIHTTPHandler(
	rateLimitInterceptor *interceptor.RateLimitInterceptor,
	logger log.Logger,
	router *mux.Router,
) *OpenAPIHTTPHandler {
	h := NewOpenAPIHTTPHandler(
		rateLimitInterceptor,
		logger,
	)
	h.RegisterRoutes(router)
	return h
}

func MuxRouterProvider() *mux.Router {
	// Instantiate a router to support additional route prefixes.
	return mux.NewRouter().UseEncodedPath()
}

func httpEnabled(cfg *config.Config, serviceName primitives.ServiceName) bool {
	// If the service is not the frontend service, HTTP API is disabled
	if serviceName != primitives.FrontendService && serviceName != primitives.InternalFrontendService {
		return false
	}
	// If HTTP API port is 0, it is disabled
	return cfg.Services[string(serviceName)].RPC.HTTPPort != 0
}

// HTTPAPIServerProvider provides an HTTP API server if enabled or nil
// otherwise.
func HTTPAPIServerProvider(
	cfg *config.Config,
	serviceName primitives.ServiceName,
	serviceConfig *Config,
	grpcListener net.Listener,
	tlsConfigProvider encryption.TLSConfigProvider,
	handler Handler,
	operatorHandler *OperatorHandlerImpl,
	grpcServerOptions GrpcServerOptions,
	metricsHandler metrics.Handler,
	namespaceRegistry namespace.Registry,
	logger log.Logger,
	router *mux.Router,
) (*HTTPAPIServer, error) {
	if !httpEnabled(cfg, serviceName) {
		return nil, nil
	}
	rpcConfig := cfg.Services[string(serviceName)].RPC
	return newHTTPAPIServer(
		serviceName,
		serviceConfig,
		rpcConfig,
		grpcListener,
		tlsConfigProvider,
		handler,
		operatorHandler,
		grpcServerOptions.UnaryInterceptors,
		metricsHandler,
		router,
		namespaceRegistry,
		logger,
	)
}

func NexusEndpointClientProvider(
	dc *dynamicconfig.Collection,
	namespaceRegistry namespace.Registry,
	matchingClient resource.MatchingClient,
	nexusEndpointManager persistence.NexusEndpointManager,
	logger log.Logger,
) *NexusEndpointClient {
	clientConfig := newNexusEndpointClientConfig(dc)
	return newNexusEndpointClient(
		clientConfig,
		namespaceRegistry,
		matchingClient,
		nexusEndpointManager,
		logger,
	)
}

func ServiceLifetimeHooks(lc fx.Lifecycle, svc *Service) {
	lc.Append(fx.StartStopHook(svc.Start, svc.Stop))
}
