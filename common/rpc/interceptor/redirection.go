package interceptor

import (
	"context"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common/api"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// Note the nexusoperations component references these headers and adds them to a list of disallowed headers for users to set.
// If any other headers are added for internal use, they should be added to the disallowed headers list.
const (
	DCRedirectionContextHeaderName    = "xdc-redirection"
	DCRedirectionAPIHeaderName        = "xdc-redirection-api"
	DCRedirectionSourceCellHeaderName = "xdc-redirection-source-cell"
	dcRedirectionMetricsPrefix        = "DCRedirection"
)

var (
	localAPIResponses = map[string]responseConstructorFn{
		// Namespace APIs, namespace APIs does not require redirection
		"DeprecateNamespace": func() any { return &workflowservice.DeprecateNamespaceResponse{} },
		"DescribeNamespace":  func() any { return &workflowservice.DescribeNamespaceResponse{} },
		"ListNamespaces":     func() any { return &workflowservice.ListNamespacesResponse{} },
		"RegisterNamespace":  func() any { return &workflowservice.RegisterNamespaceResponse{} },
		"UpdateNamespace":    func() any { return &workflowservice.UpdateNamespaceResponse{} },

		// Cluster info APIs, Cluster info APIs does not require redirection
		"GetSearchAttributes": func() any { return &workflowservice.GetSearchAttributesResponse{} },
		"GetClusterInfo":      func() any { return &workflowservice.GetClusterInfoResponse{} },
		"GetSystemInfo":       func() any { return &workflowservice.GetSystemInfoResponse{} },
	}

	globalAPIResponses = map[string]responseConstructorFn{
		"DescribeTaskQueue":                  func() any { return &workflowservice.DescribeTaskQueueResponse{} },
		"DescribeWorkflowExecution":          func() any { return &workflowservice.DescribeWorkflowExecutionResponse{} },
		"GetWorkflowExecutionHistory":        func() any { return &workflowservice.GetWorkflowExecutionHistoryResponse{} },
		"GetWorkflowExecutionHistoryReverse": func() any { return &workflowservice.GetWorkflowExecutionHistoryReverseResponse{} },
		"ListArchivedWorkflowExecutions":     func() any { return &workflowservice.ListArchivedWorkflowExecutionsResponse{} },
		"ListClosedWorkflowExecutions":       func() any { return &workflowservice.ListClosedWorkflowExecutionsResponse{} },
		"ListOpenWorkflowExecutions":         func() any { return &workflowservice.ListOpenWorkflowExecutionsResponse{} },
		"ListWorkflowExecutions":             func() any { return &workflowservice.ListWorkflowExecutionsResponse{} },
		"ScanWorkflowExecutions":             func() any { return &workflowservice.ScanWorkflowExecutionsResponse{} },
		"CountWorkflowExecutions":            func() any { return &workflowservice.CountWorkflowExecutionsResponse{} },
		"PollActivityTaskQueue":              func() any { return &workflowservice.PollActivityTaskQueueResponse{} },
		"PollWorkflowTaskQueue":              func() any { return &workflowservice.PollWorkflowTaskQueueResponse{} },
		"PollNexusTaskQueue":                 func() any { return &workflowservice.PollNexusTaskQueueResponse{} },
		"QueryWorkflow":                      func() any { return &workflowservice.QueryWorkflowResponse{} },
		"RecordActivityTaskHeartbeat":        func() any { return &workflowservice.RecordActivityTaskHeartbeatResponse{} },
		"RecordActivityTaskHeartbeatById":    func() any { return &workflowservice.RecordActivityTaskHeartbeatByIdResponse{} },
		"RequestCancelWorkflowExecution":     func() any { return &workflowservice.RequestCancelWorkflowExecutionResponse{} },
		"ResetStickyTaskQueue":               func() any { return &workflowservice.ResetStickyTaskQueueResponse{} },
		"ShutdownWorker":                     func() any { return &workflowservice.ShutdownWorkerResponse{} },
		"ResetWorkflowExecution":             func() any { return &workflowservice.ResetWorkflowExecutionResponse{} },
		"RespondActivityTaskCanceled":        func() any { return &workflowservice.RespondActivityTaskCanceledResponse{} },
		"RespondActivityTaskCanceledById":    func() any { return &workflowservice.RespondActivityTaskCanceledByIdResponse{} },
		"RespondActivityTaskCompleted":       func() any { return &workflowservice.RespondActivityTaskCompletedResponse{} },
		"RespondActivityTaskCompletedById":   func() any { return &workflowservice.RespondActivityTaskCompletedByIdResponse{} },
		"RespondActivityTaskFailed":          func() any { return &workflowservice.RespondActivityTaskFailedResponse{} },
		"RespondActivityTaskFailedById":      func() any { return &workflowservice.RespondActivityTaskFailedByIdResponse{} },
		"RespondWorkflowTaskCompleted":       func() any { return &workflowservice.RespondWorkflowTaskCompletedResponse{} },
		"RespondWorkflowTaskFailed":          func() any { return &workflowservice.RespondWorkflowTaskFailedResponse{} },
		"RespondQueryTaskCompleted":          func() any { return &workflowservice.RespondQueryTaskCompletedResponse{} },
		"RespondNexusTaskCompleted":          func() any { return &workflowservice.RespondNexusTaskCompletedResponse{} },
		"RespondNexusTaskFailed":             func() any { return &workflowservice.RespondNexusTaskFailedResponse{} },
		"SignalWithStartWorkflowExecution":   func() any { return &workflowservice.SignalWithStartWorkflowExecutionResponse{} },
		"SignalWorkflowExecution":            func() any { return &workflowservice.SignalWorkflowExecutionResponse{} },
		"StartWorkflowExecution":             func() any { return &workflowservice.StartWorkflowExecutionResponse{} },
		"ExecuteMultiOperation":              func() any { return &workflowservice.ExecuteMultiOperationResponse{} },
		"UpdateWorkflowExecution":            func() any { return &workflowservice.UpdateWorkflowExecutionResponse{} },
		"PollWorkflowExecutionUpdate":        func() any { return &workflowservice.PollWorkflowExecutionUpdateResponse{} },
		"PollWorkflowExecutionTimeSkipping":  func() any { return &workflowservice.PollWorkflowExecutionTimeSkippingResponse{} },
		"TerminateWorkflowExecution":         func() any { return &workflowservice.TerminateWorkflowExecutionResponse{} },
		"DeleteWorkflowExecution":            func() any { return &workflowservice.DeleteWorkflowExecutionResponse{} },
		"ListTaskQueuePartitions":            func() any { return &workflowservice.ListTaskQueuePartitionsResponse{} },
		"PauseWorkflowExecution":             func() any { return &workflowservice.PauseWorkflowExecutionResponse{} },
		"UnpauseWorkflowExecution":           func() any { return &workflowservice.UnpauseWorkflowExecutionResponse{} },

		"CreateSchedule":                   func() any { return &workflowservice.CreateScheduleResponse{} },
		"DescribeSchedule":                 func() any { return &workflowservice.DescribeScheduleResponse{} },
		"UpdateSchedule":                   func() any { return &workflowservice.UpdateScheduleResponse{} },
		"PatchSchedule":                    func() any { return &workflowservice.PatchScheduleResponse{} },
		"DeleteSchedule":                   func() any { return &workflowservice.DeleteScheduleResponse{} },
		"ListSchedules":                    func() any { return &workflowservice.ListSchedulesResponse{} },
		"CountSchedules":                   func() any { return &workflowservice.CountSchedulesResponse{} },
		"ListScheduleMatchingTimes":        func() any { return &workflowservice.ListScheduleMatchingTimesResponse{} },
		"UpdateWorkerBuildIdCompatibility": func() any { return &workflowservice.UpdateWorkerBuildIdCompatibilityResponse{} },
		"GetWorkerBuildIdCompatibility":    func() any { return &workflowservice.GetWorkerBuildIdCompatibilityResponse{} },
		"UpdateWorkerVersioningRules":      func() any { return &workflowservice.UpdateWorkerVersioningRulesResponse{} },
		"GetWorkerVersioningRules":         func() any { return &workflowservice.GetWorkerVersioningRulesResponse{} },
		"GetWorkerTaskReachability":        func() any { return &workflowservice.GetWorkerTaskReachabilityResponse{} },

		"StartBatchOperation":            func() any { return &workflowservice.StartBatchOperationResponse{} },
		"StopBatchOperation":             func() any { return &workflowservice.StopBatchOperationResponse{} },
		"DescribeBatchOperation":         func() any { return &workflowservice.DescribeBatchOperationResponse{} },
		"ListBatchOperations":            func() any { return &workflowservice.ListBatchOperationsResponse{} },
		"UpdateActivityOptions":          func() any { return &workflowservice.UpdateActivityOptionsResponse{} },
		"PauseActivity":                  func() any { return &workflowservice.PauseActivityResponse{} },
		"UnpauseActivity":                func() any { return &workflowservice.UnpauseActivityResponse{} },
		"ResetActivity":                  func() any { return &workflowservice.ResetActivityResponse{} },
		"UpdateActivityExecutionOptions": func() any { return &workflowservice.UpdateActivityExecutionOptionsResponse{} },
		"PauseActivityExecution":         func() any { return &workflowservice.PauseActivityExecutionResponse{} },
		"UnpauseActivityExecution":       func() any { return &workflowservice.UnpauseActivityExecutionResponse{} },
		"ResetActivityExecution":         func() any { return &workflowservice.ResetActivityExecutionResponse{} },
		"UpdateWorkflowExecutionOptions": func() any { return &workflowservice.UpdateWorkflowExecutionOptionsResponse{} },

		"DescribeDeployment":                           func() any { return &workflowservice.DescribeDeploymentResponse{} },        // [cleanup-wv-pre-release]
		"ListDeployments":                              func() any { return &workflowservice.ListDeploymentsResponse{} },           // [cleanup-wv-pre-release]
		"GetDeploymentReachability":                    func() any { return &workflowservice.GetDeploymentReachabilityResponse{} }, // [cleanup-wv-pre-release]
		"GetCurrentDeployment":                         func() any { return &workflowservice.GetCurrentDeploymentResponse{} },      // [cleanup-wv-pre-release]
		"SetCurrentDeployment":                         func() any { return &workflowservice.SetCurrentDeploymentResponse{} },      // [cleanup-wv-pre-release]
		"DescribeWorkerDeployment":                     func() any { return &workflowservice.DescribeWorkerDeploymentResponse{} },
		"DescribeWorkerDeploymentVersion":              func() any { return &workflowservice.DescribeWorkerDeploymentVersionResponse{} },
		"SetWorkerDeploymentCurrentVersion":            func() any { return &workflowservice.SetWorkerDeploymentCurrentVersionResponse{} },
		"SetWorkerDeploymentRampingVersion":            func() any { return &workflowservice.SetWorkerDeploymentRampingVersionResponse{} },
		"SetWorkerDeploymentManager":                   func() any { return &workflowservice.SetWorkerDeploymentManagerResponse{} },
		"ListWorkerDeployments":                        func() any { return &workflowservice.ListWorkerDeploymentsResponse{} },
		"CreateWorkerDeployment":                       func() any { return &workflowservice.CreateWorkerDeploymentResponse{} },
		"DeleteWorkerDeployment":                       func() any { return &workflowservice.DeleteWorkerDeploymentResponse{} },
		"CreateWorkerDeploymentVersion":                func() any { return &workflowservice.CreateWorkerDeploymentVersionResponse{} },
		"UpdateWorkerDeploymentVersionComputeConfig":   func() any { return &workflowservice.UpdateWorkerDeploymentVersionComputeConfigResponse{} },
		"ValidateWorkerDeploymentVersionComputeConfig": func() any { return &workflowservice.ValidateWorkerDeploymentVersionComputeConfigResponse{} },
		"DeleteWorkerDeploymentVersion":                func() any { return &workflowservice.DeleteWorkerDeploymentVersionResponse{} },
		"UpdateWorkerDeploymentVersionMetadata":        func() any { return &workflowservice.UpdateWorkerDeploymentVersionMetadataResponse{} },

		"CreateWorkflowRule":    func() any { return &workflowservice.CreateWorkflowRuleResponse{} },
		"DescribeWorkflowRule":  func() any { return &workflowservice.DescribeWorkflowRuleResponse{} },
		"DeleteWorkflowRule":    func() any { return &workflowservice.DeleteWorkflowRuleResponse{} },
		"ListWorkflowRules":     func() any { return &workflowservice.ListWorkflowRulesResponse{} },
		"TriggerWorkflowRule":   func() any { return &workflowservice.TriggerWorkflowRuleResponse{} },
		"RecordWorkerHeartbeat": func() any { return &workflowservice.RecordWorkerHeartbeatResponse{} },
		"ListWorkers":           func() any { return &workflowservice.ListWorkersResponse{} },
		"CountWorkers":          func() any { return &workflowservice.CountWorkersResponse{} },
		"DescribeWorker":        func() any { return &workflowservice.DescribeWorkerResponse{} },
		"UpdateTaskQueueConfig": func() any { return &workflowservice.UpdateTaskQueueConfigResponse{} },
		"FetchWorkerConfig":     func() any { return &workflowservice.FetchWorkerConfigResponse{} },
		"UpdateWorkerConfig":    func() any { return &workflowservice.UpdateWorkerConfigResponse{} },

		"StartActivityExecution":         func() any { return &workflowservice.StartActivityExecutionResponse{} },
		"CountActivityExecutions":        func() any { return &workflowservice.CountActivityExecutionsResponse{} },
		"ListActivityExecutions":         func() any { return &workflowservice.ListActivityExecutionsResponse{} },
		"DescribeActivityExecution":      func() any { return &workflowservice.DescribeActivityExecutionResponse{} },
		"PollActivityExecution":          func() any { return &workflowservice.PollActivityExecutionResponse{} },
		"RequestCancelActivityExecution": func() any { return &workflowservice.RequestCancelActivityExecutionResponse{} },
		"TerminateActivityExecution":     func() any { return &workflowservice.TerminateActivityExecutionResponse{} },
		"DeleteActivityExecution":        func() any { return &workflowservice.DeleteActivityExecutionResponse{} },

		"CountNexusOperationExecutions":        func() any { return &workflowservice.CountNexusOperationExecutionsResponse{} },
		"DeleteNexusOperationExecution":        func() any { return &workflowservice.DeleteNexusOperationExecutionResponse{} },
		"DescribeNexusOperationExecution":      func() any { return &workflowservice.DescribeNexusOperationExecutionResponse{} },
		"ListNexusOperationExecutions":         func() any { return &workflowservice.ListNexusOperationExecutionsResponse{} },
		"PollNexusOperationExecution":          func() any { return &workflowservice.PollNexusOperationExecutionResponse{} },
		"RequestCancelNexusOperationExecution": func() any { return &workflowservice.RequestCancelNexusOperationExecutionResponse{} },
		"StartNexusOperationExecution":         func() any { return &workflowservice.StartNexusOperationExecutionResponse{} },
		"TerminateNexusOperationExecution":     func() any { return &workflowservice.TerminateNexusOperationExecutionResponse{} },
	}
)

type (
	responseConstructorFn func() any

	// Redirection is simple wrapper over frontend service, doing redirection based on policy
	Redirection struct {
		currentClusterName string
		namespaceCache     namespace.Registry
		redirectionPolicy  DCRedirectionPolicy
		logger             log.Logger
		clientBean         client.Bean
		metricsHandler     metrics.Handler
		timeSource         clock.TimeSource
		// redirectResponsesByFullMethod registers embedder methods (keyed by full gRPC method, so
		// they don't collide with the bareredirectResponsesByFullMethod-name maps) as globally-redirectable, each mapped to its
		// response constructor. Nil by default, preserving the WorkflowService-only behavior.
		redirectResponsesByFullMethod map[string]responseConstructorFn
	}
)

// NewRedirection creates DC redirection interceptor
func NewRedirection(
	enabledForNS dynamicconfig.BoolPropertyFnWithNamespaceFilter,
	selectedAPIsOnlyForNS dynamicconfig.BoolPropertyFnWithNamespaceFilter,
	namespaceCache namespace.Registry,
	policy config.DCRedirectionPolicy,
	logger log.Logger,
	clientBean client.Bean,
	metricsHandler metrics.Handler,
	timeSource clock.TimeSource,
	clusterMetadata cluster.Metadata,
) *Redirection {
	dcRedirectionPolicy := RedirectionPolicyGenerator(
		clusterMetadata,
		enabledForNS,
		selectedAPIsOnlyForNS,
		namespaceCache,
		policy,
	)

	return &Redirection{
		currentClusterName: clusterMetadata.GetCurrentClusterName(),
		redirectionPolicy:  dcRedirectionPolicy,
		namespaceCache:     namespaceCache,
		logger:             logger,
		clientBean:         clientBean,
		metricsHandler:     metricsHandler,
		timeSource:         timeSource,
	}
}

// WithRedirectResponses returns a copy of the interceptor that treats the given fullMethod ->
// response-constructor entries as globally-redirectable APIs, keyed by full gRPC method so they
// don't collide with the bare-method-name maps. The registered requests must expose their
// namespace (via NamespaceNameGetter/NamespaceIDGetter) so it can be resolved for redirection.
func (i *Redirection) WithRedirectResponses(responses map[string]func() any) *Redirection {
	clone := *i
	clone.redirectResponsesByFullMethod = make(map[string]responseConstructorFn, len(responses))
	for fullMethod, ctor := range responses {
		clone.redirectResponsesByFullMethod[fullMethod] = ctor
	}
	return &clone
}

// WithAdditionalAllowedMethods returns a copy of the interceptor whose policy also
// forwards the given full gRPC methods. Embedder uses this to extend its own methods.
func (i *Redirection) WithAdditionalAllowedMethods(fullMethods ...string) *Redirection {
	clone := *i
	if policy, ok := i.redirectionPolicy.(*SelectedAPIsForwardingRedirectionPolicy); ok {
		clone.redirectionPolicy = policy.WithAdditionalAllowedMethods(fullMethods...)
	}
	return &clone
}

var _ grpc.UnaryServerInterceptor = (*Redirection)(nil).Intercept

func (i *Redirection) Intercept(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (_ any, retError error) {
	defer log.CapturePanic(i.logger, &retError)
	if raFn, ok := i.redirectResponsesByFullMethod[info.FullMethod]; ok {
		if !i.RedirectionAllowed(ctx) {
			return handler(ctx, req)
		}
		// Resolve the namespace exactly like the WorkflowService global path below; the registered
		// request must expose it via NamespaceNameGetter/NamespaceIDGetter. Fails closed (returns
		// the error) rather than running a global-namespace request on a possibly non-owning cell.
		namespaceName, err := GetNamespaceName(i.namespaceCache, req)
		if err != nil {
			return nil, err
		}
		return i.handleRedirectAPIInvocation(ctx, req, info, handler, api.MethodName(info.FullMethod), raFn, namespaceName)
	}

	if !strings.HasPrefix(info.FullMethod, api.WorkflowServicePrefix) {
		return handler(ctx, req)
	}
	if !i.RedirectionAllowed(ctx) {
		return handler(ctx, req)
	}

	methodName := api.MethodName(info.FullMethod)
	if _, ok := localAPIResponses[methodName]; ok {
		return i.handleLocalAPIInvocation(ctx, req, handler, methodName)
	}
	if raFn, ok := globalAPIResponses[methodName]; ok {
		namespaceName, err := GetNamespaceName(i.namespaceCache, req)
		if err != nil {
			return nil, err
		}
		return i.handleRedirectAPIInvocation(ctx, req, info, handler, methodName, raFn, namespaceName)
	}

	// This should not happen unless new API is added without updating localAPIResponses and  globalAPIResponses maps.
	// Also covered by unit test.
	i.logger.Warn("Redirection encountered unknown API", tag.Name(info.FullMethod))
	return handler(ctx, req)
}

func (i *Redirection) handleLocalAPIInvocation(
	ctx context.Context,
	req any,
	handler grpc.UnaryHandler,
	methodName string,
) (_ any, retError error) {
	scope, startTime := i.BeforeCall(dcRedirectionMetricsPrefix + methodName)
	defer func() {
		i.AfterCall(scope, startTime, i.currentClusterName, "local", retError)
	}()
	return handler(ctx, req)
}

func (i *Redirection) handleRedirectAPIInvocation(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
	methodName string,
	respCtorFn responseConstructorFn,
	namespaceName namespace.Name,
) (_ any, retError error) {
	var resp any
	var targetClusterName = i.currentClusterName
	var err error
	serverCtx := ctx

	scope, startTime := i.BeforeCall(dcRedirectionMetricsPrefix + methodName)
	i.recordForwardedRequestOnPassiveCluster(ctx, methodName, namespaceName)
	defer func() {
		i.AfterCall(scope, startTime, targetClusterName, namespaceName.String(), retError)
	}()

	// The policy matches on the full method; methodName stays bare for metrics, whose
	// operation names are keyed that way.
	err = i.redirectionPolicy.WithNamespaceRedirect(ctx, namespaceName, info.FullMethod, req, func(targetDC string) error {
		targetClusterName = targetDC
		if targetClusterName == i.currentClusterName {
			resp, err = handler(ctx, req)
		} else {
			remoteClient, _, err := i.clientBean.GetRemoteFrontendClient(targetClusterName)
			if err != nil {
				return err
			}
			resp = respCtorFn()
			ctx = metadata.AppendToOutgoingContext(ctx, DCRedirectionAPIHeaderName, "true")
			ctx = metadata.AppendToOutgoingContext(ctx, DCRedirectionSourceCellHeaderName, i.currentClusterName)
			var respHeader metadata.MD
			err = remoteClient.Invoke(ctx, info.FullMethod, req, resp, grpc.Header(&respHeader))
			if err != nil {
				return err
			}
			// Sync replication reports its outcome in a response header; a forwarded call must carry
			// it back, otherwise a FAIL-mode caller sees success without "confirmed" (ambiguous).
			if v := respHeader.Get(SyncReplicationStatusHeader); len(v) > 0 {
				_ = grpc.SetHeader(serverCtx, metadata.Pairs(SyncReplicationStatusHeader, v[0]))
			}
		}
		return err
	})
	return resp, err
}

// SyncReplicationStatusHeader is the response header of a sync replication start
// (common/syncreplication.ResponseStatusHeader), forwarded across DC redirection.
const SyncReplicationStatusHeader = "temporal-replication-status"

func (i *Redirection) recordForwardedRequestOnPassiveCluster(
	ctx context.Context,
	methodName string,
	namespaceName namespace.Name,
) {
	sourceClusterValues := metadata.ValueFromIncomingContext(ctx, DCRedirectionSourceCellHeaderName)
	if len(sourceClusterValues) == 0 || sourceClusterValues[0] == "" || sourceClusterValues[0] == i.currentClusterName {
		return
	}
	namespaceEntry, err := i.namespaceCache.GetNamespace(namespaceName)
	if err != nil {
		return
	}
	i.RecordForwardedRequestOnPassiveCluster(
		sourceClusterValues[0],
		dcRedirectionMetricsPrefix+methodName,
		namespaceEntry,
		GetRoutingKeyFromContext(ctx),
	)
}

// RecordForwardedRequestOnPassiveCluster records requests sent by another cluster to a cluster
// where the namespace is passive.
func (i *Redirection) RecordForwardedRequestOnPassiveCluster(
	sourceCluster string,
	operation string,
	namespaceEntry *namespace.Namespace,
	routingKey namespace.RoutingKey,
) {
	if sourceCluster == "" || sourceCluster == i.currentClusterName ||
		!namespaceEntry.IsGlobalNamespace() || namespaceEntry.ActiveClusterName(routingKey) == i.currentClusterName {
		return
	}
	metricsHandler, _ := i.BeforeCall(operation)
	metrics.ClientDuplicatedRedirects.With(metricsHandler).Record(1,
		metrics.NamespaceTag(namespaceEntry.Name().String()),
		metrics.SourceClusterTag(sourceCluster),
	)
}

func (i *Redirection) BeforeCall(
	operation string,
) (metrics.Handler, time.Time) {
	return i.metricsHandler.WithTags(metrics.OperationTag(operation), metrics.ServiceRoleTag(metrics.DCRedirectionRoleTagValue)), i.timeSource.Now()
}

func (i *Redirection) AfterCall(
	metricsHandler metrics.Handler,
	startTime time.Time,
	targetClusterName string,
	namespaceName string,
	retError error,
) {
	// Only emit redirection metrics when actual cross-cluster redirection occurred
	if targetClusterName != i.currentClusterName {
		metricsHandler = metricsHandler.WithTags(metrics.TargetClusterTag(targetClusterName))
		metrics.ClientRedirectionLatency.With(metricsHandler).Record(i.timeSource.Now().Sub(startTime))
		metricsHandler = metricsHandler.WithTags(metrics.NamespaceTag(namespaceName))
		metrics.ClientRedirectionRequests.With(metricsHandler).Record(1)
		if retError != nil {
			metrics.ClientRedirectionFailures.With(metricsHandler).Record(1,
				metrics.ServiceErrorTypeTag(retError))
		}
	}
}

func (i *Redirection) RedirectionAllowed(
	ctx context.Context,
) bool {
	// default to allow dc redirection
	values := metadata.ValueFromIncomingContext(ctx, DCRedirectionContextHeaderName)
	if len(values) == 0 {
		return true
	}
	allowed, err := strconv.ParseBool(values[0])
	if err != nil {
		return true
	}
	return allowed
}
