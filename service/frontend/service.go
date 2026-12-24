package frontend

import (
	"net"
	"regexp"
	"strings"
	"sync"
	"time"

	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm/lib/activity"
	chasmcallback "go.temporal.io/server/chasm/lib/callback"
	chasmnexus "go.temporal.io/server/chasm/lib/nexusoperation"
	chasmworker "go.temporal.io/server/chasm/lib/worker"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common/callbacks"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/retrypolicy"
	"go.temporal.io/server/service/history/hsm/nexusoperations"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

const (
	scheduleValidationVersioningOverride = "versioning-override"
	scheduleValidationScheduleDuration   = "scheduler-duration"
	scheduleValidationOverlapPolicy      = "scheduler-overlap-policy"
	scheduleValidationRemainingActions   = "scheduler-remaining-actions"
	scheduleValidationTimestamp          = "scheduler-timestamp"
	scheduleValidationExcludeCalendar    = "scheduler-exclude-calendar"
)

// Config represents configuration for frontend service
type Config struct {
	NumHistoryShards                     int32
	EmitNamespaceLifecycleEvents         dynamicconfig.BoolPropertyFn
	NamespaceReplicationTransportMode    dynamicconfig.StringPropertyFn
	PersistenceMaxQPS                    dynamicconfig.IntPropertyFn
	PersistenceGlobalMaxQPS              dynamicconfig.IntPropertyFn
	PersistenceNamespaceMaxQPS           dynamicconfig.IntPropertyFnWithNamespaceFilter
	PersistenceGlobalNamespaceMaxQPS     dynamicconfig.IntPropertyFnWithNamespaceFilter
	PersistencePerShardNamespaceMaxQPS   dynamicconfig.IntPropertyFnWithNamespaceFilter
	PersistenceDynamicRateLimitingParams dynamicconfig.TypedPropertyFn[dynamicconfig.DynamicRateLimitingParams]
	PersistenceQPSBurstRatio             dynamicconfig.FloatPropertyFn

	VisibilityPersistenceMaxReadQPS         dynamicconfig.IntPropertyFn
	VisibilityPersistenceMaxWriteQPS        dynamicconfig.IntPropertyFn
	VisibilityPersistenceSlowQueryThreshold dynamicconfig.DurationPropertyFn
	VisibilityMaxPageSize                   dynamicconfig.IntPropertyFnWithNamespaceFilter
	EnableReadFromSecondaryVisibility       dynamicconfig.BoolPropertyFnWithNamespaceFilter
	VisibilityEnableShadowReadMode          dynamicconfig.BoolPropertyFn
	VisibilityDisableOrderByClause          dynamicconfig.BoolPropertyFnWithNamespaceFilter
	VisibilityEnableManualPagination        dynamicconfig.BoolPropertyFnWithNamespaceFilter
	VisibilityAllowList                     dynamicconfig.BoolPropertyFnWithNamespaceFilter
	SuppressErrorSetSystemSearchAttribute   dynamicconfig.BoolPropertyFnWithNamespaceFilter

	HistoryMaxPageSize dynamicconfig.IntPropertyFnWithNamespaceFilter
	RPS                dynamicconfig.IntPropertyFn
	GlobalRPS          dynamicconfig.IntPropertyFn
	OperatorRPSRatio   dynamicconfig.FloatPropertyFn

	EnableAdminPodLevelRateLimit                                      dynamicconfig.BoolPropertyFn
	NamespaceReplicationInducingAPIsRPS                               dynamicconfig.IntPropertyFn
	MaxNamespaceRPSPerInstance                                        dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxNamespaceBurstRatioPerInstance                                 dynamicconfig.FloatPropertyFnWithNamespaceFilter
	ResourceExhaustedRetryDelayFloor                                  dynamicconfig.DurationPropertyFnWithNamespaceFilter
	MaxConcurrentLongRunningRequestsPerInstance                       dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxGlobalConcurrentLongRunningRequests                            dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxInternalPerNSConcurrentLongRunningRequestsPerInstance          dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxGlobalInternalPerNSConcurrentLongRunningRequests               dynamicconfig.IntPropertyFnWithNamespaceFilter
	EnableInternalPerNSNamespaceRPS                                   dynamicconfig.BoolPropertyFnWithNamespaceFilter
	MaxInternalPerNSNamespaceRPSPerInstance                           dynamicconfig.IntPropertyFnWithNamespaceFilter
	GlobalInternalPerNSNamespaceRPS                                   dynamicconfig.IntPropertyFnWithNamespaceFilter
	PollWaitForNamespaceRateLimitToken                                dynamicconfig.BoolPropertyFnWithNamespaceFilter
	MaxNamespaceVisibilityRPSPerInstance                              dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxNamespaceVisibilityBurstRatioPerInstance                       dynamicconfig.FloatPropertyFnWithNamespaceFilter
	MaxNamespaceNamespaceReplicationInducingAPIsRPSPerInstance        dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxNamespaceNamespaceReplicationInducingAPIsBurstRatioPerInstance dynamicconfig.FloatPropertyFnWithNamespaceFilter
	GlobalWorkerDeploymentReadRPS                                     dynamicconfig.IntPropertyFnWithNamespaceFilter
	GlobalWorkerDeploymentReadBurstRatio                              dynamicconfig.FloatPropertyFnWithNamespaceFilter
	GlobalNamespaceRPS                                                dynamicconfig.IntPropertyFnWithNamespaceFilter
	InternalFEGlobalNamespaceRPS                                      dynamicconfig.IntPropertyFnWithNamespaceFilter
	GlobalNamespaceVisibilityRPS                                      dynamicconfig.IntPropertyFnWithNamespaceFilter
	InternalFEGlobalNamespaceVisibilityRPS                            dynamicconfig.IntPropertyFnWithNamespaceFilter
	GlobalNamespaceNamespaceReplicationInducingAPIsRPS                dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxIDLengthLimit                                                  dynamicconfig.IntPropertyFn
	WorkerBuildIdSizeLimit                                            dynamicconfig.IntPropertyFn
	ReachabilityTaskQueueScanLimit                                    dynamicconfig.IntPropertyFn
	ReachabilityQueryBuildIdLimit                                     dynamicconfig.IntPropertyFn
	ReachabilityCacheOpenWFsTTL                                       dynamicconfig.DurationPropertyFn
	ReachabilityCacheClosedWFsTTL                                     dynamicconfig.DurationPropertyFn
	ReachabilityQuerySetDurationSinceDefault                          dynamicconfig.DurationPropertyFn
	DisallowQuery                                                     dynamicconfig.BoolPropertyFnWithNamespaceFilter
	ShutdownDrainDuration                                             dynamicconfig.DurationPropertyFn
	ShutdownFailHealthCheckDuration                                   dynamicconfig.DurationPropertyFn

	MaxFairnessWeightOverrideConfigLimit dynamicconfig.IntPropertyFnWithTaskQueueFilter

	MaxBadBinaries dynamicconfig.IntPropertyFnWithNamespaceFilter

	// security protection settings
	DisableListVisibilityByFilter dynamicconfig.BoolPropertyFnWithNamespaceFilter

	// size limit system protection
	BlobSizeLimitError dynamicconfig.IntPropertyFnWithNamespaceFilter
	BlobSizeLimitWarn  dynamicconfig.IntPropertyFnWithNamespaceFilter
	MemoSizeLimitError dynamicconfig.IntPropertyFnWithNamespaceFilter

	ThrottledLogRPS dynamicconfig.IntPropertyFn

	// Namespace specific config
	EnableNamespaceNotActiveAutoForwarding  dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableNamespaceSoftDelete               dynamicconfig.BoolPropertyFn
	ForceNamespaceSelectedAPIAutoForwarding dynamicconfig.BoolPropertyFnWithNamespaceFilter
	NamespaceMinRetentionLocal              dynamicconfig.DurationPropertyFn
	NamespaceMinRetentionGlobal             dynamicconfig.DurationPropertyFn

	EnableElasticsearchNamespaceSearchAttributeAliases dynamicconfig.BoolPropertyFn

	SearchAttributesNumberOfKeysLimit dynamicconfig.IntPropertyFnWithNamespaceFilter
	SearchAttributesSizeOfValueLimit  dynamicconfig.IntPropertyFnWithNamespaceFilter
	SearchAttributesTotalSizeLimit    dynamicconfig.IntPropertyFnWithNamespaceFilter

	// DefaultWorkflowRetryPolicy represents default values for unset fields on a Workflow's
	// specified RetryPolicy
	DefaultWorkflowRetryPolicy dynamicconfig.TypedPropertyFnWithNamespaceFilter[retrypolicy.DefaultRetrySettings]

	// VisibilityArchival system protection
	VisibilityArchivalQueryMaxPageSize dynamicconfig.IntPropertyFn

	// DEPRECATED
	SendRawWorkflowHistory dynamicconfig.BoolPropertyFnWithNamespaceFilter

	// DefaultWorkflowTaskTimeout the default workflow task timeout
	DefaultWorkflowTaskTimeout dynamicconfig.DurationPropertyFnWithNamespaceFilter

	// EnableServerVersionCheck disables periodic version checking performed by the frontend
	EnableServerVersionCheck dynamicconfig.BoolPropertyFn

	// EnableTokenNamespaceEnforcement enables enforcement that namespace in completion token matches namespace of the request
	EnableTokenNamespaceEnforcement dynamicconfig.BoolPropertyFn

	// ExposeAuthorizerErrors controls whether errors returned by the Authorizer will be wrapped with a PermissionDenied error.
	ExposeAuthorizerErrors dynamicconfig.BoolPropertyFn

	// gRPC keep alive options
	// If a client pings too frequently, terminate the connection.
	KeepAliveMinTime dynamicconfig.DurationPropertyFn
	//  Allow pings even when there are no active streams (RPCs)
	KeepAlivePermitWithoutStream dynamicconfig.BoolPropertyFn
	// Close the connection if a client is idle.
	KeepAliveMaxConnectionIdle dynamicconfig.DurationPropertyFn
	// Close the connection if it is too old.
	KeepAliveMaxConnectionAge dynamicconfig.DurationPropertyFn
	// Additive period after MaxConnectionAge after which the connection will be forcibly closed.
	KeepAliveMaxConnectionAgeGrace dynamicconfig.DurationPropertyFn
	// Ping the client if it is idle to ensure the connection is still active.
	KeepAliveTime dynamicconfig.DurationPropertyFn
	// Wait for the ping ack before assuming the connection is dead.
	KeepAliveTimeout dynamicconfig.DurationPropertyFn

	// RPS per every parallel delete executions activity.
	// Total RPS is equal to DeleteNamespaceDeleteActivityRPS * DeleteNamespaceConcurrentDeleteExecutionsActivities.
	// Default value is 100.
	DeleteNamespaceDeleteActivityRPS dynamicconfig.IntPropertyFn
	// Page size to read executions from visibility for delete executions activity.
	// Default value is 1000.
	DeleteNamespacePageSize dynamicconfig.IntPropertyFn
	// Number of pages before returning ContinueAsNew from delete executions activity.
	// Default value is 256.
	DeleteNamespacePagesPerExecution dynamicconfig.IntPropertyFn
	// Number of concurrent delete executions activities.
	// Must be not greater than 256 and number of worker cores in the cluster.
	// Default is 4.
	DeleteNamespaceConcurrentDeleteExecutionsActivities dynamicconfig.IntPropertyFn
	// Duration for how long namespace stays in database
	// after all namespace resources (i.e. workflow executions) are deleted.
	// Default is 0, means, namespace will be deleted immediately.
	DeleteNamespaceNamespaceDeleteDelay dynamicconfig.DurationPropertyFn

	// How long RestoreNamespace waits for every cluster to apply the restore.
	NamespaceRestoreConvergenceWait dynamicconfig.DurationPropertyFn

	// Enable schedule-related RPCs
	EnableSchedules dynamicconfig.BoolPropertyFnWithNamespaceFilter
	// Strip the V1 ScheduleInfo memo key from V2 ListSchedules entries.
	StripV2ScheduleInfoMemo dynamicconfig.BoolPropertyFnWithNamespaceFilter
	// Ceiling on the V1 scheduler workflow's recorded version.
	SchedulerV1VersionCeiling dynamicconfig.IntPropertyFnWithNamespaceFilter
	// Requested V1 scheduler workflow version.
	SchedulerV1VersionOverride dynamicconfig.IntPropertyFnWithNamespaceFilter

	// Enable CHASM tree infrastructure
	EnableChasm dynamicconfig.BoolPropertyFnWithNamespaceFilter
	// Enable creation of new schedules on CHASM (V2) engine
	EnableCHASMSchedulerCreation dynamicconfig.BoolPropertyFnWithNamespaceFilter
	// Per-namespace percentage [0-100] of new schedules routed to CHASM when
	// EnableCHASMSchedulerCreation is true. Default 100.
	CHASMSchedulerCreationRolloutPercent dynamicconfig.IntPropertyFnWithNamespaceFilter
	// Enable CHASM-first routing for schedule RPCs other than CreateSchedule
	EnableCHASMSchedulerRouting dynamicconfig.BoolPropertyFnWithNamespaceFilter
	// Enables ID-space collision sentinels, and must be enabled and propagated in
	// advance of EnableCHASMSchedulerCreation.
	EnableCHASMSchedulerSentinels dynamicconfig.BoolPropertyFnWithNamespaceFilter
	DisabledScheduleValidations   dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]string]

	// Enable deployment RPCs
	EnableDeployments dynamicconfig.BoolPropertyFnWithNamespaceFilter

	// Enable deployment version RPCs
	EnableDeploymentVersions dynamicconfig.BoolPropertyFnWithNamespaceFilter

	// Enable batcher RPCs
	EnableBatcher dynamicconfig.BoolPropertyFnWithNamespaceFilter
	// Batch operation dynamic configs
	MaxConcurrentBatchOperation        dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxExecutionCountBatchOperation    dynamicconfig.IntPropertyFnWithNamespaceFilter
	OmitBatchOperationExecutionsInMemo dynamicconfig.BoolPropertyFn
	// Admin batch operations only run in the temporal-system namespace, so this limit is global.
	MaxConcurrentAdminBatchOperation                  dynamicconfig.IntPropertyFn
	EnableBatchOperationsForStandaloneActivities      dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableBatchOperationsForStandaloneNexusOperations dynamicconfig.BoolPropertyFnWithNamespaceFilter

	EnableUpdateWorkflowExecution                              dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableUpdateWorkflowExecutionAsyncAccepted                 dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableCHASMCallbacks                                       dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableWorkflowUpdateCallbacks                              dynamicconfig.BoolPropertyFnWithNamespaceFilter
	NumConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute dynamicconfig.IntPropertyFnWithNamespaceFilter

	EnableWorkerVersioningData     dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableWorkerVersioningWorkflow dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableWorkerVersioningRules    dynamicconfig.BoolPropertyFnWithNamespaceFilter
	BlockOldVersioningPollers      dynamicconfig.BoolPropertyFnWithNamespaceFilter

	CallbackURLMaxLength    dynamicconfig.IntPropertyFnWithNamespaceFilter
	CallbackHeaderMaxSize   dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxCallbacksPerWorkflow dynamicconfig.IntPropertyFnWithNamespaceFilter
	CallbackEndpointConfigs dynamicconfig.TypedPropertyFnWithNamespaceFilter[callbacks.AddressMatchRules]

	// The callback kinds a client may attach to a workflow execution.
	WorkflowEnabledCallbackKinds dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]callbacks.Kind]

	MaxNexusOperationTokenLength   dynamicconfig.IntPropertyFnWithNamespaceFilter
	NexusRequestHeadersBlacklist   dynamicconfig.TypedPropertyFn[*regexp.Regexp]
	NexusForwardRequestUseEndpoint dynamicconfig.BoolPropertyFn
	NexusEnforceJWTAudience        dynamicconfig.BoolPropertyFn
	NexusOperationsMetricTagConfig dynamicconfig.TypedPropertyFn[chasmnexus.NexusMetricTagConfig]

	AdminEnableListHistoryTasks dynamicconfig.BoolPropertyFn

	MaskInternalErrorDetails dynamicconfig.BoolPropertyFnWithNamespaceFilter

	// Health check
	HistoryHostErrorPercentage dynamicconfig.FloatPropertyFn

	LogAllReqErrors dynamicconfig.BoolPropertyFnWithNamespaceFilter

	EnableEagerWorkflowStart   dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableSingleSessionWorkers dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableMultiSessionWorkers  dynamicconfig.BoolPropertyFnWithNamespaceFilter

	WorkflowRulesAPIsEnabled     dynamicconfig.BoolPropertyFnWithNamespaceFilter
	MaxWorkflowRulesPerNamespace dynamicconfig.IntPropertyFnWithNamespaceFilter

	EnableDurableWorkerHeartbeats                dynamicconfig.BoolPropertyFnWithNamespaceFilter
	WorkerHeartbeatsEnabled                      dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableCancelWorkerPollsOnShutdown            dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableMatchingFanOutForPollCancellation      dynamicconfig.BoolPropertyFnWithNamespaceFilter
	NumTaskQueueReadPartitions                   dynamicconfig.IntPropertyFnWithTaskQueueFilter
	WorkerCommandsEnabled                        dynamicconfig.BoolPropertyFnWithNamespaceFilter
	PollerAutoscalingAutoEnroll                  dynamicconfig.BoolPropertyFnWithNamespaceFilter
	WorkflowPauseEnabled                         dynamicconfig.BoolPropertyFnWithNamespaceFilter
	StandaloneNexusOperationsEnabled             dynamicconfig.BoolPropertyFnWithNamespaceFilter
	StandaloneNexusOperationEnabledCallbackKinds dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]callbacks.Kind]
	EnableWorkflowTaskCompletionPagination       dynamicconfig.BoolPropertyFnWithNamespaceFilter
	WorkflowTaskCompletionBufferSizeLimit        dynamicconfig.IntPropertyFnWithNamespaceFilter

	HTTPAllowedHosts   dynamicconfig.TypedPropertyFn[*regexp.Regexp]
	AllowedExperiments dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]string]

	// CHASM archetypes
	Activity *activity.Config

	// Time-Skipping related settings
	WorkflowTimeSkippingEnabled        dynamicconfig.BoolPropertyFnWithNamespaceFilter
	CHASMSchedulerTimeSkippingEnabled  dynamicconfig.BoolPropertyFnWithNamespaceFilter
	TimeSkippingMaxSkipPerSession      dynamicconfig.IntPropertyFnWithNamespaceFilter
	TimeSkippingMaxAccumulatedDuration dynamicconfig.DurationPropertyFn
}

// IsExperimentAllowed checks if an experiment is enabled for a given namespace in the dynamic config.
// Returns true if the experiment is explicitly listed or if "*" (wildcard)
// is present in the allowed experiments list.
func (c *Config) IsExperimentAllowed(experiment string, namespace string) bool {
	allowedExperiments := c.AllowedExperiments(namespace)
	for _, allowed := range allowedExperiments {
		if allowed == "*" || allowed == experiment {
			return true
		}
	}
	return false
}

func (c *Config) IsScheduleValidationDisabled(validation string, namespace string) bool {
	for _, disabled := range c.DisabledScheduleValidations(namespace) {
		if strings.EqualFold(disabled, validation) {
			return true
		}
	}
	return false
}

// NewConfig returns new service config with default values
func NewConfig(
	dc *dynamicconfig.Collection,
	numHistoryShards int32,
) *Config {
	return &Config{
		NumHistoryShards:                     numHistoryShards,
		EmitNamespaceLifecycleEvents:         dynamicconfig.EmitNamespaceLifecycleEvents.Get(dc),
		NamespaceReplicationTransportMode:    dynamicconfig.NamespaceReplicationTransportMode.Get(dc),
		PersistenceMaxQPS:                    dynamicconfig.FrontendPersistenceMaxQPS.Get(dc),
		PersistenceGlobalMaxQPS:              dynamicconfig.FrontendPersistenceGlobalMaxQPS.Get(dc),
		PersistenceNamespaceMaxQPS:           dynamicconfig.FrontendPersistenceNamespaceMaxQPS.Get(dc),
		PersistenceGlobalNamespaceMaxQPS:     dynamicconfig.FrontendPersistenceGlobalNamespaceMaxQPS.Get(dc),
		PersistencePerShardNamespaceMaxQPS:   dynamicconfig.DefaultPerShardNamespaceRPSMax,
		PersistenceDynamicRateLimitingParams: dynamicconfig.FrontendPersistenceDynamicRateLimitingParams.Get(dc),
		PersistenceQPSBurstRatio:             dynamicconfig.PersistenceQPSBurstRatio.Get(dc),

		VisibilityPersistenceMaxReadQPS:         dynamicconfig.VisibilityPersistenceMaxReadQPS.Get(dc),
		VisibilityPersistenceMaxWriteQPS:        dynamicconfig.VisibilityPersistenceMaxWriteQPS.Get(dc),
		VisibilityPersistenceSlowQueryThreshold: dynamicconfig.VisibilityPersistenceSlowQueryThreshold.Get(dc),
		VisibilityMaxPageSize:                   dynamicconfig.FrontendVisibilityMaxPageSize.Get(dc),
		EnableReadFromSecondaryVisibility:       dynamicconfig.EnableReadFromSecondaryVisibility.Get(dc),
		VisibilityEnableShadowReadMode:          dynamicconfig.VisibilityEnableShadowReadMode.Get(dc),
		VisibilityDisableOrderByClause:          dynamicconfig.VisibilityDisableOrderByClause.Get(dc),
		VisibilityEnableManualPagination:        dynamicconfig.VisibilityEnableManualPagination.Get(dc),
		VisibilityAllowList:                     dynamicconfig.VisibilityAllowList.Get(dc),
		SuppressErrorSetSystemSearchAttribute:   dynamicconfig.SuppressErrorSetSystemSearchAttribute.Get(dc),

		HistoryMaxPageSize:                  dynamicconfig.FrontendHistoryMaxPageSize.Get(dc),
		RPS:                                 dynamicconfig.FrontendRPS.Get(dc),
		GlobalRPS:                           dynamicconfig.FrontendGlobalRPS.Get(dc),
		OperatorRPSRatio:                    dynamicconfig.OperatorRPSRatio.Get(dc),
		EnableAdminPodLevelRateLimit:        dynamicconfig.AdminEnablePodLevelRateLimit.Get(dc),
		NamespaceReplicationInducingAPIsRPS: dynamicconfig.FrontendNamespaceReplicationInducingAPIsRPS.Get(dc),

		MaxNamespaceRPSPerInstance:                                        dynamicconfig.FrontendMaxNamespaceRPSPerInstance.Get(dc),
		MaxNamespaceBurstRatioPerInstance:                                 dynamicconfig.FrontendMaxNamespaceBurstRatioPerInstance.Get(dc),
		ResourceExhaustedRetryDelayFloor:                                  dynamicconfig.FrontendResourceExhaustedRetryDelayFloor.Get(dc),
		MaxConcurrentLongRunningRequestsPerInstance:                       dynamicconfig.FrontendMaxConcurrentLongRunningRequestsPerInstance.Get(dc),
		MaxGlobalConcurrentLongRunningRequests:                            dynamicconfig.FrontendGlobalMaxConcurrentLongRunningRequests.Get(dc),
		MaxInternalPerNSConcurrentLongRunningRequestsPerInstance:          dynamicconfig.FrontendInternalPerNSMaxConcurrentLongRunningRequestsPerInstance.Get(dc),
		MaxGlobalInternalPerNSConcurrentLongRunningRequests:               dynamicconfig.FrontendGlobalInternalPerNSMaxConcurrentLongRunningRequests.Get(dc),
		EnableInternalPerNSNamespaceRPS:                                   dynamicconfig.FrontendEnableInternalPerNSNamespaceRPS.Get(dc),
		MaxInternalPerNSNamespaceRPSPerInstance:                           dynamicconfig.FrontendInternalPerNSMaxNamespaceRPSPerInstance.Get(dc),
		GlobalInternalPerNSNamespaceRPS:                                   dynamicconfig.FrontendGlobalInternalPerNSNamespaceRPS.Get(dc),
		PollWaitForNamespaceRateLimitToken:                                dynamicconfig.PollWaitForNamespaceRateLimitToken.Get(dc),
		MaxNamespaceVisibilityRPSPerInstance:                              dynamicconfig.FrontendMaxNamespaceVisibilityRPSPerInstance.Get(dc),
		MaxNamespaceVisibilityBurstRatioPerInstance:                       dynamicconfig.FrontendMaxNamespaceVisibilityBurstRatioPerInstance.Get(dc),
		MaxNamespaceNamespaceReplicationInducingAPIsRPSPerInstance:        dynamicconfig.FrontendMaxNamespaceNamespaceReplicationInducingAPIsRPSPerInstance.Get(dc),
		MaxNamespaceNamespaceReplicationInducingAPIsBurstRatioPerInstance: dynamicconfig.FrontendMaxNamespaceNamespaceReplicationInducingAPIsBurstRatioPerInstance.Get(dc),
		GlobalWorkerDeploymentReadRPS:                                     dynamicconfig.FrontendGlobalWorkerDeploymentReadRPS.Get(dc),
		GlobalWorkerDeploymentReadBurstRatio:                              dynamicconfig.FrontendGlobalWorkerDeploymentReadBurstRatio.Get(dc),

		GlobalNamespaceRPS:                     dynamicconfig.FrontendGlobalNamespaceRPS.Get(dc),
		InternalFEGlobalNamespaceRPS:           dynamicconfig.InternalFrontendGlobalNamespaceRPS.Get(dc),
		GlobalNamespaceVisibilityRPS:           dynamicconfig.FrontendGlobalNamespaceVisibilityRPS.Get(dc),
		InternalFEGlobalNamespaceVisibilityRPS: dynamicconfig.InternalFrontendGlobalNamespaceVisibilityRPS.Get(dc),
		// Overshoot since these low rate limits don't work well in an uncoordinated global limiter.
		GlobalNamespaceNamespaceReplicationInducingAPIsRPS: dynamicconfig.FrontendGlobalNamespaceNamespaceReplicationInducingAPIsRPS.Get(dc),

		MaxIDLengthLimit:                         dynamicconfig.MaxIDLengthLimit.Get(dc),
		WorkerBuildIdSizeLimit:                   dynamicconfig.WorkerBuildIdSizeLimit.Get(dc),
		ReachabilityTaskQueueScanLimit:           dynamicconfig.ReachabilityTaskQueueScanLimit.Get(dc),
		ReachabilityQueryBuildIdLimit:            dynamicconfig.ReachabilityQueryBuildIdLimit.Get(dc),
		ReachabilityCacheOpenWFsTTL:              dynamicconfig.ReachabilityCacheOpenWFsTTL.Get(dc),
		ReachabilityCacheClosedWFsTTL:            dynamicconfig.ReachabilityCacheClosedWFsTTL.Get(dc),
		ReachabilityQuerySetDurationSinceDefault: dynamicconfig.ReachabilityQuerySetDurationSinceDefault.Get(dc),
		MaxBadBinaries:                           dynamicconfig.FrontendMaxBadBinaries.Get(dc),
		DisableListVisibilityByFilter:            dynamicconfig.DisableListVisibilityByFilter.Get(dc),
		BlobSizeLimitError:                       dynamicconfig.BlobSizeLimitError.Get(dc),
		BlobSizeLimitWarn:                        dynamicconfig.BlobSizeLimitWarn.Get(dc),
		MemoSizeLimitError:                       dynamicconfig.MemoSizeLimitError.Get(dc),
		ThrottledLogRPS:                          dynamicconfig.FrontendThrottledLogRPS.Get(dc),
		ShutdownDrainDuration:                    dynamicconfig.FrontendShutdownDrainDuration.Get(dc),
		ShutdownFailHealthCheckDuration:          dynamicconfig.FrontendShutdownFailHealthCheckDuration.Get(dc),
		EnableNamespaceNotActiveAutoForwarding:   dynamicconfig.EnableNamespaceNotActiveAutoForwarding.Get(dc),
		EnableNamespaceSoftDelete:                dynamicconfig.EnableNamespaceSoftDelete.Get(dc),
		ForceNamespaceSelectedAPIAutoForwarding:  dynamicconfig.ForceNamespaceSelectedAPIAutoForwarding.Get(dc),
		NamespaceMinRetentionLocal:               dynamicconfig.NamespaceMinRetentionLocal.Get(dc),
		NamespaceMinRetentionGlobal:              dynamicconfig.NamespaceMinRetentionGlobal.Get(dc),
		SearchAttributesNumberOfKeysLimit:        dynamicconfig.SearchAttributesNumberOfKeysLimit.Get(dc),
		SearchAttributesSizeOfValueLimit:         dynamicconfig.SearchAttributesSizeOfValueLimit.Get(dc),
		SearchAttributesTotalSizeLimit:           dynamicconfig.SearchAttributesTotalSizeLimit.Get(dc),
		VisibilityArchivalQueryMaxPageSize:       dynamicconfig.VisibilityArchivalQueryMaxPageSize.Get(dc),
		DisallowQuery:                            dynamicconfig.DisallowQuery.Get(dc),
		SendRawWorkflowHistory:                   dynamicconfig.SendRawWorkflowHistory.Get(dc),
		DefaultWorkflowRetryPolicy:               dynamicconfig.DefaultWorkflowRetryPolicy.Get(dc),
		DefaultWorkflowTaskTimeout:               dynamicconfig.DefaultWorkflowTaskTimeout.Get(dc),
		EnableServerVersionCheck:                 dynamicconfig.EnableServerVersionCheck.Get(dc),
		EnableTokenNamespaceEnforcement:          dynamicconfig.EnableTokenNamespaceEnforcement.Get(dc),
		ExposeAuthorizerErrors:                   dynamicconfig.ExposeAuthorizerErrors.Get(dc),
		KeepAliveMinTime:                         dynamicconfig.KeepAliveMinTime.Get(dc),
		KeepAlivePermitWithoutStream:             dynamicconfig.KeepAlivePermitWithoutStream.Get(dc),
		KeepAliveMaxConnectionIdle:               dynamicconfig.KeepAliveMaxConnectionIdle.Get(dc),
		KeepAliveMaxConnectionAge:                dynamicconfig.KeepAliveMaxConnectionAge.Get(dc),
		KeepAliveMaxConnectionAgeGrace:           dynamicconfig.KeepAliveMaxConnectionAgeGrace.Get(dc),
		KeepAliveTime:                            dynamicconfig.KeepAliveTime.Get(dc),
		KeepAliveTimeout:                         dynamicconfig.KeepAliveTimeout.Get(dc),

		DeleteNamespaceDeleteActivityRPS:                    dynamicconfig.DeleteNamespaceDeleteActivityRPS.Get(dc),
		DeleteNamespacePageSize:                             dynamicconfig.DeleteNamespacePageSize.Get(dc),
		DeleteNamespacePagesPerExecution:                    dynamicconfig.DeleteNamespacePagesPerExecution.Get(dc),
		DeleteNamespaceConcurrentDeleteExecutionsActivities: dynamicconfig.DeleteNamespaceConcurrentDeleteExecutionsActivities.Get(dc),
		DeleteNamespaceNamespaceDeleteDelay:                 dynamicconfig.DeleteNamespaceNamespaceDeleteDelay.Get(dc),
		NamespaceRestoreConvergenceWait:                     dynamicconfig.NamespaceRestoreConvergenceWait.Get(dc),

		MaxFairnessWeightOverrideConfigLimit: dynamicconfig.MatchingMaxFairnessKeyWeightOverrides.Get(dc),

		EnableSchedules:                      dynamicconfig.FrontendEnableSchedules.Get(dc),
		StripV2ScheduleInfoMemo:              dynamicconfig.FrontendStripV2ScheduleInfoMemo.Get(dc),
		SchedulerV1VersionCeiling:            dynamicconfig.SchedulerV1VersionCeiling.Get(dc),
		SchedulerV1VersionOverride:           dynamicconfig.SchedulerV1VersionOverride.Get(dc),
		EnableChasm:                          dynamicconfig.EnableChasm.Get(dc),
		EnableCHASMSchedulerCreation:         dynamicconfig.EnableCHASMSchedulerCreation.Get(dc),
		CHASMSchedulerCreationRolloutPercent: dynamicconfig.CHASMSchedulerCreationRolloutPercent.Get(dc),
		EnableCHASMSchedulerRouting:          dynamicconfig.EnableCHASMSchedulerRouting.Get(dc),
		EnableCHASMSchedulerSentinels:        dynamicconfig.EnableCHASMSchedulerSentinels.Get(dc),
		DisabledScheduleValidations:          dynamicconfig.FrontendDisabledScheduleValidations.Get(dc),

		// [cleanup-wv-pre-release]
		EnableDeployments:        dynamicconfig.EnableDeployments.Get(dc),
		EnableDeploymentVersions: dynamicconfig.EnableDeploymentVersions.Get(dc),

		EnableBatcher:                                     dynamicconfig.FrontendEnableBatcher.Get(dc),
		MaxConcurrentBatchOperation:                       dynamicconfig.FrontendMaxConcurrentBatchOperationPerNamespace.Get(dc),
		MaxExecutionCountBatchOperation:                   dynamicconfig.FrontendMaxExecutionCountBatchOperationPerNamespace.Get(dc),
		OmitBatchOperationExecutionsInMemo:                dynamicconfig.FrontendOmitBatchOperationExecutionsInMemo.Get(dc),
		MaxConcurrentAdminBatchOperation:                  dynamicconfig.FrontendMaxConcurrentAdminBatchOperation.Get(dc),
		EnableBatchOperationsForStandaloneActivities:      dynamicconfig.FrontendEnableBatchOperationsForStandaloneActivities.Get(dc),
		EnableBatchOperationsForStandaloneNexusOperations: dynamicconfig.FrontendEnableBatchOperationsForStandaloneNexusOperations.Get(dc),

		EnableUpdateWorkflowExecution:                              dynamicconfig.FrontendEnableUpdateWorkflowExecution.Get(dc),
		EnableUpdateWorkflowExecutionAsyncAccepted:                 dynamicconfig.FrontendEnableUpdateWorkflowExecutionAsyncAccepted.Get(dc),
		EnableCHASMCallbacks:                                       dynamicconfig.EnableCHASMCallbacks.Get(dc),
		EnableWorkflowUpdateCallbacks:                              dynamicconfig.EnableWorkflowUpdateCallbacks.Get(dc),
		NumConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute: dynamicconfig.NumConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute.Get(dc),

		EnableWorkerVersioningData:     dynamicconfig.FrontendEnableWorkerVersioningDataAPIs.Get(dc),
		EnableWorkerVersioningWorkflow: dynamicconfig.FrontendEnableWorkerVersioningWorkflowAPIs.Get(dc),
		EnableWorkerVersioningRules:    dynamicconfig.FrontendEnableWorkerVersioningRuleAPIs.Get(dc),
		BlockOldVersioningPollers:      dynamicconfig.FrontendBlockOldVersioningPollers.Get(dc),

		CallbackURLMaxLength:           dynamicconfig.FrontendCallbackURLMaxLength.Get(dc),
		CallbackHeaderMaxSize:          dynamicconfig.FrontendCallbackHeaderMaxSize.Get(dc),
		MaxCallbacksPerWorkflow:        dynamicconfig.MaxCallbacksPerWorkflow.Get(dc),
		MaxNexusOperationTokenLength:   nexusoperations.MaxOperationTokenLength.Get(dc),
		NexusRequestHeadersBlacklist:   dynamicconfig.FrontendNexusRequestHeadersBlacklist.Get(dc),
		NexusForwardRequestUseEndpoint: dynamicconfig.FrontendNexusForwardRequestUseEndpointDispatch.Get(dc),
		NexusEnforceJWTAudience:        dynamicconfig.FrontendNexusEnforceJWTAudience.Get(dc),
		NexusOperationsMetricTagConfig: nexusoperations.MetricTagConfiguration.Get(dc),

		CallbackEndpointConfigs:      chasmcallback.AllowedAddresses.Get(dc),
		WorkflowEnabledCallbackKinds: chasmworkflow.EnabledCallbackKinds.Get(dc),

		AdminEnableListHistoryTasks: dynamicconfig.AdminEnableListHistoryTasks.Get(dc),

		MaskInternalErrorDetails: dynamicconfig.FrontendMaskInternalErrorDetails.Get(dc),

		HistoryHostErrorPercentage:                   dynamicconfig.HistoryHostErrorPercentage.Get(dc),
		LogAllReqErrors:                              dynamicconfig.LogAllReqErrors.Get(dc),
		EnableEagerWorkflowStart:                     dynamicconfig.EnableEagerWorkflowStart.Get(dc),
		EnableSingleSessionWorkers:                   dynamicconfig.EnableSingleSessionWorkers.Get(dc),
		EnableMultiSessionWorkers:                    dynamicconfig.EnableMultiSessionWorkers.Get(dc),
		WorkflowRulesAPIsEnabled:                     dynamicconfig.WorkflowRulesAPIsEnabled.Get(dc),
		MaxWorkflowRulesPerNamespace:                 dynamicconfig.MaxWorkflowRulesPerNamespace.Get(dc),
		EnableDurableWorkerHeartbeats:                chasmworker.EnableDurableWorkerHeartbeats.Get(dc),
		WorkerHeartbeatsEnabled:                      dynamicconfig.WorkerHeartbeatsEnabled.Get(dc),
		EnableCancelWorkerPollsOnShutdown:            dynamicconfig.EnableCancelWorkerPollsOnShutdown.Get(dc),
		EnableMatchingFanOutForPollCancellation:      dynamicconfig.EnableMatchingFanOutForPollCancellation.Get(dc),
		NumTaskQueueReadPartitions:                   dynamicconfig.MatchingNumTaskqueueReadPartitions.Get(dc),
		WorkerCommandsEnabled:                        dynamicconfig.WorkerCommandsEnabled.Get(dc),
		PollerAutoscalingAutoEnroll:                  dynamicconfig.PollerAutoscalingAutoEnroll.Get(dc),
		WorkflowPauseEnabled:                         dynamicconfig.WorkflowPauseEnabled.Get(dc),
		StandaloneNexusOperationsEnabled:             chasmnexus.Enabled.Get(dc),
		StandaloneNexusOperationEnabledCallbackKinds: chasmnexus.EnabledCallbackKinds.Get(dc),
		EnableWorkflowTaskCompletionPagination:       dynamicconfig.EnableWorkflowTaskCompletionPagination.Get(dc),
		WorkflowTaskCompletionBufferSizeLimit:        dynamicconfig.WorkflowTaskCompletionBufferSizeLimit.Get(dc),

		HTTPAllowedHosts:   dynamicconfig.FrontendHTTPAllowedHosts.Get(dc),
		AllowedExperiments: dynamicconfig.FrontendAllowedExperiments.Get(dc),

		Activity: activity.ConfigProvider(dc),

		// Time-Skipping related settings
		WorkflowTimeSkippingEnabled:        dynamicconfig.WorkflowTimeSkippingEnabled.Get(dc),
		CHASMSchedulerTimeSkippingEnabled:  dynamicconfig.CHASMSchedulerTimeSkippingEnabled.Get(dc),
		TimeSkippingMaxSkipPerSession:      dynamicconfig.TimeSkippingMaxSkipPerSession.Get(dc),
		TimeSkippingMaxAccumulatedDuration: dynamicconfig.TimeSkippingMaxAccumulatedDuration.Get(dc),

		EnableElasticsearchNamespaceSearchAttributeAliases: dynamicconfig.EnableElasticsearchNamespaceSearchAttributeAliases.Get(dc),
	}
}

// Service represents the frontend service
type Service struct {
	config *Config

	healthServer      *health.Server
	handler           Handler
	adminHandler      *AdminHandler
	operatorHandler   *OperatorHandlerImpl
	versionChecker    *VersionChecker
	visibilityManager manager.VisibilityManager
	server            *grpc.Server
	httpAPIServer     *HTTPAPIServer

	logger            log.Logger
	grpcListener      net.Listener
	metricsHandler    metrics.Handler
	membershipMonitor membership.Monitor
}

func NewService(
	serviceConfig *Config,
	server *grpc.Server,
	healthServer *health.Server,
	httpAPIServer *HTTPAPIServer,
	handler Handler,
	adminHandler *AdminHandler,
	operatorHandler *OperatorHandlerImpl,
	versionChecker *VersionChecker,
	visibilityMgr manager.VisibilityManager,
	logger log.Logger,
	grpcListener net.Listener,
	metricsHandler metrics.Handler,
	membershipMonitor membership.Monitor,
) *Service {
	return &Service{
		config:            serviceConfig,
		server:            server,
		healthServer:      healthServer,
		httpAPIServer:     httpAPIServer,
		handler:           handler,
		adminHandler:      adminHandler,
		operatorHandler:   operatorHandler,
		versionChecker:    versionChecker,
		visibilityManager: visibilityMgr,
		logger:            logger,
		grpcListener:      grpcListener,
		metricsHandler:    metricsHandler,
		membershipMonitor: membershipMonitor,
	}
}

// Start starts the service
func (s *Service) Start() {
	s.logger.Info("frontend starting")

	healthpb.RegisterHealthServer(s.server, s.healthServer)
	workflowservice.RegisterWorkflowServiceServer(s.server, s.handler)
	adminservice.RegisterAdminServiceServer(s.server, s.adminHandler)
	operatorservice.RegisterOperatorServiceServer(s.server, s.operatorHandler)

	reflection.Register(s.server)

	// must start resource first
	metrics.RestartCount.With(s.metricsHandler).Record(1)

	s.versionChecker.Start()
	s.adminHandler.Start()
	s.operatorHandler.Start()
	s.handler.Start()

	go func() {
		s.logger.Info("Starting to serve on frontend listener")
		if err := s.server.Serve(s.grpcListener); err != nil {
			s.logger.Fatal("Failed to serve on frontend listener", tag.Error(err))
		}
	}()

	if s.httpAPIServer != nil {
		go func() {
			if err := s.httpAPIServer.Serve(); err != nil {
				s.logger.Fatal("Failed to serve HTTP API server", tag.Error(err))
			}
		}()
	} else {
		s.logger.Warn("HTTP API port has not been set. Nexus HTTP endpoints will not be available. " +
			"To enable Nexus, follow these instructions: https://github.com/temporalio/temporal/blob/main/docs/architecture/nexus.md#enabling-nexus.")
	}

	go s.membershipMonitor.Start()
}

// Stop stops the service
func (s *Service) Stop() {
	// initiate graceful shutdown:
	// 1. Fail rpc health check, this will cause client side load balancer to stop forwarding requests to this node
	// 2. wait for failure detection time
	// 3. stop taking new requests by returning InternalServiceError
	// 4. Wait for X second
	// 5. Stop everything forcefully and return

	requestDrainTime := max(time.Second, s.config.ShutdownDrainDuration())
	failureDetectionTime := max(0, s.config.ShutdownFailHealthCheckDuration())

	s.logger.Info("ShutdownHandler: Updating gRPC health status to ShuttingDown")
	s.healthServer.Shutdown()
	s.membershipMonitor.SetDraining(true)

	s.logger.Info("ShutdownHandler: Waiting for others to discover I am unhealthy")
	time.Sleep(failureDetectionTime)

	s.handler.Stop()
	s.operatorHandler.Stop()
	s.adminHandler.Stop()
	s.versionChecker.Stop()
	s.visibilityManager.Close()

	s.logger.Info("ShutdownHandler: Draining traffic")
	// Gracefully stop gRPC server and HTTP API server concurrently
	var wg sync.WaitGroup
	wg.Go(func() {
		t := time.AfterFunc(requestDrainTime, func() {
			s.logger.Info("ShutdownHandler: Drain time expired, stopping all traffic")
			s.server.Stop()
		})
		s.server.GracefulStop()
		t.Stop()
	})
	if s.httpAPIServer != nil {
		wg.Go(func() {
			s.httpAPIServer.GracefulStop(requestDrainTime)
		})
	}
	wg.Wait()

	if s.metricsHandler != nil {
		s.metricsHandler.Stop(s.logger)
	}

	s.logger.Info("frontend stopped")
}
