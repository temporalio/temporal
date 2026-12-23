package dynamicconfig

import (
	"math"
	"os"
	"time"

	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/server/common/debug"
	"go.temporal.io/server/common/health"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/retrypolicy"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/server/common/util"
	"go.temporal.io/server/service/matching/counter"
	"go.temporal.io/testx/failpoint"
)

const (
	NamespaceReplicationTransportModeLegacy = "legacy"
	NamespaceReplicationTransportModeShadow = "shadow"
	NamespaceReplicationTransportModeCHASM  = "chasm"
)

var (
	// keys for dynamic config itself
	DynamicConfigSubscriptionPollInterval = NewGlobalDurationSetting(
		"dynamicconfig.subscriptionPollInterval",
		time.Minute,
		`Poll interval for emulating subscriptions on non-subscribable Client.`,
	)

	// keys for admin

	AdminEnableListHistoryTasks = NewGlobalBoolSetting(
		"admin.enableListHistoryTasks",
		true,
		`AdminEnableListHistoryTasks is the key for enabling listing history tasks`,
	)
	AdminEnablePodLevelRateLimit = NewGlobalBoolSetting(
		"admin.enablePodLevelRateLimit",
		true,
		`AdminEnablePodLevelRateLimit gates whether AdminService.DescribeMutableState, GetWorkflowExecutionRawHistory
and GetWorkflowExecutionRawHistoryV2 are subject to pod-level rate limiting. Read once at process startup:
changing this value requires a restart to take effect.`,
	)
	AdminMatchingNamespaceToPartitionDispatchRate = NewNamespaceFloatSetting(
		"admin.matchingNamespaceToPartitionDispatchRate",
		10000,
		`AdminMatchingNamespaceToPartitionDispatchRate is the max qps of any task queue partition for a given namespace`,
	)
	AdminMatchingNamespaceTaskqueueToPartitionDispatchRate = NewTaskQueueFloatSetting(
		"admin.matchingNamespaceTaskqueueToPartitionDispatchRate",
		1000,
		`AdminMatchingNamespaceTaskqueueToPartitionDispatchRate is the max qps of a task queue partition for a given namespace & task queue`,
	)

	// keys for system

	VisibilityPersistenceMaxReadQPS = NewGlobalIntSetting(
		"system.visibilityPersistenceMaxReadQPS",
		9000,
		`VisibilityPersistenceMaxReadQPS is the max QPC system host can query visibility DB for read.`,
	)
	VisibilityPersistenceMaxWriteQPS = NewGlobalIntSetting(
		"system.visibilityPersistenceMaxWriteQPS",
		9000,
		`VisibilityPersistenceMaxWriteQPS is the max QPC system host can query visibility DB for write.`,
	)
	VisibilityPersistenceSlowQueryThreshold = NewGlobalDurationSetting(
		"system.visibilityPersistenceSlowQueryThreshold",
		time.Second,
		`VisibilityPersistenceSlowQueryThreshold is the threshold above which a query is considered slow and logged.`,
	)
	EnableReadFromSecondaryVisibility = NewNamespaceBoolSetting(
		"system.enableReadFromSecondaryVisibility",
		false,
		`EnableReadFromSecondaryVisibility is the config to enable read from secondary visibility`,
	)
	VisibilityEnableShadowReadMode = NewGlobalBoolSetting(
		"system.visibilityEnableShadowReadMode",
		false,
		`VisibilityEnableShadowReadMode is the config to enable shadow read from secondary visibility`,
	)
	SecondaryVisibilityWritingMode = NewGlobalTypedSettingWithConverter(
		"system.secondaryVisibilityWritingMode",
		convertStringEnum([]string{"off", "on", "dual"}),
		"off",
		`SecondaryVisibilityWritingMode is key for how to write to secondary visibility`,
	)
	NamespaceReplicationTransportMode = NewGlobalTypedSettingWithConverter(
		"system.namespaceReplicationTransportMode",
		convertStringEnum([]string{NamespaceReplicationTransportModeLegacy, NamespaceReplicationTransportModeShadow, NamespaceReplicationTransportModeCHASM}),
		NamespaceReplicationTransportModeLegacy,
		`NamespaceReplicationTransportMode selects the outgoing namespace replication transport: legacy, shadow, or chasm.
Enable chasm only after compatible frontend/history binaries and authoritative replication observability are deployed on every participating cluster.
Changing this setting does not disable incoming authoritative deliveries or stop existing CHASM executions.`,
	)
	VisibilityDisableOrderByClause = NewNamespaceBoolSetting(
		"system.visibilityDisableOrderByClause",
		true,
		`VisibilityDisableOrderByClause is the config to disable ORDERY BY clause for Elasticsearch`,
	)
	VisibilityEnableManualPagination = NewNamespaceBoolSetting(
		"system.visibilityEnableManualPagination",
		true,
		`VisibilityEnableManualPagination is the config to enable manual pagination for Elasticsearch`,
	)
	VisibilityAllowList = NewNamespaceBoolSetting(
		"system.visibilityAllowList",
		false,
		`VisibilityAllowList is the config to allow list of values for regular types`,
	)
	SuppressErrorSetSystemSearchAttribute = NewNamespaceBoolSetting(
		"system.suppressErrorSetSystemSearchAttribute",
		false,
		`SuppressErrorSetSystemSearchAttribute suppresses errors when trying to set
values in system search attributes.`,
	)

	HistoryArchivalState = NewGlobalStringSetting(
		"system.historyArchivalState",
		"", // actual default is from static config
		`HistoryArchivalState is key for the state of history archival`,
	)
	EnableReadFromHistoryArchival = NewGlobalBoolSetting(
		"system.enableReadFromHistoryArchival",
		false, // actual default is from static config
		`EnableReadFromHistoryArchival is key for enabling reading history from archival store`,
	)
	VisibilityArchivalState = NewGlobalStringSetting(
		"system.visibilityArchivalState",
		"", // actual default is from static config
		`VisibilityArchivalState is key for the state of visibility archival`,
	)
	EnableReadFromVisibilityArchival = NewGlobalBoolSetting(
		"system.enableReadFromVisibilityArchival",
		false, // actual default is from static config
		`EnableReadFromVisibilityArchival is key for enabling reading visibility from archival store`,
	)
	EnableNamespaceNotActiveAutoForwarding = NewNamespaceBoolSetting(
		"system.enableNamespaceNotActiveAutoForwarding",
		true,
		`EnableNamespaceNotActiveAutoForwarding whether enabling DC auto forwarding to active cluster
for signal / start / signal with start API if namespace is not active`,
	)
	ForceNamespaceSelectedAPIAutoForwarding = NewNamespaceBoolSetting(
		"system.forceNamespaceSelectedAPIAutoForwarding",
		false,
		`ForceNamespaceSelectedAPIAutoForwarding forces selective (whitelist) API forwarding for the namespace when true, overriding all-apis-forwarding policy for that namespace`,
	)
	TransactionSizeLimit = NewGlobalIntSetting(
		"system.transactionSizeLimit",
		primitives.DefaultTransactionSizeLimit,
		`TransactionSizeLimit is the largest allowed transaction size to persistence`,
	)
	DisallowQuery = NewNamespaceBoolSetting(
		"system.disallowQuery",
		false,
		`DisallowQuery is the key to disallow query for a namespace`,
	)
	EnableCrossNamespaceCommands = NewGlobalBoolSetting(
		"system.enableCrossNamespaceCommands",
		false,
		`EnableCrossNamespaceCommands is the key to enable commands for external namespaces`,
	)
	DisableStreamingAuthorizer = NewGlobalBoolSetting(
		"system.disableStreamingAuthorizer",
		false,
		`DisableStreamingAuthorizer is the key to disable the auth on streaming endpoint`,
	)
	RetryUnboundedOnSystemResourceExhausted = NewGlobalBoolSetting(
		"system.retryUnboundedOnSystemResourceExhausted",
		false,
		`RetryUnboundedOnSystemResourceExhausted controls retry behavior of inter-service
calls (frontend, CHASM, etc.) to history and matching on system-scoped ResourceExhausted
errors. When false (the default), these calls follow the standard 2-attempt cap. When
true, they ignore the attempt cap and keep retrying for up to the policy's expiration
interval (1 minute) or until the caller's context is cancelled, whichever comes first.`,
	)
	ClusterMetadataRefreshInterval = NewGlobalDurationSetting(
		"system.clusterMetadataRefreshInterval",
		time.Minute,
		`ClusterMetadataRefreshInterval is config to manage cluster metadata table refresh interval`,
	)
	ForceSearchAttributesCacheRefreshOnRead = NewGlobalBoolSetting(
		"system.forceSearchAttributesCacheRefreshOnRead",
		false,
		`ForceSearchAttributesCacheRefreshOnRead forces refreshing search attributes cache on a read operation, so we always
get the latest data from DB. This effectively bypasses cache value and is used to facilitate testing of changes in
search attributes. This should not be turned on in production.`,
	)
	EnableRingpopTLS = NewGlobalBoolSetting(
		"system.enableRingpopTLS",
		false,
		`EnableRingpopTLS controls whether to use TLS for ringpop, using the same "internode" TLS
config as the other services.`,
	)
	RingpopApproximateMaxPropagationTime = NewGlobalDurationSetting(
		"system.ringpopApproximateMaxPropagationTime",
		3*time.Second,
		`RingpopApproximateMaxPropagationTime is used for timing certain startup and shutdown processes.
(It is not and doesn't have to be a guarantee.)`,
	)
	RingpopReplicaPoints = NewGlobalIntSetting(
		"system.ringpopReplicaPoints",
		100,
		`RingpopReplicaPoints is the number of virtual nodes (replica points) per physical host
in the consistent hash ring used by ringpop. Changing it may cause service disruption during deployment.`,
	)
	EnableParentClosePolicyWorker = NewGlobalBoolSetting(
		"system.enableParentClosePolicyWorker",
		true,
		`EnableParentClosePolicyWorker decides whether or not enable system workers for processing parent close policy task`,
	)
	EnableStickyQuery = NewNamespaceBoolSetting(
		"system.enableStickyQuery",
		true,
		`EnableStickyQuery indicates if sticky query should be enabled per namespace`,
	)
	EnableActivityEagerExecution = NewNamespaceBoolSetting(
		"system.enableActivityEagerExecution",
		true,
		`EnableActivityEagerExecution indicates if activity eager execution is enabled per namespace`,
	)
	EnableActivityEagerDispatchCheck = NewNamespaceBoolSetting(
		"system.enableActivityEagerDispatchCheck",
		false,
		`EnableActivityEagerDispatchCheck controls whether history asks matching for a grant before eagerly dispatching an activity.`,
	)
	EnableCancelActivityWorkerCommand = NewNamespaceBoolSetting(
		"system.enableCancelActivityWorkerCommand",
		true,
		`EnableCancelActivityWorkerCommand enables pushing activity cancellation to workers via Nexus worker commands`,
	)
	WorkflowHeartbeatNotificationRolloutPercent = NewNamespaceIntSetting(
		"history.workflowHeartbeatNotificationRolloutPercent",
		0,
		`WorkflowHeartbeatNotificationRolloutPercent selects a stable percentage of workflows per namespace for heartbeat notifications. Zero selects none; 100 selects all.
Keep at zero until all Matching hosts support matching.latencySensitiveMinDispatchTimeout. Disable before rolling Matching back to a version without that support.`,
	)
	WorkflowHeartbeatNotificationDispatchTimeout = NewNamespaceDurationSetting(
		"history.workflowHeartbeatNotificationDispatchTimeout",
		600*time.Millisecond,
		`WorkflowHeartbeatNotificationDispatchTimeout limits how long History waits for Matching to dispatch a Workflow Task heartbeat notification and receive a worker response.
If any Matching host still uses component.nexusoperations.limit.dispatch.task.timeout.min for worker commands,
this timeout must exceed that buffer by enough time for dispatch and response delivery.`,
	)
	WorkerCommandsDispatchTimeout = NewGlobalDurationSetting(
		"system.workerCommandsDispatchTimeout",
		5*time.Second*debug.TimeoutMultiplier,
		`WorkerCommandsDispatchTimeout is the timeout for dispatching worker commands to a worker via Nexus.`+
			` A small value is used to detect missing workers sooner — otherwise the outbound executor`+
			` thread is held waiting for a poller that will never arrive.`,
	)
	WorkerCommandsMaxAttempts = NewGlobalIntSetting(
		"system.workerCommandsMaxAttempts",
		30,
		`WorkerCommandsMaxAttempts is the maximum number of dispatch attempts for a worker commands task before dropping it.`+
			` This only applies to transport errors (e.g. matching server unavailable) — missing poller`+
			` timeouts are not retried. Set high enough to ride out matching server rolling restarts —`+
			` with the default backoff (initial=1s, coefficient=1.1), 30 attempts spreads retries over`+
			` ~2 minutes. Transport errors fail fast, so more attempts are cheap.`,
	)
	NamespaceMinRetentionGlobal = NewGlobalDurationSetting(
		"system.namespaceMinRetentionGlobal",
		24*time.Hour,
		`Minimum retention duration for global namespaces. This value should only be lowered for testing purposes.`,
	)
	NamespaceMinRetentionLocal = NewGlobalDurationSetting(
		"system.namespaceMinRetentionLocal",
		time.Hour,
		`Minimum retention duration for local namespaces. This value should only be lowered for testing purposes.`,
	)
	EnableActivityRetryStampIncrement = NewGlobalBoolSetting(
		"system.enableActivityRetryStampIncrement",
		false,
		`EnableActivityRetryStampIncrement indicates if activity retry stamp increment is enabled`,
	)
	EnableEagerWorkflowStart = NewNamespaceBoolSetting(
		"system.enableEagerWorkflowStart",
		true,
		`Toggles "eager workflow start" - returning the first workflow task inline in the
response to a StartWorkflowExecution request and skipping the trip through matching.`,
	)
	EnableWorkflowEagerDispatchCheck = NewNamespaceBoolSetting(
		"system.enableWorkflowEagerDispatchCheck",
		false,
		`EnableWorkflowEagerDispatchCheck controls whether history asks matching for a grant before eagerly starting a workflow.`,
	)
	NamespaceCacheRefreshInterval = NewGlobalDurationSetting(
		"system.namespaceCacheRefreshInterval",
		2*time.Second,
		`NamespaceCacheRefreshInterval is the key for namespace cache refresh interval dynamic config`,
	)
	EmitNamespaceLifecycleEvents = NewGlobalBoolSetting(
		"system.emitNamespaceLifecycleEvents",
		false,
		`EmitNamespaceLifecycleEvents controls whether services emit NamespaceLifecycle and NamespaceReplicationLifecycle wide events. Cluster-level; default off.`,
	)
	TaskQueueUserDataReplicationEvents = NewGlobalBoolSetting(
		"system.taskQueueUserDataReplicationEvents",
		false,
		`Controls emission of task queue user data replication wide events. When enabled, every worker apply, root apply, owner write, and DLQ write is emitted, except tasks dropped because their namespace is not registered on this cluster.`,
	)
	PersistenceHealthSignalMetricsEnabled = NewGlobalBoolSetting(
		"system.persistenceHealthSignalMetricsEnabled",
		true,
		`PersistenceHealthSignalMetricsEnabled determines whether persistence shard RPS metrics are emitted`,
	)
	HistoryHealthSignalMetricsEnabled = NewGlobalBoolSetting(
		"system.historyHealthSignalMetricsEnabled",
		true,
		`HistoryHealthSignalMetricsEnabled determines whether history service RPC metrics are emitted`,
	)
	HistoryHealthSignalLatencyWindowCount = NewGlobalIntSetting(
		"system.historyHealthSignalLatencyWindowCount",
		10,
		`historyHealthSignalLatencyWindowCount is the number of signal windows to compute latencies over`,
	)
	HistoryHealthSignalLatencyWindowSize = NewGlobalDurationSetting(
		"system.historyHealthSignalLatencyWindowSize",
		5*time.Second,
		`historyHealthSignalLatencyWindowSize is the time window size in seconds for aggregating latencies`,
	)
	HistoryHealthSignalPercentileLatencySettings = NewGlobalTypedSetting(
		"system.historyHealthSignalPercentileLatencySettings",
		LatencyHealthChecksPerPercentile{},
		"historyHealthSignalPercentileLatencySettings controls what latency health checks are enabled and enforced for the history system",
	)
	HealthCheckHistoryGRPCSettings = NewGlobalTypedSetting(
		"system.healthCheckHistoryGRPCSettings",
		health.Settings{},
		"controls history gRPC latency and error-ratio health check thresholds: an overall bucket across all endpoints plus optional named endpoint groups; empty disables the group checks",
	)
	// TODO: This should be removed once percentiles are the default.
	HistoryHealthSignalUsePercentiles = NewGlobalBoolSetting(
		"system.historyHealthSignalUsePercentiles",
		false,
		`historyHealthSignalUsePercentiles controls whether we use the p99 latency for health checking instead of the mean latency`,
	)
	PersistenceHealthSignalAggregationEnabled = NewGlobalBoolSetting(
		"system.persistenceHealthSignalAggregationEnabled",
		true,
		`PersistenceHealthSignalAggregationEnabled determines whether persistence latency and error averages are tracked`,
	)
	PersistenceHealthSignalPercentilesEnabled = NewGlobalBoolSetting(
		"system.persistenceHealthSignalPercentilesEnabled",
		false,
		`PersistenceHealthSignalPercentilesEnabled determines whether persistence latency is tracked using distribution objects`,
	)
	PersistenceHealthSignalLatencyWindowCount = NewGlobalIntSetting(
		"system.persistenceHealthSignalLatencyWindowCount",
		10,
		`PersistenceHealthSignalLatencyWindowCount is the number of signal windows to compute latencies over`,
	)
	PersistenceHealthSignalLatencyWindowSize = NewGlobalDurationSetting(
		"system.persistenceHealthSignalLatencyWindowSize",
		5*time.Second,
		`PersistenceHealthSignalLatencyWindowSize is the time window size in seconds for aggregating latencies`,
	)
	PersistenceHealthSignalPercentileLatencySettings = NewGlobalTypedSetting(
		"system.persistenceHealthSignalPercentileLatencySettings",
		LatencyHealthChecksPerPercentile{},
		"persistenceHealthSignalPercentileLatencySettings controls what latency health checks are enabled and enforced for the persistence system",
	)
	PersistenceHealthSignalWindowSize = NewGlobalDurationSetting(
		"system.persistenceHealthSignalWindowSize",
		10*time.Second,
		`PersistenceHealthSignalWindowSize is the time window size in seconds for aggregating persistence signals`,
	)
	PersistenceHealthSignalBufferSize = NewGlobalIntSetting(
		"system.persistenceHealthSignalBufferSize",
		5000,
		`PersistenceHealthSignalBufferSize is the maximum number of persistence signals to buffer in memory per signal key`,
	)
	OperatorRPSRatio = NewGlobalFloatSetting(
		"system.operatorRPSRatio",
		0.2,
		`OperatorRPSRatio is the percentage of the rate limit provided to priority rate limiters that should be used for
operator API calls (highest priority). Should be >0.0 and <= 1.0 (defaults to 20% if not specified)`,
	)
	// TODO: The following 2 configs should be removed once server keepalive and client keepalive are enabled by default
	EnableInternodeServerKeepAlive = NewGlobalBoolSetting(
		"system.enableInternodeServerKeepAlive",
		false,
		`enableInternodeServerKeepAlive is the config to enable keep alive for inter-node connections on server side.`,
	)
	EnableInternodeClientKeepAlive = NewGlobalBoolSetting(
		"system.enableInternodeClientKeepAlive",
		false,
		`enableInternodeClientKeepAlive is the config to enable keep alive for inter-node connections on client side.`,
	)
	RemoteFrontendGRPCConnectionPoolSize = NewGlobalIntSetting(
		"system.remoteFrontendGRPCConnectionPoolSize",
		1,
		`RemoteFrontendGRPCConnectionPoolSize is the number of gRPC client connections each process opens to a
remote cluster's frontend for forwarded calls. gRPC opens one HTTP/2 connection per resolved address and
multiplexes every call onto it, so a remote endpoint behind a load balancer with few IPs gets few
connections; a pool of N gives N connections per resolved address. Values below 2 use a single shared
connection. Read at startup, so a change takes effect after a restart.`,
	)

	PersistenceQPSBurstRatio = NewGlobalFloatSetting(
		"system.persistenceQPSBurstRatio",
		1.0,
		`PersistenceQPSBurstRatio is the burst ratio for persistence QPS. This flag controls the burst ratio for all services.`,
	)

	EnableDataLossMetrics = NewGlobalBoolSetting(
		"system.enableDataLossMetrics",
		false,
		`EnableDataLossMetrics determines whether dataloss metrics are emitted when dataloss errors are encountered`,
	)

	// deadlock detector

	DeadlockDumpGoroutines = NewGlobalBoolSetting(
		"system.deadlock.DumpGoroutines",
		true,
		`Whether the deadlock detector should dump goroutines`,
	)
	DeadlockFailHealthCheck = NewGlobalBoolSetting(
		"system.deadlock.FailHealthCheck",
		false,
		`Whether the deadlock detector should cause the grpc server to fail health checks`,
	)
	DeadlockAbortProcess = NewGlobalBoolSetting(
		"system.deadlock.AbortProcess",
		false,
		`Whether the deadlock detector should abort the process`,
	)
	DeadlockInterval = NewGlobalDurationSetting(
		"system.deadlock.Interval",
		60*time.Second,
		`How often the detector checks each root.`,
	)
	DeadlockMaxWorkersPerRoot = NewGlobalIntSetting(
		"system.deadlock.MaxWorkersPerRoot",
		10,
		`How many extra goroutines can be created per root.`,
	)

	NumConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute = NewNamespaceIntSetting(
		"system.numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute",
		5,
		`NumConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute is the number of consecutive workflow task problems to trigger the TemporalReportedProblems search attribute.
Setting this to 0 prevents the search attribute from being set when a problem is detected, and unset when the problem is resolved.`,
	)

	PollWaitForNamespaceRateLimitToken = NewNamespaceBoolSetting(
		"system.pollWaitForNamespaceRateLimitToken",
		false,
		`PollWaitForNamespaceRateLimitToken controls whether poll requests wait for
a namespace RPS rate limit token to become available instead of immediately rejecting
with ResourceExhausted. When enabled, poll requests block until a token is available
or the request context deadline is reached. The concurrent request rate limiter fires
before this limiter and will still reject requests that exceed the concurrent limit.`,
	)

	// keys for size limit

	BlobSizeLimitError = NewNamespaceIntSetting(
		"limit.blobSize.error",
		2*1024*1024,
		`BlobSizeLimitError is the per event blob size limit`,
	)
	BlobSizeLimitWarn = NewNamespaceIntSetting(
		"limit.blobSize.warn",
		512*1024,
		`BlobSizeLimitWarn is the per event blob size limit for warning`,
	)
	MemoSizeLimitError = NewNamespaceIntSetting(
		"limit.memoSize.error",
		2*1024*1024,
		`MemoSizeLimitError is the per event memo size limit`,
	)
	MemoSizeLimitWarn = NewNamespaceIntSetting(
		"limit.memoSize.warn",
		2*1024,
		`MemoSizeLimitWarn is the per event memo size limit for warning`,
	)
	NumPendingChildExecutionsLimitError = NewNamespaceIntSetting(
		"limit.numPendingChildExecutions.error",
		2000,
		`NumPendingChildExecutionsLimitError is the maximum number of pending child workflows a workflow can have before
StartChildWorkflowExecution commands will fail.`,
	)
	NumPendingActivitiesLimitError = NewNamespaceIntSetting(
		"limit.numPendingActivities.error",
		2000,
		`NumPendingActivitiesLimitError is the maximum number of pending activities a workflow can have before
ScheduleActivityTask will fail.`,
	)
	NumPendingSignalsLimitError = NewNamespaceIntSetting(
		"limit.numPendingSignals.error",
		2000,
		`NumPendingSignalsLimitError is the maximum number of pending signals a workflow can have before
SignalExternalWorkflowExecution commands from this workflow will fail.`,
	)
	NumPendingCancelRequestsLimitError = NewNamespaceIntSetting(
		"limit.numPendingCancelRequests.error",
		2000,
		`NumPendingCancelRequestsLimitError is the maximum number of pending requests to cancel other workflows a workflow can have before
RequestCancelExternalWorkflowExecution commands will fail.`,
	)
	HistorySizeLimitError = NewNamespaceIntSetting(
		"limit.historySize.error",
		50*1024*1024,
		`HistorySizeLimitError is the per workflow execution history size limit`,
	)
	HistorySizeLimitWarn = NewNamespaceIntSetting(
		"limit.historySize.warn",
		10*1024*1024,
		`HistorySizeLimitWarn is the per workflow execution history size limit for warning`,
	)
	HistorySizeSuggestContinueAsNew = NewNamespaceIntSetting(
		"limit.historySize.suggestContinueAsNew",
		4*1024*1024,
		`HistorySizeSuggestContinueAsNew is the workflow execution history size limit to suggest
continue-as-new (in workflow task started event)`,
	)
	HistoryCountLimitError = NewNamespaceIntSetting(
		"limit.historyCount.error",
		50*1024,
		`HistoryCountLimitError is the per workflow execution history event count limit`,
	)
	HistoryCountLimitWarn = NewNamespaceIntSetting(
		"limit.historyCount.warn",
		10*1024,
		`HistoryCountLimitWarn is the per workflow execution history event count limit for warning`,
	)
	MutableStateActivityFailureSizeLimitError = NewNamespaceIntSetting(
		"limit.mutableStateActivityFailureSize.error",
		4*1024,
		`MutableStateActivityFailureSizeLimitError is the per activity failure size limit for workflow mutable state.
If exceeded, failure will be truncated before being stored in mutable state.`,
	)
	MutableStateActivityFailureSizeLimitWarn = NewNamespaceIntSetting(
		"limit.mutableStateActivityFailureSize.warn",
		2*1024,
		`MutableStateActivityFailureSizeLimitWarn is the per activity failure size warning limit for workflow mutable state`,
	)
	MutableStateActivityFailureTotalSizeLimitError = NewNamespaceIntSetting(
		"limit.mutableStateActivityFailureTotalSize.error",
		4*1024*1024,
		`MutableStateActivityFailureTotalSizeLimitError is the limit on the total size of the last failures
retained across all of a workflow's pending activities. Once the total is exceeded, newly recorded activity
failures will be truncated. Set to 0 for no limit.`,
	)
	MutableStateActivityFailureTotalSizeLimitWarn = NewNamespaceIntSetting(
		"limit.mutableStateActivityFailureTotalSize.warn",
		2*1024*1024,
		`MutableStateActivityFailureTotalSizeLimitWarn is the warning limit on the total size of the last
failures retained across all of a workflow's pending activities. Controls what is logged without changing what is stored.
Set to 0 for no limit.`,
	)
	MutableStateSizeLimitError = NewGlobalIntSetting(
		"limit.mutableStateSize.error",
		8*1024*1024,
		`MutableStateSizeLimitError is the per workflow execution mutable state size limit in bytes`,
	)
	MutableStateSizeLimitWarn = NewGlobalIntSetting(
		"limit.mutableStateSize.warn",
		1*1024*1024,
		`MutableStateSizeLimitWarn is the per workflow execution mutable state size limit in bytes for warning`,
	)
	MutableStateTombstoneCountLimit = NewGlobalIntSetting(
		"limit.mutableStateTombstoneCountLimit",
		16,
		`MutableStateTombstoneCountLimit is the maximum number of deleted sub state machines tracked in mutable state.`,
	)
	HistoryCountSuggestContinueAsNew = NewNamespaceIntSetting(
		"limit.historyCount.suggestContinueAsNew",
		4*1024,
		`HistoryCountSuggestContinueAsNew is the workflow execution history event count limit to
suggest continue-as-new (in workflow task started event)`,
	)
	HistoryMaxPageSize = NewNamespaceIntSetting(
		"limit.historyMaxPageSize",
		primitives.GetHistoryMaxPageSize,
		`HistoryMaxPageSize is default max size for GetWorkflowExecutionHistory in one page`,
	)
	MaxIDLengthLimit = NewGlobalIntSetting(
		"limit.maxIDLength",
		1000,
		`MaxIDLengthLimit is the length limit for various IDs, including: Namespace, TaskQueue, WorkflowID, ActivityID, TimerID,
WorkflowType, ActivityType, SignalName, MarkerName, ErrorReason/FailureReason/CancelCause, Identity, RequestID`,
	)
	WorkerBuildIdSizeLimit = NewGlobalIntSetting(
		"limit.workerBuildIdSize",
		255,
		`WorkerBuildIdSizeLimit is the byte length limit for a worker build id as used in the rpc methods for updating
the version sets for a task queue.
Do not set this to a value higher than 255 for clusters using SQL based persistence due to predefined VARCHAR
column width.`,
	)
	VersionCompatibleSetLimitPerQueue = NewNamespaceIntSetting(
		"limit.versionCompatibleSetLimitPerQueue",
		10,
		`VersionCompatibleSetLimitPerQueue is the max number of compatible sets allowed in the versioning data for a task
queue. Update requests which would cause the versioning data to exceed this number will fail with a
FailedPrecondition error.`,
	)
	VersionBuildIdLimitPerQueue = NewNamespaceIntSetting(
		"limit.versionBuildIdLimitPerQueue",
		100,
		`VersionBuildIdLimitPerQueue is the max number of build IDs allowed to be defined in the versioning data for a
task queue. Update requests which would cause the versioning data to exceed this number will fail with a
FailedPrecondition error.`,
	)
	AssignmentRuleLimitPerQueue = NewNamespaceIntSetting(
		"limit.wv.AssignmentRuleLimitPerQueue",
		100,
		`AssignmentRuleLimitPerQueue is the max number of Build ID assignment rules allowed to be defined in the
versioning data for a task queue. Update requests which would cause the versioning data to exceed this number
will fail with a FailedPrecondition error.`,
	)
	RedirectRuleLimitPerQueue = NewNamespaceIntSetting(
		"limit.wv.RedirectRuleLimitPerQueue",
		500,
		`RedirectRuleLimitPerQueue is the max number of compatible redirect rules allowed to be defined
in the versioning data for a task queue. Update requests which would cause the versioning data to exceed this
number will fail with a FailedPrecondition error.`,
	)
	RedirectRuleMaxUpstreamBuildIDsPerQueue = NewNamespaceIntSetting(
		"limit.wv.RedirectRuleMaxUpstreamBuildIDsPerQueue",
		50,
		`RedirectRuleMaxUpstreamBuildIDsPerQueue is the max number of compatible redirect rules allowed to be connected
in one chain in the versioning data for a task queue. Update requests which would cause the versioning data
to exceed this number will fail with a FailedPrecondition error.`,
	)
	MatchingDeletedRuleRetentionTime = NewNamespaceDurationSetting(
		"matching.wv.DeletedRuleRetentionTime",
		14*24*time.Hour,
		`MatchingDeletedRuleRetentionTime is the length of time that deleted Version Assignment Rules and
Deleted Redirect Rules will be kept in the DB (with DeleteTimestamp). After this time, the tombstones are deleted at the next time update of versioning data for the task queue.`,
	)
	PollerHistoryTTL = NewNamespaceDurationSetting(
		"matching.PollerHistoryTTL",
		5*time.Minute,
		`PollerHistoryTTL is the time to live for poller histories in the pollerHistory cache of a physical task queue. Poller histories are fetched when
		requiring a list of pollers that polled a given task queue.`,
	)
	ReachabilityBuildIdVisibilityGracePeriod = NewNamespaceDurationSetting(
		"matching.wv.ReachabilityBuildIdVisibilityGracePeriod",
		3*time.Minute,
		`ReachabilityBuildIdVisibilityGracePeriod is the time period for which deleted versioning rules are still considered active
to account for the delay in updating the build id field in visibility. Not yet supported for GetDeploymentReachability. We recommend waiting
at least 2 minutes between changing the current deployment and calling GetDeployment, so that newly started workflow executions using the
recently-current deployment can arrive in visibility.`,
	)
	VersionDrainageStatusVisibilityGracePeriod = NewNamespaceDurationSetting(
		"matching.wv.VersionDrainageStatusVisibilityGracePeriod",
		3*time.Minute,
		`VersionDrainageStatusVisibilityGracePeriod is the time period for which non-current / non-ramping worker deployment versions
are still considered active to account for the delay in updating the build id field in visibility.`,
	)
	VersionDrainageStatusRefreshInterval = NewNamespaceDurationSetting(
		"matching.wv.VersionDrainageStatusRefreshInterval",
		3*time.Minute,
		`VersionDrainageStatusRefreshInterval is the interval at which each draining deployment version refreshes its
Drainage Status by querying visibility for open pinned workflows using that version.`,
	)
	ReachabilityTaskQueueScanLimit = NewGlobalIntSetting(
		"limit.reachabilityTaskQueueScan",
		20,
		`ReachabilityTaskQueueScanLimit limits the number of task queues to scan when responding to a
GetWorkerTaskReachability query.`,
	)
	ReachabilityQueryBuildIdLimit = NewGlobalIntSetting(
		"limit.reachabilityQueryBuildIds",
		5,
		`ReachabilityQueryBuildIdLimit limits the number of build ids that can be requested in a single call to the
DescribeTaskQueue API with ReportTaskQueueReachability==true, or to the GetWorkerTaskReachability API.`,
	)
	ReachabilityCacheOpenWFsTTL = NewGlobalDurationSetting(
		"matching.wv.reachabilityCacheOpenWFsTTL",
		time.Minute,
		`ReachabilityCacheOpenWFsTTL is the TTL for the reachability open workflows cache.`,
	)
	ReachabilityCacheClosedWFsTTL = NewGlobalDurationSetting(
		"matching.wv.reachabilityCacheClosedWFsTTL",
		10*time.Minute,
		`ReachabilityCacheClosedWFsTTL is the TTL for the reachability closed workflows cache.`,
	)
	ReachabilityQuerySetDurationSinceDefault = NewGlobalDurationSetting(
		"frontend.reachabilityQuerySetDurationSinceDefault",
		5*time.Minute,
		`ReachabilityQuerySetDurationSinceDefault is the minimum period since a version set was demoted from being the
queue default before it is considered unreachable by new workflows.
This setting allows some propagation delay of versioning data for the reachability queries, which may happen for
the following reasons:
1. There are no workflows currently marked as open in the visibility store but a worker for the demoted version
is currently processing a task.
2. There are delays in the visibility task processor (which is asynchronous).
3. There's propagation delay of the versioning data between matching nodes.`,
	)
	TaskQueuesPerBuildIdLimit = NewNamespaceIntSetting(
		"limit.taskQueuesPerBuildId",
		20,
		`TaskQueuesPerBuildIdLimit limits the number of task queue names that can be mapped to a single build id.`,
	)

	NexusEndpointNameMaxLength = NewGlobalIntSetting(
		"limit.endpointNameMaxLength",
		200,
		`NexusEndpointNameMaxLength is the maximum length of a Nexus endpoint name.`,
	)
	NexusEndpointExternalURLMaxLength = NewGlobalIntSetting(
		"limit.endpointExternalURLMaxLength",
		4*1024,
		`NexusEndpointExternalURLMaxLength is the maximum length of a Nexus endpoint external target URL.`,
	)
	NexusEndpointDescriptionMaxSize = NewNamespaceIntSetting(
		"limit.endpointDescriptionMaxSize",
		20000,
		`Maximum size of Nexus Endpoint description payload in bytes including data and metadata.`,
	)
	NexusEndpointListDefaultPageSize = NewGlobalIntSetting(
		"limit.endpointListDefaultPageSize",
		100,
		`NexusEndpointListDefaultPageSize is the default page size for listing Nexus endpoints.`,
	)
	NexusEndpointListMaxPageSize = NewGlobalIntSetting(
		"limit.endpointListMaxPageSize",
		1000,
		`NexusEndpointListMaxPageSize is the maximum page size for listing Nexus endpoints.`,
	)

	RemovableBuildIdDurationSinceDefault = NewGlobalDurationSetting(
		"worker.removableBuildIdDurationSinceDefault",
		time.Hour,
		`RemovableBuildIdDurationSinceDefault is the minimum duration since a build id was last default in its containing
set for it to be considered for removal, used by the build id scavenger.
This setting allows some propagation delay of versioning data, which may happen for the following reasons:
1. There are no workflows currently marked as open in the visibility store but a worker for the demoted version
is currently processing a task.
2. There are delays in the visibility task processor (which is asynchronous).
3. There's propagation delay of the versioning data between matching nodes.`,
	)
	BuildIdScavengerVisibilityRPS = NewGlobalFloatSetting(
		"worker.buildIdScavengerVisibilityRPS",
		1.0,
		`BuildIdScavengerVisibilityRPS is the rate limit for visibility calls from the build id scavenger`,
	)

	ScheduleInvariantsScannerOptions = NewGlobalTypedSetting(
		"worker.scheduleInvariantsScannerOptions",
		DefaultScheduleInvariantsScannerParams,
		`ScheduleInvariantsScannerOptions configures the schedule-invariants scanners.
Fields: OverdueNextActionTimeEnabled, StuckOpenEnabled, UnknownStateEnabled (per-invariant
toggles, all default false), OverdueNextActionTimeTolerance, OverdueNextActionTimeMaxChecksPerNamespace,
VisibilityRPS, ScanInterval, and StuckOpenIdleTimeBufferMultiplier. See
ScheduleInvariantsScannerParams comments for details.`,
	)

	// keys for frontend
	FrontendAllowedExperiments = NewNamespaceTypedSetting(
		"frontend.allowedExperiments",
		[]string(nil),
		`FrontendAllowedExperiments is a list of experiment names that can be enabled via the temporal-experiment header for a specific namespace.`,
	)
	FrontendDisabledScheduleValidations = NewNamespaceTypedSetting(
		"frontend.disabledScheduleValidations",
		[]string(nil),
		`FrontendDisabledScheduleValidations is a list of schedule validation names that should log and continue instead of rejecting the request for a specific namespace. Valid values: versioning-override, scheduler-duration, scheduler-overlap-policy, scheduler-timestamp, scheduler-remaining-actions, scheduler-exclude-calendar. Disabling scheduler-exclude-calendar re-exposes frontend compile of unbounded exclude ranges.`,
	)
	FrontendHTTPAllowedHosts = NewGlobalTypedSettingWithConverter(
		"frontend.httpAllowedHosts",
		ConvertWildcardStringListToRegexp,
		MatchAnythingRE,
		`HTTP API Requests with a "Host" header matching the allowed hosts will be processed, otherwise rejected.
Wildcards (*) are expanded to allow any substring. By default any Host header is allowed.
Concrete type should be list of strings.`,
	)
	FrontendPersistenceMaxQPS = NewGlobalIntSetting(
		"frontend.persistenceMaxQPS",
		2000,
		`FrontendPersistenceMaxQPS is the max qps frontend host can query DB`,
	)
	FrontendPersistenceGlobalMaxQPS = NewGlobalIntSetting(
		"frontend.persistenceGlobalMaxQPS",
		0,
		`FrontendPersistenceGlobalMaxQPS is the max qps frontend cluster can query DB`,
	)
	FrontendPersistenceNamespaceMaxQPS = NewNamespaceIntSetting(
		"frontend.persistenceNamespaceMaxQPS",
		0,
		`FrontendPersistenceNamespaceMaxQPS is the max qps each namespace on frontend host can query DB`,
	)
	FrontendPersistenceGlobalNamespaceMaxQPS = NewNamespaceIntSetting(
		"frontend.persistenceGlobalNamespaceMaxQPS",
		0,
		`FrontendPersistenceGlobalNamespaceMaxQPS is the max qps each namespace in frontend cluster can query DB`,
	)
	FrontendPersistenceDynamicRateLimitingParams = NewGlobalTypedSetting(
		"frontend.persistenceDynamicRateLimitingParams",
		DefaultDynamicRateLimitingParams,
		`FrontendPersistenceDynamicRateLimitingParams is a struct that contains all adjustable dynamic rate limiting params.
Fields: Enabled, RefreshInterval, LatencyThreshold, ErrorThreshold, RateBackoffStepSize, RateIncreaseStepSize, RateMultiMin, RateMultiMax.
See DynamicRateLimitingParams comments for more details.`,
	)
	FrontendVisibilityMaxPageSize = NewNamespaceIntSetting(
		"frontend.visibilityMaxPageSize",
		1000,
		`FrontendVisibilityMaxPageSize is default max size for ListWorkflowExecutions in one page`,
	)
	FrontendHistoryMaxPageSize = NewNamespaceIntSetting(
		"frontend.historyMaxPageSize",
		primitives.GetHistoryMaxPageSize,
		`FrontendHistoryMaxPageSize is default max size for GetWorkflowExecutionHistory in one page`,
	)
	FrontendRPS = NewGlobalIntSetting(
		"frontend.rps",
		2400,
		`FrontendRPS is workflow rate limit per second per-instance`,
	)
	FrontendGlobalRPS = NewGlobalIntSetting(
		"frontend.globalRPS",
		0,
		`FrontendGlobalRPS is workflow rate limit per second for the whole cluster`,
	)
	FrontendNamespaceReplicationInducingAPIsRPS = NewGlobalIntSetting(
		"frontend.rps.namespaceReplicationInducingAPIs",
		20,
		`FrontendNamespaceReplicationInducingAPIsRPS limits the per second request rate for namespace replication inducing
APIs (e.g. RegisterNamespace, UpdateNamespace, UpdateWorkerBuildIdCompatibility).
This config is EXPERIMENTAL and may be changed or removed in a later release.`,
	)
	FrontendMaxNamespaceRPSPerInstance = NewNamespaceIntSetting(
		"frontend.namespaceRPS",
		2400,
		`FrontendMaxNamespaceRPSPerInstance is workflow namespace rate limit per second`,
	)
	FrontendMaxNamespaceBurstRatioPerInstance = NewNamespaceFloatSetting(
		"frontend.namespaceBurstRatio",
		2,
		`FrontendMaxNamespaceBurstRatioPerInstance is workflow namespace burst limit as a ratio of namespace RPS. The RPS
used here will be the effective RPS from global and per-instance limits. The value must be 1 or higher.`,
	)
	FrontendResourceExhaustedRetryDelayFloor = NewNamespaceDurationSetting(
		"frontend.resourceExhaustedRetryDelayFloor",
		0,
		`Minimum retry delay duration on ResourceExhausted errors from the frontend namespace RPS and
concurrency limiters. 0 disables the feature.`,
	)
	FrontendGlobalWorkerDeploymentReadRPS = NewNamespaceIntSetting(
		"frontend.globalNamespaceWorkerDeploymentReadRPS",
		50,
		`FrontendGlobalWorkerDeploymentReadRPS is the global, per-namespace rate limit for Worker Deployment Read APIs (DescribeWorkerDeployment, DescribeWorkerDeploymentVersion). The limit is evenly distributed among available frontend service instances.`,
	)
	FrontendGlobalWorkerDeploymentReadBurstRatio = NewNamespaceFloatSetting(
		"frontend.globalNamespaceWorkerDeploymentReadBurstRatio",
		10,
		`FrontendGlobalWorkerDeploymentReadBurstRatio is the burst limit for Worker Deployment Read APIs (DescribeWorkerDeployment, DescribeWorkerDeploymentVersion) as a ratio of FrontendGlobalWorkerDeploymentReadRPS. The RPS used here is the effective per-instance RPS after distributing the global limit among available frontend service instances. The value must be 1 or higher.`,
	)
	FrontendMaxConcurrentLongRunningRequestsPerInstance = NewNamespaceIntSetting(
		"frontend.namespaceCount",
		1200,
		`FrontendMaxConcurrentLongRunningRequestsPerInstance limits concurrent long-running requests per-instance,
per-API. Example requests include long-poll requests, and 'Query' requests (which need to wait for WFTs). The
limit is applied individually to each API method. This value is ignored if
FrontendGlobalMaxConcurrentLongRunningRequests is greater than zero. Warning: setting this to zero will cause all
long-running requests to fail. The name 'frontend.namespaceCount' is kept for backwards compatibility with
existing deployments even though it is a bit of a misnomer. This does not limit the number of namespaces; it is a
per-_namespace_ limit on the _count_ of long-running requests. Requests are only throttled when the limit is
exceeded, not when it is only reached.`,
	)
	FrontendGlobalMaxConcurrentLongRunningRequests = NewNamespaceIntSetting(
		"frontend.globalNamespaceCount",
		0,
		`FrontendGlobalMaxConcurrentLongRunningRequests limits concurrent long-running requests across all frontend
instances in the cluster, for a given namespace, per-API method. If this is set to 0 (the default), then it is
ignored. The name 'frontend.globalNamespaceCount' is kept for consistency with the per-instance limit name,
'frontend.namespaceCount'.`,
	)
	FrontendInternalPerNSMaxConcurrentLongRunningRequestsPerInstance = NewNamespaceIntSetting(
		"frontend.internalPerNSNamespaceCount",
		1200,
		`FrontendInternalPerNSMaxConcurrentLongRunningRequestsPerInstance limits concurrent PollWorkflowTaskQueue,
PollActivityTaskQueue, and PollNexusTaskQueue requests whose task queue is an internal per-namespace queue
(temporal-sys-per-ns-* and temporal-sys-worker-controller-per-ns-tq). The limit is per frontend instance, per
namespace, per API method, and is independent of frontend.namespaceCount. Sticky workflow polls are classified by
TaskQueue.NormalName. This value is ignored if FrontendGlobalInternalPerNSMaxConcurrentLongRunningRequests is
greater than zero. Warning: setting this to zero rejects all such polls. Requests are only throttled when the
limit is exceeded, not when it is only reached.`,
	)
	FrontendGlobalInternalPerNSMaxConcurrentLongRunningRequests = NewNamespaceIntSetting(
		"frontend.globalInternalPerNSNamespaceCount",
		0,
		`FrontendGlobalInternalPerNSMaxConcurrentLongRunningRequests limits concurrent internal per-namespace task-queue
polls across all frontend instances in the cluster, for a given namespace, per API method. If this is set to 0
(the default), then it is ignored and frontend.internalPerNSNamespaceCount is used.`,
	)
	FrontendMaxNamespaceVisibilityRPSPerInstance = NewNamespaceIntSetting(
		"frontend.namespaceRPS.visibility",
		10,
		`FrontendMaxNamespaceVisibilityRPSPerInstance is namespace rate limit per second for visibility APIs.
This config is EXPERIMENTAL and may be changed or removed in a later release.`,
	)
	FrontendMaxNamespaceNamespaceReplicationInducingAPIsRPSPerInstance = NewNamespaceIntSetting(
		"frontend.namespaceRPS.namespaceReplicationInducingAPIs",
		1,
		`FrontendMaxNamespaceNamespaceReplicationInducingAPIsRPSPerInstance is a per host/per namespace RPS limit for
namespace replication inducing APIs (e.g. RegisterNamespace, UpdateNamespace, UpdateWorkerBuildIdCompatibility).
This config is EXPERIMENTAL and may be changed or removed in a later release.`,
	)
	FrontendMaxNamespaceVisibilityBurstRatioPerInstance = NewNamespaceFloatSetting(
		"frontend.namespaceBurstRatio.visibility",
		1,
		`FrontendMaxNamespaceVisibilityBurstRatioPerInstance is namespace burst limit for visibility APIs as a ratio of
namespace visibility RPS. The RPS used here will be the effective RPS from global and per-instance limits. This
config is EXPERIMENTAL and may be changed or removed in a later release. The value must be 1 or higher.`,
	)
	FrontendMaxNamespaceNamespaceReplicationInducingAPIsBurstRatioPerInstance = NewNamespaceFloatSetting(
		"frontend.namespaceBurstRatio.namespaceReplicationInducingAPIs",
		10,
		`FrontendMaxNamespaceNamespaceReplicationInducingAPIsBurstRatioPerInstance is a per host/per namespace burst limit for
namespace replication inducing APIs (e.g. RegisterNamespace, UpdateNamespace, UpdateWorkerBuildIdCompatibility)
as a ratio of namespace ReplicationInducingAPIs RPS. The RPS used here will be the effective RPS from global and
per-instance limits. This config is EXPERIMENTAL and may be changed or removed in a later release. The value must
be 1 or higher.`,
	)
	FrontendGlobalNamespaceRPS = NewNamespaceIntSetting(
		"frontend.globalNamespaceRPS",
		0,
		`FrontendGlobalNamespaceRPS is namespace rate limit per second for the whole cluster.
The limit is evenly distributed among available frontend service instances.
If this is set, it overwrites per instance limit "frontend.namespaceRPS".`,
	)
	InternalFrontendGlobalNamespaceRPS = NewNamespaceIntSetting(
		"internal-frontend.globalNamespaceRPS",
		0,
		`InternalFrontendGlobalNamespaceRPS is workflow namespace rate limit per second across
all internal-frontends.`,
	)
	FrontendGlobalNamespaceVisibilityRPS = NewNamespaceIntSetting(
		"frontend.globalNamespaceRPS.visibility",
		0,
		`FrontendGlobalNamespaceVisibilityRPS is workflow namespace rate limit per second for the whole cluster for visibility API.
The limit is evenly distributed among available frontend service instances.
If this is set, it overwrites per instance limit "frontend.namespaceRPS.visibility".
This config is EXPERIMENTAL and may be changed or removed in a later release.`,
	)
	FrontendGlobalNamespaceNamespaceReplicationInducingAPIsRPS = NewNamespaceIntSetting(
		"frontend.globalNamespaceRPS.namespaceReplicationInducingAPIs",
		10,
		`FrontendGlobalNamespaceNamespaceReplicationInducingAPIsRPS is a cluster global, per namespace RPS limit for
namespace replication inducing APIs (e.g. RegisterNamespace, UpdateNamespace, UpdateWorkerBuildIdCompatibility).
The limit is evenly distributed among available frontend service instances.
If this is set, it overwrites the per instance limit configured with
"frontend.namespaceRPS.namespaceReplicationInducingAPIs".
This config is EXPERIMENTAL and may be changed or removed in a later release.`,
	)
	InternalFrontendGlobalNamespaceVisibilityRPS = NewNamespaceIntSetting(
		"internal-frontend.globalNamespaceRPS.visibility",
		0,
		`InternalFrontendGlobalNamespaceVisibilityRPS is workflow namespace rate limit per second
across all internal-frontends.
This config is EXPERIMENTAL and may be changed or removed in a later release.`,
	)
	FrontendThrottledLogRPS = NewGlobalIntSetting(
		"frontend.throttledLogRPS",
		20,
		`FrontendThrottledLogRPS is the rate limit on number of log messages emitted per second for throttled logger`,
	)
	FrontendShutdownDrainDuration = NewGlobalDurationSetting(
		"frontend.shutdownDrainDuration",
		0*time.Second,
		`FrontendShutdownDrainDuration is the duration of traffic drain during shutdown`,
	)
	FrontendShutdownFailHealthCheckDuration = NewGlobalDurationSetting(
		"frontend.shutdownFailHealthCheckDuration",
		0*time.Second,
		`FrontendShutdownFailHealthCheckDuration is the duration of shutdown failure detection`,
	)
	FrontendPeerHealthCheckEnabled = NewGlobalBoolSetting(
		"frontend.peerHealthCheckEnabled",
		false,
		`FrontendPeerHealthCheckEnabled enables the frontend peer health checker, which probes History and Matching hosts`,
	)
	FrontendPeerHealthCheckSettings = NewGlobalTypedSetting(
		"frontend.peerHealthCheckSettings",
		DefaultPeerHealthCheckSettings,
		`FrontendPeerHealthCheckSettings tunes the frontend peer health checker. Unset fields keep their defaults.
See PeerHealthCheckSettings comments for details.`,
	)
	FrontendMaxBadBinaries = NewNamespaceIntSetting(
		"frontend.maxBadBinaries",
		10,
		`FrontendMaxBadBinaries is the max number of bad binaries in namespace config`,
	)
	FrontendMaskInternalErrorDetails = NewNamespaceBoolSetting(
		"frontend.maskInternalErrorDetails",
		true,
		`MaskInternalOrUnknownErrors is whether to replace internal/unknown errors with default error`,
	)
	FrontendContextMetadataSetTrailer = NewGlobalBoolSetting(
		"frontend.contextMetadataSetTrailer",
		false,
		`FrontendContextMetadataSetTrailer controls whether frontend gRPC handlers emit context metadata in response trailers. This is read when constructing the frontend ContextMetadataInterceptor.`,
	)
	HistoryHostErrorPercentage = NewGlobalFloatSetting(
		"frontend.historyHostErrorPercentage",
		0.5,
		`HistoryHostErrorPercentage is the proportion of hosts that are unhealthy through observation external to the host and internal host health checks`,
	)
	SendRawWorkflowHistory = NewNamespaceBoolSetting(
		"frontend.sendRawWorkflowHistory",
		false,
		`SendRawWorkflowHistory is whether to enable raw history retrieving`,
	)
	EnableElasticsearchNamespaceSearchAttributeAliases = NewGlobalBoolSetting(
		"frontend.enableElasticsearchNamespaceSearchAttributeAliases",
		false,
		`EnableElasticsearchNamespaceSearchAttributeAliases makes AddSearchAttributes register custom search
attributes of an Elasticsearch visibility store as namespace aliases of pre-allocated fields (eg: Keyword01),
like SQL visibility stores, instead of adding them to the index mapping and cluster metadata. Namespace aliases
are replicated, so only enable it once every cluster sharing global namespaces with this one runs a version that
supports namespace aliases, and its history service has added the pre-allocated fields to the Elasticsearch index
mapping at startup.`,
	)
	SearchAttributesNumberOfKeysLimit = NewNamespaceIntSetting(
		"frontend.searchAttributesNumberOfKeysLimit",
		100,
		`SearchAttributesNumberOfKeysLimit is the limit of number of keys`,
	)
	SearchAttributesSizeOfValueLimit = NewNamespaceIntSetting(
		"frontend.searchAttributesSizeOfValueLimit",
		2*1024,
		`SearchAttributesSizeOfValueLimit is the size limit of each value`,
	)
	SearchAttributesTotalSizeLimit = NewNamespaceIntSetting(
		"frontend.searchAttributesTotalSizeLimit",
		40*1024,
		`SearchAttributesTotalSizeLimit is the size limit of the whole map`,
	)
	VisibilityArchivalQueryMaxPageSize = NewGlobalIntSetting(
		"frontend.visibilityArchivalQueryMaxPageSize",
		10000,
		`VisibilityArchivalQueryMaxPageSize is the maximum page size for a visibility archival query`,
	)
	EnableServerVersionCheck = NewGlobalBoolSetting(
		"frontend.enableServerVersionCheck",
		os.Getenv("TEMPORAL_VERSION_CHECK_DISABLED") == "",
		`EnableServerVersionCheck is a flag that controls whether or not periodic version checking is enabled`,
	)
	EnableTokenNamespaceEnforcement = NewGlobalBoolSetting(
		"frontend.enableTokenNamespaceEnforcement",
		true,
		`EnableTokenNamespaceEnforcement enables enforcement that namespace in completion token matches namespace of the request`,
	)
	DisableListVisibilityByFilter = NewNamespaceBoolSetting(
		"frontend.disableListVisibilityByFilter",
		false,
		`DisableListVisibilityByFilter is config to disable list open/close workflow using filter`,
	)
	ExposeAuthorizerErrors = NewGlobalBoolSetting(
		"frontend.exposeAuthorizerErrors",
		false,
		`ExposeAuthorizerErrors controls whether the frontend authorization interceptor will pass through errors returned by
the Authorizer component. If false, a generic PermissionDenied error without details will be returned. Default false.`,
	)
	EnablePrincipalHeader = NewNamespaceBoolSetting(
		"frontend.enablePrincipalHeader",
		true,
		`EnablePrincipalHeader controls whether the authorization interceptor sets the authenticated principal
identity as gRPC headers, which are propagated to internal services. Disabling it also disables
EnablePrincipalPropagation and EnableStandaloneActivityPrincipalPropagation.`,
	)
	EnablePrincipalPropagation = NewNamespaceBoolSetting(
		"frontend.enablePrincipalPropagation",
		false,
		`EnablePrincipalPropagation controls whether the authenticated principal identity is propagated to
workflow history, recorded on standalone Nexus operations, and propagated on outbound Nexus operation
invocations. Requires EnablePrincipalHeader.`,
	)
	EnableStandaloneActivityPrincipalPropagation = NewNamespaceBoolSetting(
		"frontend.enableStandaloneActivityPrincipalPropagation",
		true,
		`EnableStandaloneActivityPrincipalPropagation controls whether the authenticated principal identity is recorded
in standalone activity execution state. Requires EnablePrincipalHeader.`,
	)
	KeepAliveMinTime = NewGlobalDurationSetting(
		"frontend.keepAliveMinTime",
		10*time.Second,
		`KeepAliveMinTime is the minimum amount of time a client should wait before sending a keepalive ping.`,
	)
	KeepAlivePermitWithoutStream = NewGlobalBoolSetting(
		"frontend.keepAlivePermitWithoutStream",
		true,
		`KeepAlivePermitWithoutStream If true, server allows keepalive pings even when there are no active
streams(RPCs). If false, and client sends ping when there are no active
streams, server will send GOAWAY and close the connection.`,
	)
	KeepAliveMaxConnectionIdle = NewGlobalDurationSetting(
		"frontend.keepAliveMaxConnectionIdle",
		2*time.Minute,
		`KeepAliveMaxConnectionIdle is a duration for the amount of time after which an
idle connection would be closed by sending a GoAway. Idleness duration is
defined since the most recent time the number of outstanding RPCs became
zero or the connection establishment.`,
	)
	KeepAliveMaxConnectionAge = NewGlobalDurationSetting(
		"frontend.keepAliveMaxConnectionAge",
		5*time.Minute,
		`KeepAliveMaxConnectionAge is a duration for the maximum amount of time a
connection may exist before it will be closed by sending a GoAway. A
random jitter of +/-10% will be added to MaxConnectionAge to spread out
connection storms.`,
	)
	KeepAliveMaxConnectionAgeGrace = NewGlobalDurationSetting(
		"frontend.keepAliveMaxConnectionAgeGrace",
		70*time.Second,
		`KeepAliveMaxConnectionAgeGrace is an additive period after MaxConnectionAge after
which the connection will be forcibly closed.`,
	)
	KeepAliveTime = NewGlobalDurationSetting(
		"frontend.keepAliveTime",
		1*time.Minute,
		`KeepAliveTime After a duration of this time if the server doesn't see any activity it
pings the client to see if the transport is still alive.
If set below 1s, a minimum value of 1s will be used instead.`,
	)
	KeepAliveTimeout = NewGlobalDurationSetting(
		"frontend.keepAliveTimeout",
		10*time.Second,
		`KeepAliveTimeout After having pinged for keepalive check, the server waits for a duration
of Timeout and if no activity is seen even after that the connection is closed.`,
	)
	FrontendEnableSchedules = NewNamespaceBoolSetting(
		"frontend.enableSchedules",
		true,
		`FrontendEnableSchedules enables schedule-related RPCs in the frontend`,
	)
	FrontendStripV2ScheduleInfoMemo = NewNamespaceBoolSetting(
		"frontend.stripV2ScheduleInfoMemo",
		true,
		`FrontendStripV2ScheduleInfoMemo removes the V1-internal ScheduleInfo memo key from V2 (CHASM) schedule
entries in ListSchedules. V2 schedules migrated from V1 before the migration-side fix persisted that key in
their user memo. Kill switch only: disabling it re-exposes the key for those schedules, but also stops hiding a
user memo key literally named ScheduleInfo on V2 schedules from ListSchedules.`,
	)
	// [cleanup-wv-pre-release]
	EnableDeployments = NewNamespaceBoolSetting(
		"system.enableDeployments",
		false,
		`EnableDeployments enables deployments (deprecated versioning v3 pre-release) in all services,
including deployment-related RPCs in the frontend, deployment entity workflows in the worker,
and deployment interaction in matching and history.`,
	)
	EnableDeploymentVersions = NewNamespaceBoolSetting(
		"system.enableDeploymentVersions",
		true,
		`EnableDeploymentVersions enables deployment versions (versioning v3) in all services,
including deployment-related RPCs in the frontend, deployment version entity workflows in the worker,
and deployment interaction in matching and history.`,
	)
	UseRevisionNumberForWorkerVersioning = NewNamespaceBoolSetting(
		"system.useRevisionNumberForWorkerVersioning",
		true,
		`UseRevisionNumberForWorkerVersioning enables the use of revision number to resolve consistency problems that may arise during task dispatch time.`,
	)
	EnableSuggestCaNOnNewTargetVersion = NewNamespaceBoolSetting(
		"system.enableSuggestCaNOnNewTargetVersion",
		false,
		`EnableSuggestCaNOnNewTargetVersion lets Pinned workflows receive SuggestContinueAsNew when a new target version is available.`,
	)
	EnableSendTargetVersionChanged = NewNamespaceBoolSetting(
		"system.enableSendTargetVersionChanged",
		true,
		`EnableSendTargetVersionChanged lets Pinned workflows receive TargetWorkerDeploymentVersionChanged=true when a new target version is available for that workflow.`,
	)
	AllowDeleteNamespaceIfNexusEndpointTarget = NewGlobalBoolSetting(
		"frontend.allowDeleteNamespaceIfNexusEndpointTarget",
		false,
		`If set to true (default is false), namespaces that are Nexus endpoint targets will be prevented from being deleted.`,
	)
	EnableNamespaceSoftDelete = NewGlobalBoolSetting(
		"frontend.enableNamespaceSoftDelete",
		false,
		`EnableNamespaceSoftDelete enables the SoftDeleteNamespace API. History discards the tasks of a
soft-deleted namespace, and only RestoreNamespace regenerates them, so keep this off until restore
is available.`,
	)

	RefreshNexusEndpointsLongPollTimeout = NewGlobalDurationSetting(
		"system.refreshNexusEndpointsLongPollTimeout",
		5*time.Minute,
		`RefreshNexusEndpointsLongPollTimeout is the maximum duration of background long poll requests to update Nexus endpoints.`,
	)
	RefreshNexusEndpointsMinWait = NewGlobalDurationSetting(
		"system.refreshNexusEndpointsMinWait",
		1*time.Second,
		`RefreshNexusEndpointsMinWait is the minimum wait time between background long poll requests to update Nexus endpoints.`,
	)
	ForceNexusEndpointRefreshOnRead = NewGlobalBoolSetting(
		"system.forceNexusEndpointRefreshOnRead",
		false,
		`ForceNexusEndpointRefreshOnRead forces the Nexus endpoint registry to refresh from matching service on read.
This effectively bypasses the cache so that endpoint writes are visible to readers immediately, instead of after the
next background long-poll refresh. This should not be turned on in production, as it would introduce scalability
and reliability problems.`,
	)
	NexusReadThroughCacheSize = NewGlobalIntSetting(
		"system.nexusReadThroughCacheSize",
		100,
		`The size of the Nexus endpoint registry's readthrough LRU cache - the cache is a secondary cache and is only
used when the first cache layer has a miss. Requires server restart for change to be applied.`,
	)
	NexusReadThroughCacheTTL = NewGlobalDurationSetting(
		"system.nexusReadThroughCacheTTL",
		30*time.Second,
		`The TTL of the Nexus endpoint registry's readthrough LRU cache - the cache is a secondary cache and is only
used when the first cache layer has a miss. Requires server restart for change to be applied.`,
	)
	FrontendNexusRequestHeadersBlacklist = NewGlobalTypedSettingWithConverter(
		"frontend.nexusRequestHeadersBlacklist",
		ConvertWildcardStringListToRegexp,
		// Failure support is an internal implementation detail that shouldn't propagate to the user.
		util.MustWildCardStringsToRegexp([]string{
			"accept-encoding",
			"x-forwarded-for",
			"xdc-redirection",
			"xdc-redirection-api",
			"temporal-nexus-failure-support",
			"temporal-internal-nexus-cloud-caller-namespace-id",
			"temporal-internal-nexus-cloud-caller-type",
			"temporal-internal-nexus-cloud-caller-principal",
		}),
		`Nexus request headers to be removed before being sent to a user handler. Wildcards (*) are expanded to
allow any substring. By default headers that are meant for internal use are disallowed. Concrete type should be list of
strings.`,
	)
	FrontendNexusForwardRequestUseEndpointDispatch = NewGlobalBoolSetting(
		"frontend.nexusForwardRequestUseEndpointDispatch",
		false,
		`!EXPERIMENTAL! NB: This config will be removed in a future release. Controls whether to use Nexus
task dispatch by endpoint URLs for forwarded Nexus requests. If set to true, forwarded requests will use the same
dispatch type (by endpoint or by namespace + task queue) as the original request. If false, dispatch by namespace + task
queue will always be used for forwarded requests. Defaults to false because Nexus endpoints do not support replication,
so forwarding by endpoint ID will not work out of the box.`,
	)
	FrontendNexusEnforceJWTAudience = NewGlobalBoolSetting(
		"frontend.nexusEnforceJWTAudience",
		false,
		`Controls whether the frontend Nexus HTTP handlers verify the "aud" claim of an inbound JWT bearer token against
the server's expected audience. When true, requests whose token audience does not match fail claim extraction and are
rejected the same way as any other invalid token: Nexus operation requests fail as unauthenticated (HTTP 401), and Nexus
completion requests currently fail with an internal error (HTTP 500). Has no effect unless a JWT audience is configured (authorization.audience or a custom JWTAudienceMapper) and the claim mapper
honors AuthInfo.Audience, as the default JWT claim mapper does. Requests without an Authorization header are unaffected.
When enabling, keep this setting consistent across connected clusters: forwarded Nexus requests carry the original caller's
token and are checked again by the receiving cluster.`,
	)
	FrontendCallbackURLMaxLength = NewNamespaceIntSetting(
		"frontend.callbackURLMaxLength",
		1000,
		`FrontendCallbackURLMaxLength is the maximum length of callback URL`,
	)
	FrontendCallbackHeaderMaxSize = NewNamespaceIntSetting(
		"frontend.callbackHeaderMaxLength",
		8*1024,
		`FrontendCallbackHeaderMaxSize is the maximum accumulated size of callback header keys and values`,
	)
	FrontendRejectNexusSystemCallbackHeaders = NewNamespaceBoolSetting(
		"frontend.rejectNexusSystemCallbackHeaders",
		false,
		`Reject new temporal://system Nexus completion callbacks with user headers. This setting does not reject external callback headers. Temporal-Callback-Token, nexus-operation-token, and nexus-operation-id are exempt.`,
	)
	MaxCallbacksPerWorkflow = NewNamespaceIntSetting(
		"system.maxCallbacksPerWorkflow",
		32,
		`MaxCallbacksPerWorkflow is the maximum number of callbacks that can be attached to a workflow.`,
	)
	FrontendLinkMaxSize = NewNamespaceIntSetting(
		"frontend.linkMaxSize",
		4000, // Links may include a workflow ID and namespace name, both of which are limited to a length of 1000.
		`Maximum size in bytes of temporal.api.common.v1.Link object in an API request.`,
	)
	FrontendMaxLinksPerRequest = NewNamespaceIntSetting(
		"frontend.maxlinksPerRequest",
		10,
		`Maximum number of links allowed to be attached via a single API request.`,
	)
	MaxLinksPerComponent = NewNamespaceIntSetting(
		"chasm.maxLinksPerComponent",
		2000,
		`MaxLinksPerComponent is the maximum number of links that can be attached to a single CHASM component (e.g. a standalone activity or standalone Nexus operation) across all start/attach calls.`,
	)
	TotalLinksMaxSizePerComponent = NewNamespaceIntSetting(
		"chasm.totalLinksMaxSizePerComponent",
		2*1024*1024,
		`TotalLinksMaxSizePerComponent is the maximum total size, in bytes, of all links that can be attached to a single CHASM component (e.g. a standalone activity or standalone Nexus operation) across all start/attach calls.
Links embedded in completion callbacks are not included; they count toward callback.totalMaxSizePerExecution instead.`,
	)
	FrontendMaxConcurrentBatchOperationPerNamespace = NewNamespaceIntSetting(
		"frontend.MaxConcurrentBatchOperationPerNamespace",
		1,
		`FrontendMaxConcurrentBatchOperationPerNamespace is the max concurrent batch operation job count per namespace`,
	)
	FrontendMaxExecutionCountBatchOperationPerNamespace = NewNamespaceIntSetting(
		"frontend.MaxExecutionCountBatchOperationPerNamespace",
		1000,
		`FrontendMaxExecutionCountBatchOperationPerNamespace is the max execution count batch operation supports per namespace`,
	)
	FrontendOmitBatchOperationExecutionsInMemo = NewGlobalBoolSetting(
		"frontend.omitBatchOperationExecutionsInMemo",
		false,
		`FrontendOmitBatchOperationExecutionsInMemo stops copying a batch's explicit execution list into its memo.
Keep it off while older frontends, which read the list from the memo, may serve DescribeBatchOperation.`,
	)
	FrontendEnableBatcher = NewNamespaceBoolSetting(
		"frontend.enableBatcher",
		true,
		`FrontendEnableBatcher enables batcher-related RPCs in the frontend`,
	)
	// Deprecated: FrontendMaxConcurrentAdminBatchOperationPerNamespace is no longer honored. Use
	// FrontendMaxConcurrentAdminBatchOperation instead.
	FrontendMaxConcurrentAdminBatchOperationPerNamespace = NewNamespaceIntSetting(
		"frontend.MaxConcurrentAdminBatchOperationPerNamespace",
		1,
		`Deprecated: no longer honored. Use frontend.MaxConcurrentAdminBatchOperation instead.`,
	)
	FrontendMaxConcurrentAdminBatchOperation = NewGlobalIntSetting(
		"frontend.MaxConcurrentAdminBatchOperation",
		10,
		`FrontendMaxConcurrentAdminBatchOperation is the max concurrent admin batch operation job count. Admin batch operations only run in the temporal-system namespace.`,
	)
	FrontendEnableBatchOperationsForStandaloneActivities = NewNamespaceBoolSetting(
		"frontend.enableBatchOperationsForStandaloneActivities",
		false,
		`FrontendEnableBatchOperationsForStandaloneActivities controls whether the frontend accepts the batch cancel, terminate, and delete standalone activity operation fields`,
	)
	FrontendEnableBatchOperationsForStandaloneNexusOperations = NewNamespaceBoolSetting(
		"frontend.enableBatchOperationsForStandaloneNexusOperations",
		false,
		`FrontendEnableBatchOperationsForStandaloneNexusOperations controls whether the frontend accepts the batch cancel, terminate, and delete standalone Nexus operation fields`,
	)

	FrontendEnableUpdateWorkflowExecution = NewNamespaceBoolSetting(
		"frontend.enableUpdateWorkflowExecution",
		true,
		`FrontendEnableUpdateWorkflowExecution enables UpdateWorkflowExecution API in the frontend.`,
	)

	FrontendEnableUpdateWorkflowExecutionAsyncAccepted = NewNamespaceBoolSetting(
		"frontend.enableUpdateWorkflowExecutionAsyncAccepted",
		true,
		`FrontendEnableUpdateWorkflowExecutionAsyncAccepted enables the UpdateWorkflowExecution API
to allow waiting on the "Accepted" lifecycle stage.`,
	)

	EnableSingleSessionWorkers = NewNamespaceBoolSetting(
		"frontend.enableSingleSessionWorkers",
		false,
		`EnableSingleSessionWorkers allows workflow and activity polls with single-session worker options.`,
	)
	EnableMultiSessionWorkers = NewNamespaceBoolSetting(
		"frontend.enableMultiSessionWorkers",
		false,
		`EnableMultiSessionWorkers allows workflow and activity polls with multi-session worker options.`,
	)
	FrontendEnableWorkerVersioningDataAPIs = NewNamespaceBoolSetting(
		"frontend.workerVersioningDataAPIs",
		false,
		`FrontendEnableWorkerVersioningDataAPIs enables worker versioning data read / write APIs.`,
	)
	FrontendEnableWorkerVersioningWorkflowAPIs = NewNamespaceBoolSetting(
		"frontend.workerVersioningWorkflowAPIs",
		true,
		`FrontendEnableWorkerVersioningWorkflowAPIs enables worker versioning in workflow progress APIs.`,
	)
	FrontendEnableWorkerVersioningRuleAPIs = NewNamespaceBoolSetting(
		"frontend.workerVersioningRuleAPIs",
		false,
		`FrontendEnableWorkerVersioningRuleAPIs enables worker versioning in workflow progress APIs.`,
	)
	FrontendBlockOldVersioningPollers = NewNamespaceBoolSetting(
		"frontend.blockOldVersioningPollers",
		false,
		`FrontendBlockOldVersioningPollers prevents workers using deprecated worker versioning options from polling.`,
	)

	DeleteNamespaceUseChasmDeleteExecution = NewGlobalBoolSetting(
		"frontend.deleteNamespaceUseChasmDeleteExecution",
		false,
		`DeleteNamespaceUseChasmDeleteExecution controls whether the delete namespace workflow uses the
DeleteExecution history service API (CHASM engine path) for non-workflow CHASM executions, instead
of ForceDeleteWorkflowExecution. Only enable after all history and worker services have been upgraded
to a version that supports the DeleteExecution API.`,
	)

	DeleteNamespaceDeleteActivityRPS = NewGlobalIntSetting(
		"frontend.deleteNamespaceDeleteActivityRPS",
		100,
		`DeleteNamespaceDeleteActivityRPS is an RPS per every parallel delete executions activity.
Total RPS is equal to DeleteNamespaceDeleteActivityRPS * DeleteNamespaceConcurrentDeleteExecutionsActivities.
Default value is 100. Despite starting with 'frontend.' this setting is used by a worker and can be changed while namespace is deleted.`,
	)
	NamespaceRestoreConvergenceWait = NewGlobalDurationSetting(
		"frontend.namespaceRestoreConvergenceWait",
		5*time.Second,
		`NamespaceRestoreConvergenceWait is how long RestoreNamespace waits for every cluster in the
namespace's replication config to apply the restore before it returns UNAVAILABLE.`,
	)
	NamespaceRestoreRefreshRPS = NewNamespaceIntSetting(
		"worker.namespaceRestoreRefreshRPS",
		100,
		`NamespaceRestoreRefreshRPS is the rate at which the restore job of a namespace sends refresh
requests. Each execution is refreshed on every cluster that holds it, one request per cluster, and
failed requests are retried. Can be changed while a restore runs, to slow a restore whose tasks
history can't keep up with.`,
	)
	NamespaceRestoreRefreshConcurrency = NewGlobalIntSetting(
		"worker.namespaceRestoreRefreshConcurrency",
		20,
		`NamespaceRestoreRefreshConcurrency is the number of executions a namespace restore job refreshes
concurrently. Read at the start of each page of executions.`,
	)
	DeleteNamespacePageSize = NewGlobalIntSetting(
		"frontend.deleteNamespaceDeletePageSize",
		1000,
		`DeleteNamespacePageSize is a page size to read executions from visibility for delete executions activity.
Default value is 1000. Read once before delete of specified namespace is started.`,
	)
	DeleteNamespacePagesPerExecution = NewGlobalIntSetting(
		"frontend.deleteNamespacePagesPerExecution",
		256,
		`DeleteNamespacePagesPerExecution is a number of pages before returning ContinueAsNew from delete executions activity.
Default value is 256. Read once before delete of specified namespace is started.`,
	)
	DeleteNamespaceConcurrentDeleteExecutionsActivities = NewGlobalIntSetting(
		"frontend.deleteNamespaceConcurrentDeleteExecutionsActivities",
		4,
		`DeleteNamespaceConcurrentDeleteExecutionsActivities is a number of concurrent delete executions activities.
Must be not greater than 256 and number of worker cores in the cluster.
Default is 4. Read once before delete of specified namespace is started.`,
	)
	DeleteNamespaceNamespaceDeleteDelay = NewGlobalDurationSetting(
		"frontend.deleteNamespaceNamespaceDeleteDelay",
		0*time.Hour,
		`DeleteNamespaceNamespaceDeleteDelay is a duration for how long namespace stays in database
after all namespace resources (i.e. workflow executions) are deleted.
Default is 0, means, namespace will be deleted immediately.`,
	)
	ProtectedNamespaces = NewGlobalTypedSetting(
		"worker.protectedNamespaces",
		([]string)(nil),
		`List of namespace names that can't be deleted.`,
	)

	// keys for matching

	MatchingRPS = NewGlobalIntSetting(
		"matching.rps",
		1200,
		`MatchingRPS is request rate per second for each matching host`,
	)
	MatchingNamespaceRPS = NewNamespaceIntSetting(
		"matching.namespaceRPS",
		0,
		`MatchingNamespaceRPS is namespace rate limit per second for each matching host.
If value less or equal to 0, will fall back to MatchingRPS`,
	)
	MatchingMaxLoadedSingleSessionQueuesGlobal = NewGlobalIntSetting(
		"matching.maxLoadedSingleSessionQueuesGlobal",
		1000,
		`Cluster-wide maximum number of loaded single-session sticky partitions per namespace.
Each matching node enforces the limit divided by the number of matching nodes, rounded down.
A non-positive value disables enforcement.`,
	)
	MatchingPersistenceMaxQPS = NewGlobalIntSetting(
		"matching.persistenceMaxQPS",
		3000,
		`MatchingPersistenceMaxQPS is the max qps matching host can query DB`,
	)
	MatchingPersistenceGlobalMaxQPS = NewGlobalIntSetting(
		"matching.persistenceGlobalMaxQPS",
		0,
		`MatchingPersistenceGlobalMaxQPS is the max qps matching cluster can query DB`,
	)
	MatchingPersistenceNamespaceMaxQPS = NewNamespaceIntSetting(
		"matching.persistenceNamespaceMaxQPS",
		0,
		`MatchingPersistenceNamespaceMaxQPS is the max qps each namespace on matching host can query DB`,
	)
	MatchingPersistenceGlobalNamespaceMaxQPS = NewNamespaceIntSetting(
		"matching.persistenceGlobalNamespaceMaxQPS",
		0,
		`MatchingPersistenceNamespaceMaxQPS is the max qps each namespace in matching cluster can query DB`,
	)
	MatchingPersistenceDynamicRateLimitingParams = NewGlobalTypedSetting(
		"matching.persistenceDynamicRateLimitingParams",
		DefaultDynamicRateLimitingParams,
		`MatchingPersistenceDynamicRateLimitingParams is a struct that contains all adjustable dynamic rate limiting params.
Fields: Enabled, RefreshInterval, LatencyThreshold, ErrorThreshold, RateBackoffStepSize, RateIncreaseStepSize, RateMultiMin, RateMultiMax.
See DynamicRateLimitingParams comments for more details.`,
	)
	MatchingGetTasksBatchSize = NewTaskQueueIntSetting(
		"matching.getTasksBatchSize",
		1000,
		`How many backlog tasks to read from persistence at once`,
	)
	MatchingGetTasksReloadAt = NewTaskQueueIntSetting(
		"matching.getTasksReloadAt",
		100,
		`Reload a batch of tasks when there are this many remaining. Must be less than MatchingGetTasksBatchSize.`,
	)
	MatchingLongPollExpirationInterval = NewTaskQueueDurationSetting(
		"matching.longPollExpirationInterval",
		time.Minute,
		`MatchingLongPollExpirationInterval is the long poll expiration interval in the matching service`,
	)
	MatchingHistoryMaxPageSize = NewNamespaceIntSetting(
		"matching.historyMaxPageSize",
		primitives.GetHistoryMaxPageSize,
		`MatchingHistoryMaxPageSize is the maximum page size of history events returned on PollWorkflowTaskQueue requests`,
	)
	MatchingUpdateAckInterval = NewTaskQueueDurationSettingWithConstrainedDefault(
		"matching.updateAckInterval",
		[]TypedConstrainedValue[time.Duration]{
			// Use a longer default interval for the per-namespace internal worker queues.
			{
				Constraints: Constraints{
					TaskQueueName: primitives.PerNSWorkerTaskQueue,
				},
				Value: 5 * time.Minute,
			},
			// Default for everything else.
			{
				Value: 1 * time.Minute,
			},
		},
		`MatchingUpdateAckInterval is the interval for update ack`,
	)
	MatchingMetadataUpdateOnAppendInterval = NewTaskQueueDurationSetting(
		"matching.metadataUpdateOnAppendInterval",
		5*time.Second,
		`MatchingMetadataUpdateOnAppendInterval controls how often task queue metadata (e.g.
approximate backlog count) is written along with task appends. When using Cassandra, task appends
always require an LWT for the range ID check, but updating the full metadata on every append adds
extra write cost. This setting limits metadata updates to at most once per interval, piggybacking
on the append LWT. A value of 0 means always update metadata on every append (previous behavior).`,
	)
	MatchingMaxTaskQueueIdleTime = NewTaskQueueDurationSetting(
		"matching.maxTaskQueueIdleTime",
		5*time.Minute,
		`MatchingMaxTaskQueueIdleTime is the time after which an idle task queue will be unloaded.
Note: this should be greater than matching.longPollExpirationInterval and matching.getUserDataLongPollTimeout.`,
	)
	MatchingOutstandingTaskAppendsThreshold = NewTaskQueueIntSetting(
		"matching.outstandingTaskAppendsThreshold",
		250,
		`MatchingOutstandingTaskAppendsThreshold is the threshold for outstanding task appends`,
	)
	MatchingMaxTaskBatchSize = NewTaskQueueIntSetting(
		"matching.maxTaskBatchSize",
		100,
		`MatchingMaxTaskBatchSize is max batch size for task writer`,
	)
	MatchingMaxTaskDeleteBatchSize = NewTaskQueueIntSetting(
		"matching.maxTaskDeleteBatchSize",
		100,
		`MatchingMaxTaskDeleteBatchSize is the max batch size for range deletion of tasks`,
	)
	MatchingTaskDeleteInterval = NewTaskQueueDurationSetting(
		"matching.taskDeleteInterval",
		15*time.Second,
		`MatchingTaskDeleteInterval is the minimum interval between task range deletions`,
	)
	MatchingThrottledLogRPS = NewGlobalIntSetting(
		"matching.throttledLogRPS",
		20,
		`MatchingThrottledLogRPS is the rate limit on number of log messages emitted per second for throttled logger`,
	)
	MatchingNumTaskqueueWritePartitions = NewTaskQueueIntSettingWithConstrainedDefault(
		"matching.numTaskqueueWritePartitions",
		defaultNumTaskQueuePartitions,
		`MatchingNumTaskqueueWritePartitions is the number of write partitions for a task queue`,
	)
	MatchingNumTaskqueueReadPartitions = NewTaskQueueIntSettingWithConstrainedDefault(
		"matching.numTaskqueueReadPartitions",
		defaultNumTaskQueuePartitions,
		`MatchingNumTaskqueueReadPartitions is the number of read partitions for a task queue`,
	)
	MetricsBreakdownByTaskQueue = NewTaskQueueBoolSetting(
		"metrics.breakdownByTaskQueue",
		true,
		`MetricsBreakdownByTaskQueue determines if the 'taskqueue' tag in Matching and History metrics should
contain the actual TQ name or a generic __omitted__ value. Disable this option if the cardinality is too high for your
observability stack. Disabling this option will disable all the per-Task Queue gauges such as backlog lag, count, and age.`,
	)
	MetricsBreakdownByPartition = NewTaskQueueBoolSetting(
		"metrics.breakdownByPartition",
		true,
		`MetricsBreakdownByPartition determines if the 'partition' tag in Matching metrics should
contain the actual normal partition ID or a generic __normal__ value. Regardless of this config, the tag value for sticky
queues will be "__sticky__". Disable this option if the partition cardinality is too high for your
observability stack. Disabling this option will disable all the per-Task Queue gauges such as backlog lag, count, and age.`,
	)
	MetricsBreakdownByBuildID = NewTaskQueueBoolSetting(
		"metrics.breakdownByBuildID",
		true,
		`MetricsBreakdownByBuildID determines if Worker Deployment tags in Matching and History metrics should
contain actual deployment and build ID values. When disabled, the deployment and build ID tags are empty, and the
'worker_version' tag in metrics contains a generic "__versioned__" value. Regardless of this config, the
'worker_version' tag value for unversioned task queues is "__unversioned__". Disable this option if the version cardinality
is too high for your observability stack. Disabling this option will disable all the per-Task Queue gauges such as
backlog lag, count, and age for VERSIONED queues.`,
	)
	MatchingForwarderMaxOutstandingPolls = NewTaskQueueIntSetting(
		"matching.forwarderMaxOutstandingPolls",
		1,
		`MatchingForwarderMaxOutstandingPolls is the max number of inflight polls from the forwarder`,
	)
	MatchingForwarderMaxOutstandingTasks = NewTaskQueueIntSetting(
		"matching.forwarderMaxOutstandingTasks",
		1,
		`MatchingForwarderMaxOutstandingTasks is the max number of inflight addTask/queryTask from the forwarder`,
	)
	MatchingForwarderMaxRatePerSecond = NewTaskQueueFloatSetting(
		"matching.forwarderMaxRatePerSecond",
		10,
		`MatchingForwarderMaxRatePerSecond is the max rate at which add/query can be forwarded`,
	)
	MatchingSessionWorkerQueueDrainMaxRatePerSecond = NewTaskQueueFloatSetting(
		"matching.sessionWorkerQueueDrainMaxRatePerSecond",
		100,
		`MatchingSessionWorkerQueueDrainMaxRatePerSecond is the max rate at which a dead multi-session worker's queue asks
History to unbind the workflows of its backlog tasks`,
	)
	MatchingForwarderMaxChildrenPerNode = NewTaskQueueIntSetting(
		"matching.forwarderMaxChildrenPerNode",
		20,
		`MatchingForwarderMaxChildrenPerNode is the max number of children per node in the task queue partition tree`,
	)
	MatchingAlignMembershipChange = NewGlobalDurationSetting(
		"matching.alignMembershipChange",
		0*time.Second,
		`MatchingAlignMembershipChange is a duration to align matching's membership changes to.
This can help reduce effects of task queue movement.`,
	)
	MatchingGradualMembershipChange = NewGlobalDurationSetting(
		"matching.gradualMembershipChange",
		0*time.Second,
		`MatchingGradualMembershipChange is the duration over which task queue partitions are
moved due to a membership change. Requires matching.alignMembershipChange, which must be under
about 12 seconds: a change scheduled 15 seconds or more ahead happens immediately, with no window.
All of the cluster must be running a version that understands gradual membership changes before
this is enabled, and it must be disabled before downgrading to a version that doesn't. Capped at
4 minutes.
Note: This extends the time for matching nodes to shut down by up to this duration, so the
termination grace period in your deployment configuration must cover it.
`,
	)
	MatchingShutdownDrainDuration = NewGlobalDurationSetting(
		"matching.shutdownDrainDuration",
		0*time.Second,
		`MatchingShutdownDrainDuration is the duration of traffic drain during shutdown`,
	)
	MatchingGetUserDataLongPollTimeout = NewGlobalDurationSetting(
		"matching.getUserDataLongPollTimeout",
		5*time.Minute-10*time.Second,
		`MatchingGetUserDataLongPollTimeout is the max length of long polls for GetUserData calls between partitions.`,
	)
	MatchingGetUserDataRefresh = NewGlobalDurationSetting(
		"matching.getUserDataRefresh",
		5*time.Minute,
		`MatchingGetUserDataRefresh is how often the user data owner refreshes data from persistence.`,
	)
	MatchingEphemeralDataUpdateInterval = NewTaskQueueDurationSetting(
		"matching.ephemeralDataUpdateInterval",
		5*time.Second,
		`How often to update ephemeral data (e.g. backlog size for forwarding sticky polls).
Set to zero to disable ephemeral data updates.`,
	)
	MatchingDeploymentVersionMonitorGracePeriod = NewTaskQueueDurationSetting(
		"matching.deploymentVersionMonitorGracePeriod",
		5*time.Minute,
		`Grace period after a deployment version is registered before the monitor starts checking whether it appeared in task queue user data. If the version is still missing after this period, a counter is emitted every MatchingDeploymentVersionMonitorInterval.`,
	)
	MatchingDeploymentVersionMonitorInterval = NewTaskQueueDurationSetting(
		"matching.deploymentVersionMonitorInterval",
		time.Minute,
		`How often to check and emit deployment_version_missing_from_user_data after the grace period has elapsed.`,
	)
	MatchingBacklogMetricsEmitInterval = NewTaskQueueDurationSetting(
		"matching.backlogMetricsEmitInterval",
		time.Minute,
		`How often to emit version-attributed backlog metrics. Done on an interval because accurate attribution requires checking the routing config of a task queue to correctly attribute the default queue's tasks to the appropriate current or ramping versions. Set to zero to disable version-attributed backlog metrics.`,
	)
	MatchingPriorityBacklogForwarding = NewTaskQueueBoolSetting(
		"matching.priorityBacklogForwarding",
		true,
		`Whether to forward polls to partitions with higher-priority backlog.`,
	)
	MatchingBacklogNegligibleAge = NewTaskQueueDurationSetting(
		"matching.backlogNegligibleAge",
		5*time.Second,
		`MatchingBacklogNegligibleAge is a threshold for negligible vs significant backlogs:
If the head of the backlog is older than this, then we stop sync match and forwarding to ensure
more equal dispatch order among partitions. We also forward sticky polls to partitions with
higher-priority backlog.`,
	)
	MatchingMaxWaitForPollerBeforeFwd = NewTaskQueueDurationSetting(
		"matching.maxWaitForPollerBeforeFwd",
		200*time.Millisecond,
		`MatchingMaxWaitForPollerBeforeFwd in presence of a non-negligible backlog, we resume forwarding tasks if the
duration since last poll exceeds this threshold.`,
	)
	QueryPollerUnavailableWindow = NewGlobalDurationSetting(
		"matching.queryPollerUnavailableWindow",
		20*time.Second,
		`QueryPollerUnavailableWindow WF Queries are rejected after a while if no poller has been seen within the window`,
	)
	WorkerControllerNoPollerHookWindow = NewGlobalDurationSetting(
		"matching.workerControllerNoPollerHookWindow",
		5*time.Second,
		`WorkerControllerNoPollerHookWindow controls how recently a worker must have polled before skipping the WCI scale-up signal on an incoming query or Nexus task dispatch`,
	)
	MatchingEmitTaskDispatchLatencyAtPoll = NewTaskQueueBoolSetting(
		"matching.emitTaskDispatchLatencyAtPoll",
		true,
		`When enabled, TaskDispatchLatencyPerTaskQueue is emitted when responding to poll requests (with extra tags
like partition and worker-version) instead of being emitted at the matcher level.`,
	)
	MatchingLatencySensitiveMinDispatchTimeout = NewNamespaceDurationSetting(
		"matching.latencySensitiveMinDispatchTimeout",
		100*time.Millisecond,
		`MatchingLatencySensitiveMinDispatchTimeout is the time Matching reserves before the request deadline to return a timeout.
For worker commands, including Workflow Task heartbeat notifications, it replaces component.nexusoperations.limit.dispatch.task.timeout.min.`,
	)
	MatchingListNexusEndpointsLongPollTimeout = NewGlobalDurationSetting(
		"matching.listNexusEndpointsLongPollTimeout",
		5*time.Minute-10*time.Second,
		`MatchingListNexusEndpointsLongPollTimeout is the max length of long polls for ListNexusEndpoints calls.`,
	)
	MatchingNexusEndpointsRefreshInterval = NewGlobalDurationSetting(
		"matching.nexusEndpointsRefreshInterval",
		10*time.Second,
		`Time to wait between calls to check that the in-memory view of Nexus endpoints matches the persisted state.`,
	)
	MatchingMembershipUnloadDelay = NewGlobalDurationSetting(
		"matching.membershipUnloadDelay",
		500*time.Millisecond,
		`MatchingMembershipUnloadDelay is how long to wait to re-confirm loss of ownership before unloading a task queue.
Set to zero to disable proactive unload.`,
	)
	MatchingQueryWorkflowTaskTimeoutLogRate = NewTaskQueueFloatSetting(
		"matching.queryWorkflowTaskTimeoutLogRate",
		0.0,
		`MatchingQueryWorkflowTaskTimeoutLogRate defines the sampling rate for logs when a query workflow task times out. Since
these log lines can be noisy, we want to be able to turn on and sample selectively for each affected namespace.`,
	)
	TaskQueueInfoByBuildIdTTL = NewTaskQueueDurationSetting(
		"matching.TaskQueueInfoByBuildIdTTL",
		5*time.Second,
		`TaskQueueInfoByBuildIdTTL serves as a TTL for the cache holding DescribeTaskQueue partition results`,
	)
	MatchingDeploymentWorkflowVersion = NewNamespaceIntSetting(
		"matching.deploymentWorkflowVersion",
		2,
		`MatchingDeploymentWorkflowVersion controls what version of the logic should the manager workflows use.`,
	)
	// Enabling this without caution might leave old Deployment Versions in a bad state.
	// Version workflows started before the demote-version signal handler was introduced do not register
	// it until they Continue-As-New. A demotion signal sent before then is ignored, leaving the version
	// stuck in Draining and requiring manual intervention to fix the workflow.
	MatchingEnableWorkerDeploymentVersionDemotionSignal = NewGlobalBoolSetting(
		"matching.enableWorkerDeploymentVersionDemotionSignal",
		false,
		`MatchingEnableWorkerDeploymentVersionDemotionSignal enables the new signal-based implementation for propagating Worker Deployment Version demotions. When disabled, the existing update-based implementation is used.`,
	)
	MatchingMaxTaskQueuesInDeployment = NewNamespaceIntSetting(
		"matching.maxTaskQueuesInDeployment",
		1000,
		`MatchingMaxTaskQueuesInDeployment represents the maximum number of task-queues that can be registed in a single deployment`,
	)
	MatchingMaxDeployments = NewNamespaceIntSetting(
		"matching.maxDeployments",
		100,
		`MatchingMaxDeployments represents the maximum number of worker deployments that can be registered in a single namespace`,
	)
	MatchingMaxVersionsInDeployment = NewNamespaceIntSetting(
		"matching.maxVersionsInDeployment",
		100,
		`MatchingMaxVersionsInDeployment represents the maximum number of versions that can be registered in a single worker deployment`,
	)
	MatchingEnableTaskQueueUserDataRevisionMerge = NewNamespaceBoolSetting(
		"matching.enableTaskQueueUserDataRevisionMerge",
		true,
		`When enabled, merges incoming and current worker deployment data by revision when needed to preserve delayed updates.
When disabled, always uses the deployment snapshot selected by the parent clock without merging.`,
	)
	MatchingMaxVersionsInTaskQueue = NewNamespaceIntSetting(
		"matching.maxVersionsInTaskQueue",
		200,
		`MatchingMaxVersionsInTaskQueue represents the maximum number of versions that can be registered in a single task queue.
 Should be larger than MatchingMaxVersionsInDeployment because a task queue can be in versions spanning across more than one deployments.`,
	)
	MatchingMaxTaskQueuesInDeploymentVersion = NewNamespaceIntSetting(
		"matching.maxTaskQueuesInDeploymentVersion",
		100,
		`MatchingMaxTaskQueuesInDeployment represents the maximum number of task-queues that can be registered in a single worker deployment version`,
	)
	MatchingPollerScalingBacklogAgeScaleUp = NewTaskQueueDurationSetting(
		"matching.pollerScalingMinimumBacklog",
		200*time.Millisecond,
		`MatchingPollerScalingBacklogAgeScaleUp is the minimum backlog age that must be accumulated before
a decision to scale up the number of pollers will be issued. If MatchingUseSignalsV2ForPollerScaling is true,
this is instead the maximum age of a dispatched task (measured from its create time) above which a scale-up
will be issued.`,
	)
	MatchingPollerScalingWaitTime = NewTaskQueueDurationSetting(
		"matching.pollerScalingWaitTime",
		5*time.Second,
		`MatchingPollerScalingWaitTime is the duration a sync-matched poller must exceed before
a decision to scale down the number of pollers will be issued`,
	)
	MatchingPollerScalingDecisionsPerSecond = NewTaskQueueFloatSetting(
		"matching.pollerScalingDecisionsPerSecond",
		10,
		`MatchingPollerScalingDecisionsPerSecond is the maximum number of scaling decisions that will be issued per
second per poller by one physical queue manager`,
	)
	MatchingPollerScalingTaskAddToDispatchRatio = NewTaskQueueFloatSetting(
		"matching.pollerScalingTaskAddToDispatchRatio",
		1.05,
		`MatchingPollerScalingTaskAddToDispatchRatio is the ratio of task add rate to task
dispatch rate above which a decision to scale up the number of pollers will be issued. If MatchingUseSignalsV2ForPollerScaling
is true, this is instead the ratio of task add rate to task sync match rate.`,
	)
	MatchingEnablePollerScalingDecisionMetrics = NewTaskQueueBoolSetting(
		"matching.enablePollerScalingDecisionMetrics",
		true,
		`MatchingEnablePollerScalingDecisionMetrics, when enabled, causes matching to emit the poller_scale_decision
metric describing why pollers are scaled up, down, or held for a physical task queue. Enabled by default; can be
disabled or scoped by namespace and/or task queue.`,
	)
	MatchingUseSignalsV2ForPollerScaling = NewTaskQueueBoolSetting(
		"matching.useSignalsV2ForPollerScaling",
		true,
		`MatchingUseSignalsV2ForPollerScaling, when enabled, uses v2 scaling signals for poller autoscaling:
(1) sync match rate instead of total dispatch rate for the add-to-dispatch ratio check, and
(2) task dispatch latency instead of backlog age stats for the backlog scale-up check.`,
	)
	MatchingEnableFairness = NewTaskQueueTypedSettingWithConverter(
		"matching.enableFairness",
		ConvertGradualChange(false),
		StaticGradualChange(false),
		`Enable fairness for task dispatching.`,
	)
	MatchingPriorityLevels = NewTaskQueueIntSetting(
		"matching.priorityLevels",
		5,
		`Number of simple priority levels (requires new matcher)`,
	)
	MatchingBacklogTaskForwardTimeout = NewTaskQueueDurationSetting(
		"matching.backlogTaskForwardTimeout",
		60*time.Second,
		`Timeout for forwarded backlog task (requires new matcher)`,
	)
	MatchingValidatorBatchSize = NewTaskQueueIntSetting(
		"matching.validatorBatchSize",
		10,
		`MatchingValidatorBatchSize is the number of local-backlog tasks the matcher
validator pulls and validates concurrently per batch. Values are clamped to the
range [1, 100].`,
	)
	MatchingValidatorValidationThreshold = NewTaskQueueDurationSetting(
		"matching.validatorValidationThreshold",
		600*time.Second,
		`MatchingValidatorValidationThreshold is the minimum time since task creation or
the last successful validation before the backlog task validator checks task validity.`,
	)
	MatchingForwardPollRetryMaxInterval = NewTaskQueueDurationSetting(
		"matching.forwardPollRetryMaxInterval",
		10*time.Second,
		`Max backoff interval when retrying a rate-limited ForwardPoll from a child partition`,
	)
	MatchingFairnessCounter = NewTaskQueueTypedSetting(
		"matching.fairnessCounter",
		counter.DefaultCounterParams,
		`Configuration for counter used in matching fairness.`,
	)
	MatchingFairnessPassDither = NewTaskQueueBoolSetting(
		"matching.fairnessPassDither",
		false,
		`When true, dither the starting pass of new/reset fairness keys over their initial
stride instead of starting them all at the ack level. This spreads low-weight keys ahead
in pass-space so they don't clump at the front after a counter reset (e.g. partition
movement), at the cost of cross-key FIFO ordering for bursts of equal-weight new keys.`,
	)
	MatchingFairnessKeyRateLimitCacheSize = NewTaskQueueIntSetting(
		"matching.fairnessKeyRateLimitCacheSize",
		2000,
		"Cache size for fairness key rate limits.",
	)
	MatchingMaxFairnessKeyWeightOverrides = NewTaskQueueIntSetting(
		"matching.maxFairnessKeyWeightOverrides",
		1000,
		"Maximum number of fairness key weight overrides that can be configured for a task queue at a time.",
	)
	MatchingEnableTaskQueueConcurrencyLimits = NewNamespaceBoolSetting(
		"matching.enableTaskQueueConcurrencyLimits",
		false,
		`Enables configuring and enforcing task queue concurrency limits in the namespace.`,
	)
	MatchingMaxTaskQueueConcurrencyLimit = NewNamespaceIntSetting(
		"matching.maxTaskQueueConcurrencyLimit",
		1000,
		`Maximum task queue concurrency limit that can be set in the namespace. Existing limits are unaffected.`,
	)
	MatchingEnableWorkerPluginMetrics = NewGlobalBoolSetting(
		"matching.enableWorkerPluginMetrics",
		false,
		`MatchingEnableWorkerPluginMetrics controls whether to export worker plugin metrics.
The metric has 2 dimensions: namespace_id and plugin_name. Disabled by default as this is
an optional feature and also requires a metrics collection system that can handle higher cardinalities.`,
	)
	MatchingEnableWorkerConfigEvents = NewNamespaceBoolSetting(
		"matching.enableWorkerConfigEvents",
		true,
		`MatchingEnableWorkerConfigEvents controls whether to emit worker_config wide events when a worker first registers.`,
	)
	MatchingEnableWorkerMetricsEvents = NewNamespaceBoolSetting(
		"matching.enableWorkerMetricsEvents",
		true,
		`MatchingEnableWorkerMetricsEvents controls whether to emit worker_metrics wide events from worker heartbeats.`,
	)
	MatchingWorkerMetricsEventInterval = NewNamespaceDurationSetting(
		"matching.workerMetricsEventInterval",
		5*time.Minute,
		`Minimum interval for emitting worker_metrics events for each worker instance.
Emitting these events can be expensive. The server controls their emission frequency independently
of the user-configured SDK heartbeat interval.`,
	)
	MatchingEnablePollerAutoscalingMetrics = NewGlobalBoolSetting(
		"matching.enablePollerAutoscalingMetrics",
		false,
		`MatchingEnablePollerAutoscalingMetrics controls whether to export poller autoscaling metrics.
The metric has dimensions: namespace, taskqueue, and task_type (Workflow, Activity, Nexus). Disabled by
default as namespace cardinality can be high and this requires a metrics collection system that can handle it.`,
	)
	MatchingPartitionScaleAllowedDrift = NewTaskQueueTypedSetting(
		"matching.partitionScaleAllowedDrift",
		PartitionScaleAllowedDrift{
			Delta: 1,
			Ratio: 1.5,
		},
		`How far off client partition scale values have to be to reject RPCs.`,
	)
	MatchingPartitionScaleManager = NewTaskQueueTypedSetting(
		"matching.partitionScaleManager",
		PartitionScaleManagerSettings{
			Enabled:               false,
			MaxRate:               0.33,
			ShrinkRatio:           0.1,
			ShrinkDelta:           8,
			BatchSize:             100,
			BackgroundInterval:    23 * time.Second,
			DrainBufferTime:       15 * time.Second,
			ShadowModeLogInterval: 30 * time.Second,
		},
		`Settings for partition scale manager. Note: Partition scale manager is experimental.`,
	)
	MatchingPartitionScaler = NewTaskQueueTypedSettingWithConverter(
		"matching.partitionScaler",
		ConvertSimplePartitionScalerSettings,
		SimplePartitionScalerSettings{},
		`Settings for simple partition scaler. Note: Partition scale manager is experimental.`,
	)

	// Worker registry settings
	MatchingWorkerRegistryNumBuckets = NewGlobalIntSetting(
		"matching.workerRegistryNumBuckets",
		10,
		`MatchingWorkerRegistryNumBuckets is the number of buckets used to partition the worker registry
keyspace for reduced lock contention. Changes require a restart to take effect.`,
	)
	MatchingWorkerRegistryEntryTTL = NewGlobalDurationSetting(
		"matching.workerRegistryEntryTTL",
		5*time.Minute,
		`MatchingWorkerRegistryEntryTTL is the time after which worker heartbeat entries are considered expired
and eligible for eviction. Workers typically heartbeat every 30-60 seconds, so 5 minutes without a
heartbeat indicates the worker is likely dead.`,
	)
	MatchingWorkerRegistryMinEvictAge = NewGlobalDurationSetting(
		"matching.workerRegistryMinEvictAge",
		1*time.Minute,
		`MatchingWorkerRegistryMinEvictAge is the minimum age of worker heartbeat entries before they can be
evicted due to capacity pressure. This prevents evicting recently-heartbeated workers even when
the registry is at capacity. Lower values help handle crash-looping workers more aggressively.`,
	)
	MatchingWorkerRegistryMaxEntries = NewGlobalIntSetting(
		"matching.workerRegistryMaxEntries",
		1_000_000,
		`MatchingWorkerRegistryMaxEntries is the maximum number of worker heartbeat entries allowed across
all namespaces. When exceeded, the oldest entries (older than MinEvictAge) are evicted.`,
	)
	MatchingWorkerRegistryEvictionInterval = NewGlobalDurationSetting(
		"matching.workerRegistryEvictionInterval",
		1*time.Minute,
		`MatchingWorkerRegistryEvictionInterval is how often the worker registry runs background eviction
to remove expired entries. Should be shorter than EntryTTL for timely cleanup. Lower values mean faster cleanup but more CPU overhead.`,
	)
	MatchingSpreadRoutingBatchSize = NewGlobalTypedSettingWithConverter(
		"matching.spreadRoutingBatchSize",
		ConvertGradualChange[int](0),
		StaticGradualChange[int](0),
		`If non-zero, try to spread task queue partitions across matching nodes better, using the given batch size.
Don't change this on a live cluster without using the gradual change mechanism.
`,
	)
	MatchingConnectionCloseDelay = NewGlobalDurationSetting(
		"matching.connectionCloseDelay",
		30*time.Second,
		`MatchingConnectionCloseDelay delays closing a cached matching client connection after its host
leaves the membership ring, giving in-flight long-polls time to drain before the connection is closed.`,
	)

	// keys for history

	EnablePaginationTokenBranchValidation = NewGlobalBoolSetting(
		"history.enablePaginationTokenBranchValidation",
		true,
		`EnablePaginationTokenBranchValidation enables checking that the branch token in a
GetWorkflowExecutionHistory(Reverse) page token is the current branch token of the requested
execution.`,
	)
	EnablePaginationTokenBranchValidationShadowMode = NewGlobalBoolSetting(
		"history.enablePaginationTokenBranchValidationShadowMode",
		false,
		`EnablePaginationTokenBranchValidationShadowMode logs and emits metrics for a page token whose
branch token is not the execution's current one, but still serves the read.`,
	)
	EnablePaginationTokenBranchReplacement = NewGlobalBoolSetting(
		"history.enablePaginationTokenBranchReplacement",
		true,
		`EnablePaginationTokenBranchReplacement, when pagination-token branch validation is enforced,
replaces a page token's branch token when it identifies the current branch but has different metadata.`,
	)

	EnableReplicationStream = NewGlobalBoolSetting(
		"history.enableReplicationStream",
		true,
		`EnableReplicationStream turn on replication stream`,
	)
	EmitReplicationLifecycleEvents = NewGlobalBoolSetting(
		"history.emitReplicationLifecycleEvents",
		false,
		`EmitReplicationLifecycleEvents controls whether the history service emits ReplicationLifecycle wide events, including parent-child diagnostics. Cluster-level; default off.`,
	)
	EnableCloseInboundReplicationStreamOnShutdown = NewGlobalBoolSetting(
		"history.enableCloseInboundReplicationStreamOnShutdown",
		true,
		`EnableCloseInboundReplicationStreamOnShutdown closes inbound replication streams on shutdown, signaling the remote sender to stop. Disable if this causes unexpected issues during rolling restarts.`,
	)
	EnableSeparateReplicationEnableFlag = NewGlobalBoolSetting(
		"history.enableSeparateReplicationEnableFlag",
		false,
		`EnableSeparateReplicationEnableFlag controls whether to use the new ReplicationEnabled flag to control replication streams separately from cluster connectivity. When false, falls back to using only the Enabled flag for both connectivity and replication.`,
	)
	EnableHistoryReplicationDLQV2 = NewGlobalBoolSetting(
		"history.enableHistoryReplicationDLQV2",
		true,
		`EnableHistoryReplicationDLQV2 switches to the DLQ v2 implementation for history replication. See details in
[go.temporal.io/server/common/persistence.QueueV2]`,
	)

	HistoryRPS = NewGlobalIntSetting(
		"history.rps",
		3000,
		`HistoryRPS is request rate per second for each history host`,
	)
	HistoryNamespaceRPS = NewNamespaceIntSetting(
		"history.namespaceRPS",
		0,
		`HistoryNamespaceRPS is namespace rate limit per second for each history host.
If value less or equal to 0, will fall back to HistoryRPS`,
	)
	HistoryPersistenceMaxQPS = NewGlobalIntSetting(
		"history.persistenceMaxQPS",
		9000,
		`HistoryPersistenceMaxQPS is the max qps history host can query DB`,
	)
	HistoryPersistenceGlobalMaxQPS = NewGlobalIntSetting(
		"history.persistenceGlobalMaxQPS",
		0,
		`HistoryPersistenceGlobalMaxQPS is the max qps history cluster can query DB`,
	)
	HistoryPersistenceNamespaceMaxQPS = NewNamespaceIntSetting(
		"history.persistenceNamespaceMaxQPS",
		0,
		`HistoryPersistenceNamespaceMaxQPS is the max qps each namespace on history host can query DB
If value less or equal to 0, will fall back to HistoryPersistenceMaxQPS`,
	)
	HistoryPersistenceGlobalNamespaceMaxQPS = NewNamespaceIntSetting(
		"history.persistenceGlobalNamespaceMaxQPS",
		0,
		`HistoryPersistenceNamespaceMaxQPS is the max qps each namespace in history cluster can query DB`,
	)
	HistoryPersistencePerShardNamespaceMaxQPS = NewNamespaceIntSetting(
		"history.persistencePerShardNamespaceMaxQPS",
		0,
		`HistoryPersistencePerShardNamespaceMaxQPS is the max qps each namespace on a shard can query DB`,
	)
	HistoryPersistenceDynamicRateLimitingParams = NewGlobalTypedSetting(
		"history.persistenceDynamicRateLimitingParams",
		DefaultDynamicRateLimitingParams,
		`HistoryPersistenceDynamicRateLimitingParams is a struct that contains all adjustable dynamic rate limiting params.
Fields: Enabled, RefreshInterval, LatencyThreshold, ErrorThreshold, RateBackoffStepSize, RateIncreaseStepSize, RateMultiMin, RateMultiMax.
See DynamicRateLimitingParams comments for more details.`,
	)
	EnableBestEffortDeleteTasksOnWorkflowUpdate = NewGlobalBoolSetting(
		"history.enableBestEffortDeleteTasksOnWorkflowUpdate",
		false,
		`Enable deletion of requested history tasks (e.g., WFT timeout tasks) right after a successful UpdateWorkflowExecution.
		WARNING: Turning on this config can create a large number of tombstones in cassandra and degrade performance, use with caution.`,
	)
	EnableHistoryNodeTransactionIDValidation = NewGlobalBoolSetting(
		"history.enableHistoryNodeTransactionIDValidation",
		false,
		`EnableHistoryNodeTransactionIDValidation rejects appending a history node whose transaction ID is not greater than
		the previous node transaction ID, after asserting shard ownership. Enable it only with a persistence store that
		implements AssertShardOwnership. This is a safety mechanism and will be removed in the future.`,
	)
	EnableWorkflowTaskCompletionPagination = NewNamespaceBoolSetting(
		"history.enableWorkflowTaskCompletionPagination",
		false,
		`EnableWorkflowTaskCompletionPagination enables the pagination of RespondWorkflowTaskCompleted requests.
		When false, paginated requests (the ones with intermediate_page set to true) are rejected.`,
	)
	WorkflowTaskCompletionBufferTotalSizeLimit = NewGlobalIntSetting(
		"history.workflowTaskCompletionBufferTotalSizeLimit",
		1024*1024*1024,
		`WorkflowTaskCompletionBufferTotalSizeLimit is the process wide limit in bytes on the total
		size of buffers allocated for in-flight pages of RespondWorkflowTaskCompleted requests. A page that would push
		the total over this limit is rejected. Setting to 0 disables the limit.`,
	)
	WorkflowTaskCompletionBufferSizeLimit = NewNamespaceIntSetting(
		"history.workflowTaskCompletionBufferSizeLimit",
		40*1024*1024,
		`WorkflowTaskCompletionBufferSizeLimit is the limit in bytes on the total
		size of buffered pages in paginated RespondWorkflowTaskCompleted requests for a single workflow task.`,
	)
	WorkflowTaskCompletionBufferNamespaceRatio = NewNamespaceFloatSetting(
		"history.workflowTaskCompletionBufferNamespaceRatio",
		0.5,
		`WorkflowTaskCompletionBufferNamespaceRatio is the fraction of the process-wide pagination buffer
		limit (WorkflowTaskCompletionBufferTotalSizeLimit) that a single namespace may hold at once, so one
		namespace cannot exhaust the whole process budget.`,
	)
	WorkflowTaskCompletionBufferNewPaginationRatio = NewNamespaceFloatSetting(
		"history.workflowTaskCompletionBufferNewPaginationRatio",
		0.75,
		`WorkflowTaskCompletionBufferNewPaginationRatio controls when the server stops accepting new paginated
		RespondWorkflowTaskCompleted requests. Once the pagination buffers use more than this fraction of
		WorkflowTaskCompletionBufferTotalSizeLimit (or of a namespace's share), a new request is rejected
		when its first page arrives, but in-flight requests are still accepted up to the full
		limit. Values outside (0, 1] are treated as 1.`,
	)
	HistoryLongPollExpirationInterval = NewNamespaceDurationSetting(
		"history.longPollExpirationInterval",
		time.Second*20,
		`HistoryLongPollExpirationInterval is the long poll expiration interval in the history service`,
	)
	HistoryCacheSizeBasedLimit = NewGlobalBoolSetting(
		"history.cacheSizeBasedLimit",
		false,
		`HistoryCacheSizeBasedLimit if true, size of the history cache will be limited by HistoryCacheMaxSizeBytes
and HistoryCacheHostLevelMaxSizeBytes. Otherwise, entry count in the history cache will be limited by
HistoryCacheMaxSize and HistoryCacheHostLevelMaxSize. Requires service restart to take effect.`,
	)
	HistoryCacheTTL = NewGlobalDurationSetting(
		"history.cacheTTL",
		time.Hour,
		`HistoryCacheTTL is TTL of history cache. Requires service restart to take effect.`,
	)
	HistoryCacheNonUserContextLockTimeout = NewGlobalDurationSetting(
		"history.cacheNonUserContextLockTimeout",
		500*time.Millisecond,
		`HistoryCacheNonUserContextLockTimeout controls how long non-user call (callerType != API or Operator)
will wait on workflow lock acquisition. Requires service restart to take effect.`,
	)
	HistoryCacheHostLevelMaxSize = NewGlobalIntSetting(
		"history.hostLevelCacheMaxSize",
		128000,
		`HistoryCacheHostLevelMaxSize is the maximum number of entries in the host level history cache.
Requires service restart to take effect.`,
	)
	HistoryCacheHostLevelMaxSizeBytes = NewGlobalIntSetting(
		"history.hostLevelCacheMaxSizeBytes",
		256000*4*1024,
		`HistoryCacheHostLevelMaxSizeBytes is the maximum size of the host level history cache. This is only used if
HistoryCacheSizeBasedLimit is set to true. Requires service restart to take effect.`,
	)
	HistoryCacheBackgroundEvict = NewGlobalTypedSetting(
		"history.cacheBackgroundEvict",
		DefaultHistoryCacheBackgroundEvictSettings,
		`HistoryCacheBackgroundEvict configures background processing to purge expired entries from the history cache.
Requires service restart to take effect.`,
	)
	EnableWorkflowExecutionTimeoutTimer = NewGlobalBoolSetting(
		"history.enableWorkflowExecutionTimeoutTimer",
		true,
		`EnableWorkflowExecutionTimeoutTimer controls whether to enable the new logic for generating a workflow execution
timeout timer when execution timeout is specified when starting a workflow.`,
	)
	EnableUpdateWorkflowModeIgnoreCurrent = NewGlobalBoolSetting(
		"history.enableUpdateWorkflowModeIgnoreCurrent",
		true,
		`EnableUpdateWorkflowModeIgnoreCurrent controls whether to enable the new logic for updating closed workflow execution
by mutation using UpdateWorkflowModeIgnoreCurrent`,
	)
	EnableTransitionHistory = NewNamespaceBoolSetting(
		"history.enableTransitionHistory",
		true,
		`EnableTransitionHistory controls whether to enable the new logic for recording the history for each state transition.`,
	)
	HistoryStartupMembershipJoinDelay = NewGlobalDurationSetting(
		"history.startupMembershipJoinDelay",
		0*time.Second,
		`HistoryStartupMembershipJoinDelay is the duration a history instance waits
before joining membership after starting.`,
	)
	HistoryAlignMembershipChange = NewGlobalDurationSetting(
		"history.alignMembershipChange",
		0*time.Second,
		`HistoryAlignMembershipChange is a duration to align history's membership changes to.
This can help reduce effects of shard movement.`,
	)
	HistoryShutdownDrainDuration = NewGlobalDurationSetting(
		"history.shutdownDrainDuration",
		0*time.Second,
		`HistoryShutdownDrainDuration is the duration of traffic drain during shutdown`,
	)
	XDCCacheMaxSizeBytes = NewGlobalIntSetting(
		"history.xdcCacheMaxSizeBytes",
		8*1024*1024,
		`XDCCacheMaxSizeBytes is max size of events cache in bytes`,
	)
	EventsCacheMaxSizeBytes = NewGlobalIntSetting(
		"history.eventsCacheMaxSizeBytes",
		512*1024,
		`EventsCacheMaxSizeBytes is max size of the shard level events cache in bytes. Requires service restart to take effect.`,
	)
	EventsHostLevelCacheMaxSizeBytes = NewGlobalIntSetting(
		"history.eventsHostLevelCacheMaxSizeBytes",
		512*512*1024,
		`EventsHostLevelCacheMaxSizeBytes is max size of the host level events cache in bytes. Requires service restart to take effect.`,
	)
	EventsCacheTTL = NewGlobalDurationSetting(
		"history.eventsCacheTTL",
		time.Hour,
		`EventsCacheTTL is TTL of events cache. Requires service restart to take effect.`,
	)
	EnableHostLevelEventsCache = NewGlobalBoolSetting(
		"history.enableHostLevelEventsCache",
		true,
		`EnableHostLevelEventsCache controls if the events cache is host level. Requires service restart to take effect.`,
	)
	AcquireShardInterval = NewGlobalDurationSetting(
		"history.acquireShardInterval",
		time.Minute,
		`AcquireShardInterval is interval that timer used to acquire shard`,
	)
	AcquireShardConcurrency = NewGlobalIntSetting(
		"history.acquireShardConcurrency",
		10,
		`AcquireShardConcurrency is number of goroutines that can be used to acquire shards in the shard controller.`,
	)
	ShardLingerOwnershipCheckQPS = NewGlobalIntSetting(
		"history.shardLingerOwnershipCheckQPS",
		4,
		`ShardLingerOwnershipCheckQPS is the frequency to perform shard ownership
checks while a shard is lingering.`,
	)
	ShardLingerTimeLimit = NewGlobalDurationSetting(
		"history.shardLingerTimeLimit",
		0,
		`ShardLingerTimeLimit configures if and for how long the shard controller
will temporarily delay closing shards after a membership update, awaiting a
shard ownership lost error from persistence. If set to zero, shards will not delay closing.
Do NOT use non-zero value with persistence layers that are missing AssertShardOwnership support.`,
	)
	ShardFinalizerTimeout = NewGlobalDurationSetting(
		"history.shardFinalizerTimeout",
		2*time.Second,
		`ShardFinalizerTimeout configures if and for how long the shard will attempt
to cleanup any of its associated data, such as workflow contexts. If set to zero, the finalizer is disabled.`,
	)
	HistoryClientOwnershipCachingEnabled = NewGlobalBoolSetting(
		"history.clientOwnershipCachingEnabled",
		false,
		`HistoryClientOwnershipCachingEnabled configures if history clients try to cache
shard ownership information, instead of checking membership for each request.
Only inspected when an instance first creates a history client, so changes
to this require a restart to take effect.`,
	)
	HistoryClientOwnershipCachingStaleTTL = NewGlobalDurationSetting(
		"history.clientOwnershipCachingUnusedTTL",
		30*time.Second,
		`HistoryClientOwnershipCachingStaleTTL, if non-zero, configures the TTL
for cached shard ownership entries after a membership update.
Should be less than history.connectionCloseDelay so that connections are not
closed while still cached.`,
	)
	HistoryConnectionCloseDelay = NewGlobalDurationSetting(
		"history.connectionCloseDelay",
		60*time.Second,
		`HistoryConnectionCloseDelay delays closing a cached history connection after its host leaves
the membership ring, giving in-flight RPCs time to drain before the connection is closed.
Should be greater than history.clientOwnershipCachingUnusedTTL so that connections are not closed
while still cached.`,
	)
	ShardIOConcurrency = NewGlobalIntSetting(
		"history.shardIOConcurrency",
		1,
		`ShardIOConcurrency controls the concurrency of persistence operations in shard context`,
	)
	ShardIOTimeout = NewGlobalDurationSetting(
		"history.shardIOTimeout",
		5*time.Second*debug.TimeoutMultiplier,
		`ShardIOTimeout sets the timeout for persistence operations in the shard context`,
	)
	StandbyClusterDelay = NewGlobalDurationSetting(
		"history.standbyClusterDelay",
		5*time.Minute,
		`StandbyClusterDelay is the artificial delay added to standby cluster's view of active cluster's time`,
	)
	StandbyTaskMissingEventsResendDelay = NewTaskTypeDurationSetting(
		"history.standbyTaskMissingEventsResendDelay",
		10*time.Minute,
		`StandbyTaskMissingEventsResendDelay is the amount of time standby cluster's will wait (if events are missing)
before calling remote for missing events`,
	)
	StandbyTaskMissingEventsDiscardDelay = NewTaskTypeDurationSetting(
		"history.standbyTaskMissingEventsDiscardDelay",
		15*time.Minute,
		`StandbyTaskMissingEventsDiscardDelay is the amount of time standby cluster's will wait (if events are missing)
before discarding the task`,
	)
	ChasmStandbyTaskDiscardDelay = NewChasmTaskTypeDurationSetting(
		"history.ChasmStandbyTaskDiscardDelay",
		24*time.Hour,
		`ChasmStandbyTaskDiscardDelay is the amount of time standby cluster will wait
before discarding a CHASM task. Configurable per RegistrableTask type (e.g. "activity.dispatch").
The default is intentionally much higher than the non CHASM standby discard delay because
discarding a CHASM task can leave the execution in a stuck state after failover. Task types
that can be safely offloaded should be configured with a shorter delay.`,
	)
	QueuePendingTaskCriticalCount = NewGlobalIntSetting(
		"history.queuePendingTaskCriticalCount",
		9000,
		`Max number of pending tasks in a history queue before triggering slice splitting and unloading.
NOTE: The outbound queue has a separate configuration: outboundQueuePendingTaskCriticalCount.`,
	)
	QueueReaderStuckCriticalAttempts = NewGlobalIntSetting(
		"history.queueReaderStuckCriticalAttempts",
		3,
		`QueueReaderStuckCriticalAttempts is the max number of task loading attempts for a certain task range
before that task range is split into a separate slice to unblock loading for later range.
currently only work for scheduled queues and the task range is 1s.`,
	)
	QueueReaderStuckShadowMode = NewGlobalBoolSetting(
		"history.queueReaderStuckShadowMode",
		false,
		`QueueReaderStuckShadowMode controls whether reader stuck alerts are suppressed and only logged.`,
	)
	QueueCriticalSlicesCount = NewGlobalIntSetting(
		"history.queueCriticalSlicesCount",
		50,
		`QueueCriticalSlicesCount is the max number of slices in one queue
before force compacting slices`,
	)
	QueuePendingTaskMaxCount = NewGlobalIntSetting(
		"history.queuePendingTasksMaxCount",
		10000,
		`The max number of task pending tasks in a history queue before stopping loading new tasks into memory. This
limit is in addition to queuePendingTaskCriticalCount which controls when to unload already loaded tasks but doesn't
prevent loading new tasks. Ideally this max count limit should not be hit and task unloading should happen once critical
count is exceeded. But since queue action is async, we need this hard limit.
NOTE: The outbound queue has a separate configuration: outboundQueuePendingTaskMaxCount.
`,
	)
	QueueMaxPredicateSize = NewGlobalIntSetting(
		"history.queueMaxPredicateSize",
		10*1024,
		`The max size of the multi-cursor predicate structure stored in the shard info record. 0 is considered
unlimited. When the predicate size is surpassed for a given scope, the predicate is converted to a universal predicate,
which causes all tasks in the scope's range to eventually be reprocessed without applying any filtering logic.
NOTE: The outbound queue has a separate configuration: outboundQueueMaxPredicateSize.
`,
	)
	QueueShrinkPredicateMaxPendingKeys = NewGlobalIntSetting(
		"history.queueShrinkPredicateMaxPendingKeys",
		10,
		`Max number of pending task keys for which a multi-cursor slice shrinks its predicate back to exactly those
keys.`,
	)
	QueueRangeCompleteBatchSize = NewGlobalIntSetting(
		"history.queueRangeCompleteBatchSize",
		0,
		`Max number of completed tasks one statement deletes when a history queue cleans up its completed range.
Only SQL persistence honors it. Each batch commits on its own, so a large range makes progress even when the whole
cleanup doesn't finish within history.queueRangeCompleteTimeout. A value <= 0 deletes the whole range in one statement.`,
	)
	QueueRangeCompleteTimeout = NewGlobalDurationSetting(
		"history.queueRangeCompleteTimeout",
		5*time.Second,
		`Timeout for one cleanup of a history queue's completed task range, covering all of its delete batches.
A longer timeout can delay new task pickup and shard unload while a large range is cleaned up.`,
	)
	QueueRangeCompleteBelowPersistedState = NewGlobalBoolSetting(
		"history.queueRangeCompleteBelowPersistedState",
		false,
		`Makes scheduled queues (timer and archival) delete completed tasks only below the queue state saved in the shard record,
so a shard's previous owner cannot delete tasks written by its new owner. Work in progress.`,
	)
	EnableQueueStateCompaction = NewGlobalBoolSetting(
		"history.enableQueueStateCompaction",
		false,
		`EnableQueueStateCompaction makes the history service persist multi-cursor queue state in compact form:
namespace IDs as 16-byte entries in a shared table, and scopes that share a predicate grouped under one copy of it.
Applies to the transfer, timer, visibility, archival and outbound queues, and to every shard in the cluster. Every
history host must run a version that can read the compact form before this is enabled.`,
	)
	QueueMoveGroupTaskCountBase = NewGlobalIntSetting(
		"history.queueMoveGroupTaskCountBase",
		500,
		`The base number of pending tasks count for a task group to be moved to the next level reader.
The actual count is calculated as base * (multiplier ^ level)`,
	)
	QueueMoveGroupTaskCountMultiplier = NewGlobalFloatSetting(
		"history.queueMoveGroupTaskCountMultiplier",
		3.0,
		`The multiplier used to calculate the number of pending tasks for a task group to be moved to the next level reader.
The actual count is calculated as base * (multiplier ^ level)`,
	)

	TaskThrottleController = NewGlobalTypedSetting(
		"history.taskThrottleController",
		DefaultTaskThrottleControllerSettings,
		`TaskThrottleController tunes host level pacing of history task retries refused by namespace
APS, persistence, or remote Nexus caller RPS limits. Outbound caller RPS retries also require
history.enableOutboundTaskThrottleController. Unset fields keep their defaults.
Fields: Enabled, MinRate, MaxRate, InitialRate, KeyTTL, Beta, IncreaseRatio, LossThreshold,
Window, MaxKeys. See TaskThrottleControllerSettings comments for details.`,
	)

	EnableOutboundTaskThrottleController = NewGlobalBoolSetting(
		"history.enableOutboundTaskThrottleController",
		false,
		`EnableOutboundTaskThrottleController retries namespace-scoped Nexus caller RPS rejections in memory
through the shared TaskThrottleController. Both this flag and TaskThrottleController.Enabled must be true.`,
	)

	TaskSchedulerEnableRateLimiter = NewGlobalBoolSetting(
		"history.taskSchedulerEnableRateLimiter",
		false,
		`TaskSchedulerEnableRateLimiter indicates if task scheduler rate limiter should be enabled`,
	)
	TaskSchedulerEnableRateLimiterShadowMode = NewGlobalBoolSetting(
		"history.taskSchedulerEnableRateLimiterShadowMode",
		true,
		`TaskSchedulerEnableRateLimiterShadowMode indicates if task scheduler rate limiter should run in shadow mode
i.e. through rate limiter and emit metrics but do not actually block/throttle task scheduling`,
	)
	TaskSchedulerRateLimiterStartupDelay = NewGlobalDurationSetting(
		"history.taskSchedulerRateLimiterStartupDelay",
		5*time.Second,
		`TaskSchedulerRateLimiterStartupDelay is the duration to wait after startup before enforcing task scheduler rate limiting`,
	)
	TaskSchedulerGlobalMaxQPS = NewGlobalIntSetting(
		"history.taskSchedulerGlobalMaxQPS",
		0,
		`TaskSchedulerGlobalMaxQPS is the max qps all task schedulers in the cluster can schedule tasks
If value less or equal to 0, will fall back to TaskSchedulerMaxQPS`,
	)
	TaskSchedulerMaxQPS = NewGlobalIntSetting(
		"history.taskSchedulerMaxQPS",
		0,
		`TaskSchedulerMaxQPS is the max qps task schedulers on a host can schedule tasks
If value less or equal to 0, will fall back to HistoryPersistenceMaxQPS`,
	)
	TaskSchedulerGlobalNamespaceMaxQPS = NewNamespaceIntSetting(
		"history.taskSchedulerGlobalNamespaceMaxQPS",
		0,
		`TaskSchedulerGlobalNamespaceMaxQPS is the max qps all task schedulers in the cluster can schedule tasks for a certain namespace
If value less or equal to 0, will fall back to TaskSchedulerNamespaceMaxQPS`,
	)
	TaskSchedulerNamespaceMaxQPS = NewNamespaceIntSetting(
		"history.taskSchedulerNamespaceMaxQPS",
		0,
		`TaskSchedulerNamespaceMaxQPS is the max qps task schedulers on a host can schedule tasks for a certain namespace
If value less or equal to 0, will fall back to HistoryPersistenceNamespaceMaxQPS`,
	)
	TaskSchedulerInactiveChannelDeletionDelay = NewGlobalDurationSetting(
		"history.taskSchedulerInactiveChannelDeletionDelay",
		time.Hour,
		`TaskSchedulerInactiveChannelDeletionDelay the time delay before a namespace's' channel is removed from the scheduler`,
	)
	TaskSchedulerEnableExecutionQueueScheduler = NewGlobalBoolSetting(
		"history.taskSchedulerEnableExecutionQueueScheduler",
		false,
		`TaskSchedulerEnableExecutionQueueScheduler enables the execution queue scheduler
that processes tasks for contended workflows sequentially to avoid busy workflow errors`,
	)
	TaskSchedulerExecutionQueueSchedulerMaxQueues = NewGlobalIntSetting(
		"history.taskSchedulerExecutionQueueSchedulerMaxQueues",
		500,
		`TaskSchedulerExecutionQueueSchedulerMaxQueues is the maximum number of concurrent per-workflow queues in the execution queue scheduler.
When this limit is reached, new workflows will fall back to the base FIFO scheduler.`,
	)
	TaskSchedulerExecutionQueueSchedulerQueueTTL = NewGlobalDurationSetting(
		"history.taskSchedulerExecutionQueueSchedulerQueueTTL",
		5*time.Second,
		`TaskSchedulerExecutionQueueSchedulerQueueTTL is how long a per-workflow queue goroutine waits idle before exiting.`,
	)

	TaskSchedulerExecutionQueueSchedulerQueueConcurrency = NewGlobalIntSetting(
		"history.taskSchedulerExecutionQueueSchedulerQueueConcurrency",
		2,
		`TaskSchedulerExecutionQueueSchedulerQueueConcurrency is the max number of worker goroutines per workflow queue.
Higher values allow limited parallelism per workflow. Values <= 0 are capped to 1.`,
	)

	TimerTaskBatchSize = NewGlobalIntSetting(
		"history.timerTaskBatchSize",
		100,
		`TimerTaskBatchSize is batch size for timer processor to process tasks`,
	)
	TimerProcessorSchedulerWorkerCount = NewGlobalIntSetting(
		"history.timerProcessorSchedulerWorkerCount",
		512,
		`TimerProcessorSchedulerWorkerCount is the number of workers in the host level task scheduler for timer processor`,
	)
	TimerProcessorSchedulerActiveRoundRobinWeights = NewNamespaceMapSetting(
		"history.timerProcessorSchedulerActiveRoundRobinWeights",
		nil, // actual default is in service/history/configs package
		`TimerProcessorSchedulerActiveRoundRobinWeights is the priority round robin weights used by timer task scheduler for active namespaces`,
	)
	TimerProcessorSchedulerStandbyRoundRobinWeights = NewNamespaceMapSetting(
		"history.timerProcessorSchedulerStandbyRoundRobinWeights",
		nil, // actual default is in service/history/configs package
		`TimerProcessorSchedulerStandbyRoundRobinWeights is the priority round robin weights used by timer task scheduler for standby namespaces`,
	)
	TimerProcessorUpdateAckInterval = NewGlobalDurationSetting(
		"history.timerProcessorUpdateAckInterval",
		30*time.Second,
		`TimerProcessorUpdateAckInterval is update interval for timer processor`,
	)
	TimerProcessorUpdateAckIntervalJitterCoefficient = NewGlobalFloatSetting(
		"history.timerProcessorUpdateAckIntervalJitterCoefficient",
		0.15,
		`TimerProcessorUpdateAckIntervalJitterCoefficient is the update interval jitter coefficient`,
	)
	TimerProcessorMaxPollRPS = NewGlobalIntSetting(
		"history.timerProcessorMaxPollRPS",
		20,
		`TimerProcessorMaxPollRPS is max poll rate per second for timer processor`,
	)
	TimerProcessorMaxPollHostRPS = NewGlobalIntSetting(
		"history.timerProcessorMaxPollHostRPS",
		0,
		`TimerProcessorMaxPollHostRPS is max poll rate per second for all timer processor on a host`,
	)
	TimerProcessorMaxPollInterval = NewGlobalDurationSetting(
		"history.timerProcessorMaxPollInterval",
		5*time.Minute,
		`TimerProcessorMaxPollInterval is max poll interval for timer processor`,
	)
	TimerProcessorMaxPollIntervalJitterCoefficient = NewGlobalFloatSetting(
		"history.timerProcessorMaxPollIntervalJitterCoefficient",
		0.15,
		`TimerProcessorMaxPollIntervalJitterCoefficient is the max poll interval jitter coefficient`,
	)
	TimerProcessorPollBackoffInterval = NewGlobalDurationSetting(
		"history.timerProcessorPollBackoffInterval",
		5*time.Second,
		`TimerProcessorPollBackoffInterval is the poll backoff interval if task redispatcher's size exceeds limit for timer processor`,
	)
	TimerProcessorMaxTimeShift = NewGlobalDurationSetting(
		"history.timerProcessorMaxTimeShift",
		1*time.Second,
		`TimerProcessorMaxTimeShift is the max shift timer processor can have`,
	)
	TimerQueueMaxReaderCount = NewGlobalIntSetting(
		"history.timerQueueMaxReaderCount",
		2,
		`TimerQueueMaxReaderCount is the max number of readers in one multi-cursor timer queue`,
	)
	RetentionTimerJitterDuration = NewGlobalDurationSetting(
		"history.retentionTimerJitterDuration",
		30*time.Minute,
		`RetentionTimerJitterDuration is a time duration jitter to distribute timer from T0 to T0 + jitter duration`,
	)

	MemoryTimerProcessorSchedulerWorkerCount = NewGlobalIntSetting(
		"history.memoryTimerProcessorSchedulerWorkerCount",
		64,
		`MemoryTimerProcessorSchedulerWorkerCount is the number of workers in the task scheduler for in memory timer processor.`,
	)
	MemoryTimerProcessorChasmTimerSchedulerWorkerCount = NewGlobalIntSetting(
		"history.memoryTimerProcessorChasmTimerSchedulerWorkerCount",
		64,
		`MemoryTimerProcessorChasmTimerSchedulerWorkerCount is the number of workers that run CHASM memory timer tasks in
the in memory timer processor.`,
	)

	TransferTaskBatchSize = NewGlobalIntSetting(
		"history.transferTaskBatchSize",
		100,
		`TransferTaskBatchSize is batch size for transferQueueProcessor`,
	)
	TransferProcessorMaxPollRPS = NewGlobalIntSetting(
		"history.transferProcessorMaxPollRPS",
		20,
		`TransferProcessorMaxPollRPS is max poll rate per second for transferQueueProcessor`,
	)
	TransferProcessorMaxPollHostRPS = NewGlobalIntSetting(
		"history.transferProcessorMaxPollHostRPS",
		0,
		`TransferProcessorMaxPollHostRPS is max poll rate per second for all transferQueueProcessor on a host`,
	)
	TransferProcessorSchedulerWorkerCount = NewGlobalIntSetting(
		"history.transferProcessorSchedulerWorkerCount",
		512,
		`TransferProcessorSchedulerWorkerCount is the number of workers in the host level task scheduler for transferQueueProcessor`,
	)
	TransferProcessorSchedulerActiveRoundRobinWeights = NewNamespaceMapSetting(
		"history.transferProcessorSchedulerActiveRoundRobinWeights",
		nil, // actual default is in service/history/configs package
		`TransferProcessorSchedulerActiveRoundRobinWeights is the priority round robin weights used by transfer task scheduler for active namespaces`,
	)
	TransferProcessorSchedulerStandbyRoundRobinWeights = NewNamespaceMapSetting(
		"history.transferProcessorSchedulerStandbyRoundRobinWeights",
		nil, // actual default is in service/history/configs package
		`TransferProcessorSchedulerStandbyRoundRobinWeights is the priority round robin weights used by transfer task scheduler for standby namespaces`,
	)
	TransferProcessorMaxPollInterval = NewGlobalDurationSetting(
		"history.transferProcessorMaxPollInterval",
		1*time.Minute,
		`TransferProcessorMaxPollInterval max poll interval for transferQueueProcessor`,
	)
	TransferProcessorMaxPollIntervalJitterCoefficient = NewGlobalFloatSetting(
		"history.transferProcessorMaxPollIntervalJitterCoefficient",
		0.15,
		`TransferProcessorMaxPollIntervalJitterCoefficient is the max poll interval jitter coefficient`,
	)
	TransferProcessorUpdateAckInterval = NewGlobalDurationSetting(
		"history.transferProcessorUpdateAckInterval",
		30*time.Second,
		`TransferProcessorUpdateAckInterval is update interval for transferQueueProcessor`,
	)
	TransferProcessorUpdateAckIntervalJitterCoefficient = NewGlobalFloatSetting(
		"history.transferProcessorUpdateAckIntervalJitterCoefficient",
		0.15,
		`TransferProcessorUpdateAckIntervalJitterCoefficient is the update interval jitter coefficient`,
	)
	TransferProcessorPollBackoffInterval = NewGlobalDurationSetting(
		"history.transferProcessorPollBackoffInterval",
		5*time.Second,
		`TransferProcessorPollBackoffInterval is the poll backoff interval if task redispatcher's size exceeds limit for transferQueueProcessor`,
	)
	TransferProcessorEnsureCloseBeforeDelete = NewGlobalBoolSetting(
		"history.transferProcessorEnsureCloseBeforeDelete",
		true,
		`TransferProcessorEnsureCloseBeforeDelete means we ensure the execution is closed before we delete it`,
	)
	TransferQueueMaxReaderCount = NewGlobalIntSetting(
		"history.transferQueueMaxReaderCount",
		2,
		`TransferQueueMaxReaderCount is the max number of readers in one multi-cursor transfer queue`,
	)

	OutboundTaskBatchSize = NewGlobalIntSetting(
		"history.outboundTaskBatchSize",
		100,
		`OutboundTaskBatchSize is batch size for outboundQueueFactory`,
	)
	OutboundQueuePendingTaskMaxCount = NewGlobalIntSetting(
		"history.outboundQueuePendingTasksMaxCount",
		10000,
		`The max number of task pending tasks in the outbound queue before stopping loading new tasks into memory. This
limit is in addition to outboundQueuePendingTaskCriticalCount which controls when to unload already loaded tasks but
doesn't prevent loading new tasks. Ideally this max count limit should not be hit and task unloading should happen once
critical count is exceeded. But since queue action is async, we need this hard limit.
`,
	)
	OutboundQueuePendingTaskCriticalCount = NewGlobalIntSetting(
		"history.outboundQueuePendingTaskCriticalCount",
		9000,
		`Max number of pending tasks in the outbound queue before triggering slice splitting and unloading.`,
	)
	OutboundQueueMaxPredicateSize = NewGlobalIntSetting(
		"history.outboundQueueMaxPredicateSize",
		10*1024,
		`The max size of the multi-cursor predicate structure stored in the shard info record for the outbound queue. 0
is considered unlimited. When the predicate size is surpassed for a given scope, the predicate is converted to a
universal predicate, which causes all tasks in the scope's range to eventually be reprocessed without applying any
filtering logic.
`,
	)

	OutboundProcessorMaxPollRPS = NewGlobalIntSetting(
		"history.outboundProcessorMaxPollRPS",
		20,
		`OutboundProcessorMaxPollRPS is max poll rate per second for outboundQueueFactory`,
	)
	OutboundProcessorMaxPollHostRPS = NewGlobalIntSetting(
		"history.outboundProcessorMaxPollHostRPS",
		0,
		`OutboundProcessorMaxPollHostRPS is max poll rate per second for all outboundQueueFactory on a host`,
	)
	OutboundProcessorMaxPollInterval = NewGlobalDurationSetting(
		"history.outboundProcessorMaxPollInterval",
		1*time.Minute,
		`OutboundProcessorMaxPollInterval max poll interval for outboundQueueFactory`,
	)
	OutboundProcessorMaxPollIntervalJitterCoefficient = NewGlobalFloatSetting(
		"history.outboundProcessorMaxPollIntervalJitterCoefficient",
		0.15,
		`OutboundProcessorMaxPollIntervalJitterCoefficient is the max poll interval jitter coefficient`,
	)
	OutboundProcessorUpdateAckInterval = NewGlobalDurationSetting(
		"history.outboundProcessorUpdateAckInterval",
		30*time.Second,
		`OutboundProcessorUpdateAckInterval is update interval for outboundQueueFactory`,
	)
	OutboundProcessorUpdateAckIntervalJitterCoefficient = NewGlobalFloatSetting(
		"history.outboundProcessorUpdateAckIntervalJitterCoefficient",
		0.15,
		`OutboundProcessorUpdateAckIntervalJitterCoefficient is the update interval jitter coefficient`,
	)
	OutboundProcessorPollBackoffInterval = NewGlobalDurationSetting(
		"history.outboundProcessorPollBackoffInterval",
		5*time.Second,
		`OutboundProcessorPollBackoffInterval is the poll backoff interval if task redispatcher's size exceeds limit for outboundQueueFactory`,
	)
	OutboundQueueMaxReaderCount = NewGlobalIntSetting(
		"history.outboundQueueMaxReaderCount",
		4,
		`OutboundQueueMaxReaderCount is the max number of readers in one multi-cursor outbound queue`,
	)
	OutboundQueueGroupLimiterBufferSize = NewDestinationIntSetting(
		"history.outboundQueue.groupLimiter.bufferSize",
		100,
		`OutboundQueueGroupLimiterBufferSize is the max buffer size of the group limiter`,
	)
	OutboundQueueGroupLimiterConcurrency = NewDestinationIntSetting(
		"history.outboundQueue.groupLimiter.concurrency",
		100,
		`OutboundQueueGroupLimiterConcurrency is the concurrency of the group limiter`,
	)
	OutboundQueueHostSchedulerMaxTaskRPS = NewDestinationFloatSetting(
		"history.outboundQueue.hostScheduler.maxTaskRPS",
		100.0,
		`OutboundQueueHostSchedulerMaxTaskRPS is the host scheduler max task RPS`,
	)
	OutboundQueueCircuitBreakerSettings = NewDestinationTypedSetting(
		"history.outboundQueue.circuitBreakerSettings",
		CircuitBreakerSettings{},
		`OutboundQueueCircuitBreakerSettings are circuit breaker settings.
Fields (see gobreaker reference for more details):
- MaxRequests: Maximum number of requests allowed to pass through when it is half-open (default 1).
- Interval (duration): Cyclic period in closed state to clear the internal counts;
  if interval is 0, then it never clears the internal counts (default 0).
- Timeout (duration): Period of open state before changing to half-open state (default 60s).`,
	)
	OutboundStandbyTaskMissingEventsDiscardDelay = NewDestinationDurationSetting(
		"history.outboundQueue.standbyTaskMissingEventsDiscardDelay",
		// This is effectively equivalent to never discarding outbound tasks since it's 290+ years.
		time.Duration(math.MaxInt64),
		`OutboundStandbyTaskMissingEventsDiscardDelay is the equivalent of
StandbyTaskMissingEventsDiscardDelay for outbound standby task processor.`,
	)
	OutboundStandbyTaskMissingEventsDestinationDownErr = NewDestinationBoolSetting(
		"history.outboundQueue.standbyTaskMissingEventsDestinationDownErr",
		true,
		`OutboundStandbyTaskMissingEventsDestinationDownErr enables returning DestinationDownError when
the outbound standby task failed to be processed due to missing events.`,
	)

	VisibilityTaskBatchSize = NewGlobalIntSetting(
		"history.visibilityTaskBatchSize",
		100,
		`VisibilityTaskBatchSize is batch size for visibilityQueueProcessor`,
	)
	VisibilityProcessorMaxPollRPS = NewGlobalIntSetting(
		"history.visibilityProcessorMaxPollRPS",
		20,
		`VisibilityProcessorMaxPollRPS is max poll rate per second for visibilityQueueProcessor`,
	)
	VisibilityProcessorMaxPollHostRPS = NewGlobalIntSetting(
		"history.visibilityProcessorMaxPollHostRPS",
		0,
		`VisibilityProcessorMaxPollHostRPS is max poll rate per second for all visibilityQueueProcessor on a host`,
	)
	VisibilityProcessorSchedulerWorkerCount = NewGlobalIntSetting(
		"history.visibilityProcessorSchedulerWorkerCount",
		512,
		`VisibilityProcessorSchedulerWorkerCount is the number of workers in the host level task scheduler for visibilityQueueProcessor`,
	)
	VisibilityProcessorSchedulerActiveRoundRobinWeights = NewNamespaceMapSetting(
		"history.visibilityProcessorSchedulerActiveRoundRobinWeights",
		nil, // actual default is in service/history/configs package
		`VisibilityProcessorSchedulerActiveRoundRobinWeights is the priority round robin weights by visibility task scheduler for active namespaces`,
	)
	VisibilityProcessorSchedulerStandbyRoundRobinWeights = NewNamespaceMapSetting(
		"history.visibilityProcessorSchedulerStandbyRoundRobinWeights",
		nil, // actual default is in service/history/configs package
		`VisibilityProcessorSchedulerStandbyRoundRobinWeights is the priority round robin weights by visibility task scheduler for standby namespaces`,
	)
	VisibilityProcessorMaxPollInterval = NewGlobalDurationSetting(
		"history.visibilityProcessorMaxPollInterval",
		1*time.Minute,
		`VisibilityProcessorMaxPollInterval max poll interval for visibilityQueueProcessor`,
	)
	VisibilityProcessorMaxPollIntervalJitterCoefficient = NewGlobalFloatSetting(
		"history.visibilityProcessorMaxPollIntervalJitterCoefficient",
		0.15,
		`VisibilityProcessorMaxPollIntervalJitterCoefficient is the max poll interval jitter coefficient`,
	)
	VisibilityProcessorUpdateAckInterval = NewGlobalDurationSetting(
		"history.visibilityProcessorUpdateAckInterval",
		30*time.Second,
		`VisibilityProcessorUpdateAckInterval is update interval for visibilityQueueProcessor`,
	)
	VisibilityProcessorUpdateAckIntervalJitterCoefficient = NewGlobalFloatSetting(
		"history.visibilityProcessorUpdateAckIntervalJitterCoefficient",
		0.15,
		`VisibilityProcessorUpdateAckIntervalJitterCoefficient is the update interval jitter coefficient`,
	)
	VisibilityProcessorPollBackoffInterval = NewGlobalDurationSetting(
		"history.visibilityProcessorPollBackoffInterval",
		5*time.Second,
		`VisibilityProcessorPollBackoffInterval is the poll backoff interval if task redispatcher's size exceeds limit for visibilityQueueProcessor`,
	)
	VisibilityProcessorEnsureCloseBeforeDelete = NewGlobalBoolSetting(
		"history.visibilityProcessorEnsureCloseBeforeDelete",
		false,
		`VisibilityProcessorEnsureCloseBeforeDelete means we ensure the visibility of an execution is closed before we delete its visibility records`,
	)
	VisibilityProcessorEnableCloseWorkflowCleanup = NewNamespaceBoolSetting(
		"history.visibilityProcessorEnableCloseWorkflowCleanup",
		false,
		`VisibilityProcessorEnableCloseWorkflowCleanup to clean up the mutable state after visibility
close task has been processed. Must use Elasticsearch as visibility store, otherwise workflow
data (eg: search attributes) will be lost after workflow is closed.`,
	)
	VisibilityProcessorRelocateAttributesMinBlobSize = NewNamespaceIntSetting(
		"history.visibilityProcessorRelocateAttributesMinBlobSize",
		0,
		`VisibilityProcessorRelocateAttributesMinBlobSize is the minimum size in bytes of memo or search
attributes.`,
	)
	VisibilityQueueMaxReaderCount = NewGlobalIntSetting(
		"history.visibilityQueueMaxReaderCount",
		2,
		`VisibilityQueueMaxReaderCount is the max number of readers in one multi-cursor visibility queue`,
	)

	DisableFetchRelocatableAttributesFromVisibility = NewNamespaceBoolSetting(
		"history.disableFetchRelocatableAttributesFromVisibility",
		false,
		`DisableFetchRelocatableAttributesFromVisibility disables fetching memo and search attributes from
visibility if they were removed from the mutable state`,
	)

	ArchivalTaskBatchSize = NewGlobalIntSetting(
		"history.archivalTaskBatchSize",
		100,
		`ArchivalTaskBatchSize is batch size for archivalQueueProcessor`,
	)
	EnableVisibilityArchivalRecordDeduplication = NewNamespaceBoolSetting(
		"history.enableVisibilityArchivalRecordDeduplication",
		false,
		`EnableVisibilityArchivalRecordDeduplication enables best-effort content-aware visibility archival deduplication for S3 and GCS.
When enabled, the archival store must allow reading object metadata in addition to writing objects.`,
	)
	ArchivalProcessorMaxPollRPS = NewGlobalIntSetting(
		"history.archivalProcessorMaxPollRPS",
		20,
		`ArchivalProcessorMaxPollRPS is max poll rate per second for archivalQueueProcessor`,
	)
	ArchivalProcessorMaxPollHostRPS = NewGlobalIntSetting(
		"history.archivalProcessorMaxPollHostRPS",
		0,
		`ArchivalProcessorMaxPollHostRPS is max poll rate per second for all archivalQueueProcessor on a host`,
	)
	ArchivalProcessorSchedulerWorkerCount = NewGlobalIntSetting(
		"history.archivalProcessorSchedulerWorkerCount",
		512,
		`ArchivalProcessorSchedulerWorkerCount is the number of workers in the host level task scheduler for
archivalQueueProcessor`,
	)
	ArchivalProcessorMaxPollInterval = NewGlobalDurationSetting(
		"history.archivalProcessorMaxPollInterval",
		5*time.Minute,
		`ArchivalProcessorMaxPollInterval max poll interval for archivalQueueProcessor`,
	)
	ArchivalProcessorMaxPollIntervalJitterCoefficient = NewGlobalFloatSetting(
		"history.archivalProcessorMaxPollIntervalJitterCoefficient",
		0.15,
		`ArchivalProcessorMaxPollIntervalJitterCoefficient is the max poll interval jitter coefficient`,
	)
	ArchivalProcessorUpdateAckInterval = NewGlobalDurationSetting(
		"history.archivalProcessorUpdateAckInterval",
		30*time.Second,
		`ArchivalProcessorUpdateAckInterval is update interval for archivalQueueProcessor`,
	)
	ArchivalProcessorUpdateAckIntervalJitterCoefficient = NewGlobalFloatSetting(
		"history.archivalProcessorUpdateAckIntervalJitterCoefficient",
		0.15,
		`ArchivalProcessorUpdateAckIntervalJitterCoefficient is the update interval jitter coefficient`,
	)
	ArchivalProcessorPollBackoffInterval = NewGlobalDurationSetting(
		"history.archivalProcessorPollBackoffInterval",
		5*time.Second,
		`ArchivalProcessorPollBackoffInterval is the poll backoff interval if task redispatcher's size exceeds limit for
archivalQueueProcessor`,
	)
	ArchivalProcessorArchiveDelay = NewGlobalDurationSetting(
		"history.archivalProcessorArchiveDelay",
		5*time.Minute,
		`ArchivalProcessorArchiveDelay is the delay before archivalQueueProcessor starts to process archival tasks`,
	)
	ArchivalBackendMaxRPS = NewGlobalFloatSetting(
		"history.archivalBackendMaxRPS",
		10000.0,
		`ArchivalBackendMaxRPS is the maximum rate of requests per second to the archival backend`,
	)
	ArchivalQueueMaxReaderCount = NewGlobalIntSetting(
		"history.archivalQueueMaxReaderCount",
		2,
		`ArchivalQueueMaxReaderCount is the max number of readers in one multi-cursor archival queue`,
	)

	WorkflowExecutionMaxInFlightUpdates = NewNamespaceIntSetting(
		"history.maxInFlightUpdates",
		10,
		`WorkflowExecutionMaxInFlightUpdates is the max number of updates that can be in-flight (admitted but not yet completed) for any given workflow execution. Set to zero to disable limit.`,
	)
	WorkflowExecutionMaxInFlightUpdatePayloads = NewNamespaceIntSetting(
		"history.maxInFlightUpdatePayloads",
		20*1024*1024,
		`WorkflowExecutionMaxInFlightUpdatePayloads is the max total payload size (in bytes) of in-flight updates (admitted but not yet completed) for any given workflow execution. Set to zero to disable.`,
	)
	WorkflowExecutionMaxTotalUpdates = NewNamespaceIntSetting(
		"history.maxTotalUpdates",
		2000,
		`WorkflowExecutionMaxTotalUpdates is the max number of updates that any given workflow execution can receive. Set to zero to disable.`,
	)
	WorkflowExecutionMaxTotalUpdatesSuggestContinueAsNewThreshold = NewNamespaceFloatSetting(
		"history.maxTotalUpdates.suggestContinueAsNewThreshold",
		0.9,
		`WorkflowExecutionMaxTotalUpdatesSuggestContinueAsNewThreshold is the percentage threshold of total updates that any given workflow execution can receive before suggesting to continue-as-new.`,
	)
	EnableUpdateWithStartRetryOnClosedWorkflowAbort = NewNamespaceBoolSetting(
		"history.enableUpdateWithStartRetryOnClosedWorkflowAbort",
		true,
		`EnableUpdateWithStartRetryOnClosedWorkflowAbort enables retrying Update-with-Start's update if it was aborted by a closing workflow.`,
	)
	EnableUpdateWithStartRetryableErrorOnClosedWorkflowAbort = NewNamespaceBoolSetting(
		"history.enableUpdateWithStartRetryableErrorOnClosedWorkflowAbort",
		true,
		`EnableUpdateWithStartRetryableErrorOnClosedWorkflowAbort enables sending back a retryable status code when the Update-with-Start's update was aborted by a closing workflow.`,
	)

	ReplicatorTaskBatchSize = NewGlobalIntSetting(
		"history.replicatorTaskBatchSize",
		100,
		`ReplicatorTaskBatchSize is batch size for ReplicatorProcessor`,
	)
	ReplicatorMaxSkipTaskCount = NewGlobalIntSetting(
		"history.replicatorMaxSkipTaskCount",
		250,
		`ReplicatorMaxSkipTaskCount is maximum number of tasks that can be skipped during tasks pagination due to not meeting filtering conditions (e.g. missed namespace).`,
	)
	ReplicatorProcessorMaxPollInterval = NewGlobalDurationSetting(
		"history.replicatorProcessorMaxPollInterval",
		1*time.Minute,
		`ReplicatorProcessorMaxPollInterval is max poll interval for ReplicatorProcessor`,
	)
	ReplicatorProcessorMaxPollIntervalJitterCoefficient = NewGlobalFloatSetting(
		"history.replicatorProcessorMaxPollIntervalJitterCoefficient",
		0.15,
		`ReplicatorProcessorMaxPollIntervalJitterCoefficient is the max poll interval jitter coefficient`,
	)
	MaximumBufferedEventsBatch = NewGlobalIntSetting(
		"history.maximumBufferedEventsBatch",
		100,
		`MaximumBufferedEventsBatch is the maximum permissible number of buffered events for any given mutable state.`,
	)
	MaximumBufferedEventsSizeInBytes = NewGlobalIntSetting(
		"history.maximumBufferedEventsSizeInBytes",
		2*1024*1024,
		`MaximumBufferedEventsSizeInBytes is the maximum permissible size of all buffered events for any given mutable
state. The total size is determined by the sum of the size, in bytes, of each HistoryEvent proto.`,
	)
	MaximumEventBatchSizeInBytes = NewGlobalIntSetting(
		"history.maximumEventBatchSizeInBytes",
		0,
		`This is EXPERIMENTAL feature that is under development. Things can break if you use it.
MaximumEventBatchSizeInBytes is the size threshold (in bytes) at which the EventStore rolls the
current in-memory batch and starts a new one. A single oversized event may cause a batch to
exceed this size. A value of 0 disables the check. This value should stay below
system.transactionSizeLimit, since each batch is persisted within a single transaction.`,
	)
	MaximumSignalsPerExecution = NewNamespaceIntSetting(
		"history.maximumSignalsPerExecution",
		10000,
		`MaximumSignalsPerExecution is max number of signals supported by single execution`,
	)
	MaximumRequestIDsPerExecution = NewNamespaceIntSetting(
		"history.maximumRequestIDsPerExecution",
		25,
		`MaximumRequestIDsPerExecution is the hard cap on CHASM start request IDs retained in the execution state
per execution; the oldest are swept beyond this limit. Set to 0 to disable the count cap. Update request IDs are
kept in the CHASM request IDs data node and capped by history.maximumRequestIDsInChasmDataNode instead.`,
	)
	EnableChasmRequestIDDataNode = NewNamespaceBoolSetting(
		"history.enableChasmRequestIDDataNode",
		true,
		`EnableChasmRequestIDDataNode enables recording request IDs in CHASM updates in the request IDs data node.`,
	)
	MaximumRequestIDsInChasmDataNode = NewNamespaceIntSetting(
		"history.maximumRequestIDsInChasmDataNode",
		50,
		`MaximumRequestIDsInChasmDataNode is the maximum number of update request IDs retained per execution in
the CHASM request IDs data node, for UpdateComponent idempotency. Once it is exceeded, the oldest are
dropped until half this many remain, so at least half of it is always kept. It can be higher than
history.maximumRequestIDsPerExecution because the node is only written when an ID is added. Set to 0 to disable
the count cap.`,
	)
	RequestIDMaxAge = NewNamespaceDurationSetting(
		"history.requestIDMaxAge",
		7*24*time.Hour,
		`RequestIDMaxAge is the maximum age of a CHASM-attached request ID used for idempotency. In the
execution state (start request IDs), older request IDs are swept when a new one is added. In the CHASM request IDs
data node (update request IDs), older request IDs are no longer treated as duplicates, and are dropped first when
the node is trimmed. Set to 0 to disable age-based expiry.`,
	)
	ShardUpdateMinInterval = NewGlobalDurationSetting(
		"history.shardUpdateMinInterval",
		5*time.Minute,
		`ShardUpdateMinInterval is the minimal time interval which the shard info can be updated`,
	)
	ShardFirstUpdateInterval = NewGlobalDurationSetting(
		"history.shardFirstUpdateInterval",
		10*time.Second,
		`ShardFirstUpdateInterval is the time interval after which the first shard info update will happen.
		It should be smaller than ShardUpdateMinInterval`,
	)
	ShardUpdateMinTasksCompleted = NewGlobalIntSetting(
		"history.shardUpdateMinTasksCompleted",
		1000,
		`ShardUpdateMinTasksCompleted is the minimum number of tasks which must be completed (across all queues) before the shard info can be updated.
Note that once history.shardUpdateMinInterval amount of time has passed we'll update the shard info regardless of the number of tasks completed.
When the this config is zero or lower we will only update shard info at most once every history.shardUpdateMinInterval.`,
	)
	ShardSyncMinInterval = NewGlobalDurationSetting(
		"history.shardSyncMinInterval",
		5*time.Minute,
		`ShardSyncMinInterval is the minimal time interval which the shard info should be sync to remote`,
	)
	EmitShardLagLog = NewGlobalBoolSetting(
		"history.emitShardLagLog",
		false,
		`EmitShardLagLog whether emit the shard lag log`,
	)
	EmitImmediateQueueBacklogAge = NewGlobalBoolSetting(
		"history.emitImmediateQueueBacklogAge",
		true,
		`EmitImmediateQueueBacklogAge whether to emit shardinfo_immediate_queue_backlog_age, which reads
the oldest task of each immediate queue category that has a backlog`,
	)
	DefaultActivityRetryPolicy = NewNamespaceTypedSetting(
		"history.defaultActivityRetryPolicy",
		retrypolicy.DefaultDefaultRetrySettings,
		`DefaultActivityRetryPolicy represents the out-of-box retry policy for activities. It
applies both when the user has not specified any RetryPolicy and, field by field, to fill
in fields that are unset (or set to their zero value) in an explicit RetryPolicy`,
	)
	DefaultWorkflowRetryPolicy = NewNamespaceTypedSetting(
		"history.defaultWorkflowRetryPolicy",
		retrypolicy.DefaultDefaultRetrySettings,
		`DefaultWorkflowRetryPolicy represents the out-of-box retry policy for unset fields
where the user has set an explicit RetryPolicy, but not specified all the fields`,
	)
	AllowResetWithPendingChildren = NewNamespaceBoolSetting(
		"history.allowResetWithPendingChildren",
		true,
		`Allows resetting of workflows with pending children when set to true`,
	)
	EnableOrphanedChildWorkflowReplacement = NewNamespaceBoolSetting(
		"history.enableOrphanedChildWorkflowReplacement",
		false,
		`Allows a parent to replace an orphaned child only while the current cluster sees its first run with no history after WorkflowExecutionStarted.
The setting is evaluated against the parent namespace.
Enable only after all history hosts that may process child starts in this cluster support orphaned child replacement info; an older host ignores the request field and may permanently record WORKFLOW_ALREADY_EXISTS in the parent history`,
	)
	HistoryMaxAutoResetPoints = NewNamespaceIntSetting(
		"history.historyMaxAutoResetPoints",
		primitives.DefaultHistoryMaxAutoResetPoints,
		`HistoryMaxAutoResetPoints is the key for max number of auto reset points stored in mutableState`,
	)
	EnableParentClosePolicy = NewNamespaceBoolSetting(
		"history.enableParentClosePolicy",
		true,
		`EnableParentClosePolicy whether to  ParentClosePolicy`,
	)
	ParentClosePolicyThreshold = NewNamespaceIntSetting(
		"history.parentClosePolicyThreshold",
		10,
		`ParentClosePolicyThreshold decides that parent close policy will be processed by sys workers(if enabled) if
the number of children greater than or equal to this threshold`,
	)
	NumParentClosePolicySystemWorkflows = NewGlobalIntSetting(
		"history.numParentClosePolicySystemWorkflows",
		1000,
		`NumParentClosePolicySystemWorkflows is key for number of parentClosePolicy system workflows running in total`,
	)
	HistoryThrottledLogRPS = NewGlobalIntSetting(
		"history.throttledLogRPS",
		4,
		`HistoryThrottledLogRPS is the rate limit on number of log messages emitted per second for throttled logger`,
	)
	WorkflowTaskHeartbeatTimeout = NewNamespaceDurationSetting(
		"history.workflowTaskHeartbeatTimeout",
		time.Minute*30,
		`WorkflowTaskHeartbeatTimeout for workflow task heartbeat`,
	)
	WorkflowTaskCriticalAttempts = NewGlobalIntSetting(
		"history.workflowTaskCriticalAttempt",
		10,
		`WorkflowTaskCriticalAttempts is the number of attempts for a workflow task that's regarded as critical`,
	)
	WorkflowTaskRetryMaxInterval = NewGlobalDurationSetting(
		"history.workflowTaskRetryMaxInterval",
		time.Minute*10,
		`WorkflowTaskRetryMaxInterval is the maximum interval added to a workflow task's startToClose timeout for slowing down retry`,
	)
	EnableWorkflowTaskStampIncrementOnFailure = NewGlobalBoolSetting(
		"history.enableWorkflowTaskStampIncrementOnFailure",
		false,
		`EnableWorkflowTaskStampIncrementOnFailure controls whether the workflow task stamp is incremented when a workflow task fails and is rescheduled`,
	)
	DiscardSpeculativeWorkflowTaskMaximumEventsCount = NewGlobalIntSetting(
		"history.discardSpeculativeWorkflowTaskMaximumEventsCount",
		10,
		`If speculative workflow task shipped more than DiscardSpeculativeWorkflowTaskMaximumEventsCount events, it can't be discarded`,
	)
	EnableDropRepeatedWorkflowTaskFailures = NewNamespaceBoolSetting(
		"history.enableDropRepeatedWorkflowTaskFailures",
		false,
		`EnableDropRepeatedWorkflowTaskFailures whether to silently drop repeated workflow task failures`,
	)
	EnableSignalWithStartWorkflowTaskBackoff = NewNamespaceBoolSetting(
		"history.enableSignalWithStartWorkflowTaskBackoff",
		false,
		`EnableSignalWithStartWorkflowTaskBackoff enables SignalWithStart to honor first workflow task backoff.`,
	)
	SendTransientOrSpeculativeWorkflowTaskEvents = NewNamespaceBoolSetting(
		"history.sendTransientOrSpeculativeWorkflowTaskEvents",
		true,
		`SendTransientOrSpeculativeWorkflowTaskEvents controls whether GetWorkflowExecutionHistory returns non-durable transient or speculative workflow task events. Enabled by default but can be disabled per namespace if it causes compatibility problems.`,
	)
	DefaultWorkflowTaskTimeout = NewNamespaceDurationSetting(
		"history.defaultWorkflowTaskTimeout",
		primitives.DefaultWorkflowTaskTimeout,
		`DefaultWorkflowTaskTimeout for a workflow task`,
	)
	SkipReapplicationByNamespaceID = NewNamespaceIDBoolSetting(
		"history.SkipReapplicationByNamespaceID",
		false,
		`SkipReapplicationByNamespaceID is whether skipping a event re-application for a namespace`,
	)
	StandbyTaskReReplicationContextTimeout = NewNamespaceIDDurationSetting(
		"history.standbyTaskReReplicationContextTimeout",
		30*time.Second,
		`StandbyTaskReReplicationContextTimeout is the context timeout for standby task re-replication`,
	)
	MaxBufferedQueryCount = NewGlobalIntSetting(
		"history.MaxBufferedQueryCount",
		1,
		`MaxBufferedQueryCount indicates max buffer query count`,
	)
	MutableStateChecksumGenProbability = NewNamespaceIntSetting(
		"history.mutableStateChecksumGenProbability",
		0,
		`MutableStateChecksumGenProbability is the probability [0-100] that checksum will be generated for mutable state`,
	)
	MutableStateChecksumVerifyProbability = NewNamespaceIntSetting(
		"history.mutableStateChecksumVerifyProbability",
		0,
		`MutableStateChecksumVerifyProbability is the probability [0-100] that checksum will be verified for mutable state`,
	)
	MutableStateChecksumInvalidateBefore = NewGlobalFloatSetting(
		"history.mutableStateChecksumInvalidateBefore",
		0,
		`MutableStateChecksumInvalidateBefore is the epoch timestamp before which all checksums are to be discarded`,
	)

	ReplicationTaskApplyTimeout = NewGlobalDurationSetting(
		"history.ReplicationTaskApplyTimeout",
		20*time.Second,
		`ReplicationTaskApplyTimeout is the context timeout for replication task apply, and for
standby parent-child verification resends`,
	)
	EnableAsyncParentWorkflowResend = NewGlobalBoolSetting(
		"history.enableAsyncParentWorkflowResend",
		false,
		`EnableAsyncParentWorkflowResend controls whether the standby child-to-parent completion
verification resends the parent workflow in the background rather than inline, so the verifying task
is not held for the duration of the cross-cluster sync.`,
	)
	EnableChildWorkflowResend = NewGlobalBoolSetting(
		"history.enableChildWorkflowResend",
		false,
		`EnableChildWorkflowResend controls whether standby parent-to-child first workflow task
verification may resend a missing child workflow in the background from the active cluster. When
disabled, verification remains local-only. StandbyTaskMissingEventsResendDelay plus
ReplicationTaskApplyTimeout should remain below StandbyTaskMissingEventsDiscardDelay.`,
	)
	EnableChildWorkflowCompletionRecovery = NewNamespaceBoolSetting(
		"history.enableChildWorkflowCompletionRecovery",
		true,
		`EnableChildWorkflowCompletionRecovery controls whether an active StartChildExecution task may
refresh a terminal child workflow to recover a completion notification lost while the parent was missing.`,
	)
	WorkflowResendHostMaxInFlight = NewGlobalIntSetting(
		"history.workflowResendHostMaxInFlight",
		16,
		`WorkflowResendHostMaxInFlight caps the total number of asynchronous parent and child workflow
resends that may run concurrently on a history host. Values less than one reject all asynchronous
workflow resends.`,
	)
	ReplicationTaskFetcherParallelism = NewGlobalIntSetting(
		"history.ReplicationTaskFetcherParallelism",
		4,
		`ReplicationTaskFetcherParallelism determines how many go routines we spin up for fetching tasks`,
	)
	ReplicationTaskFetcherAggregationInterval = NewGlobalDurationSetting(
		"history.ReplicationTaskFetcherAggregationInterval",
		2*time.Second,
		`ReplicationTaskFetcherAggregationInterval determines how frequently the fetch requests are sent`,
	)
	ReplicationTaskFetcherTimerJitterCoefficient = NewGlobalFloatSetting(
		"history.ReplicationTaskFetcherTimerJitterCoefficient",
		0.15,
		`ReplicationTaskFetcherTimerJitterCoefficient is the jitter for fetcher timer`,
	)
	ReplicationTaskFetcherErrorRetryWait = NewGlobalDurationSetting(
		"history.ReplicationTaskFetcherErrorRetryWait",
		time.Second,
		`ReplicationTaskFetcherErrorRetryWait is the wait time when fetcher encounters error`,
	)
	ReplicationTaskProcessorErrorRetryWait = NewShardIDDurationSetting(
		"history.ReplicationTaskProcessorErrorRetryWait",
		1*time.Second,
		`ReplicationTaskProcessorErrorRetryWait is the initial retry wait when we see errors in applying replication tasks`,
	)
	ReplicationTaskProcessorErrorRetryBackoffCoefficient = NewShardIDFloatSetting(
		"history.ReplicationTaskProcessorErrorRetryBackoffCoefficient",
		1.2,
		`ReplicationTaskProcessorErrorRetryBackoffCoefficient is the retry wait backoff time coefficient`,
	)
	ReplicationTaskProcessorErrorRetryMaxInterval = NewShardIDDurationSetting(
		"history.ReplicationTaskProcessorErrorRetryMaxInterval",
		5*time.Second,
		`ReplicationTaskProcessorErrorRetryMaxInterval is the retry wait backoff max duration`,
	)
	ReplicationTaskProcessorErrorRetryMaxAttempts = NewShardIDIntSetting(
		"history.ReplicationTaskProcessorErrorRetryMaxAttempts",
		80,
		`ReplicationTaskProcessorErrorRetryMaxAttempts is the max retry attempts for applying replication tasks`,
	)
	ReplicationTaskProcessorErrorRetryExpiration = NewShardIDDurationSetting(
		"history.ReplicationTaskProcessorErrorRetryExpiration",
		5*time.Minute,
		`ReplicationTaskProcessorErrorRetryExpiration is the max retry duration for applying replication tasks`,
	)
	ReplicationTaskProcessorNoTaskInitialWait = NewShardIDDurationSetting(
		"history.ReplicationTaskProcessorNoTaskInitialWait",
		2*time.Second,
		`ReplicationTaskProcessorNoTaskInitialWait is the wait time when not ask is returned`,
	)
	ReplicationTaskProcessorCleanupInterval = NewShardIDDurationSetting(
		"history.ReplicationTaskProcessorCleanupInterval",
		1*time.Minute,
		`ReplicationTaskProcessorCleanupInterval determines how frequently the cleanup replication queue`,
	)
	ReplicationTaskProcessorCleanupJitterCoefficient = NewShardIDFloatSetting(
		"history.ReplicationTaskProcessorCleanupJitterCoefficient",
		0.15,
		`ReplicationTaskProcessorCleanupJitterCoefficient is the jitter for cleanup timer`,
	)
	ReplicationTaskProcessorHostQPS = NewGlobalFloatSetting(
		"history.ReplicationTaskProcessorHostQPS",
		1500,
		`ReplicationTaskProcessorHostQPS is the qps of task processing rate limiter on host level`,
	)
	ReplicationTaskProcessorShardQPS = NewGlobalFloatSetting(
		"history.ReplicationTaskProcessorShardQPS",
		30,
		`ReplicationTaskProcessorShardQPS is the qps of task processing rate limiter on shard level`,
	)
	ReplicationEnableDLQMetrics = NewGlobalBoolSetting(
		"history.ReplicationEnableDLQMetrics",
		true,
		`ReplicationEnableDLQMetrics is the flag to emit DLQ metrics`,
	)
	ReplicationDLQMaxRetryAttempts = NewGlobalIntSetting(
		"history.ReplicationDLQMaxRetryAttempts",
		0,
		`ReplicationDLQMaxRetryAttempts is the maximum number of failed attempts to enqueue a replication task to the DLQ before discarding it. Set to 0 to retry indefinitely. Discarding a task may cause replication data loss.`,
	)
	ReplicationEnableUpdateWithNewTaskMerge = NewGlobalBoolSetting(
		"history.ReplicationEnableUpdateWithNewTaskMerge",
		false,
		`ReplicationEnableUpdateWithNewTaskMerge is the flag controlling whether replication task merging logic
should be enabled for non continuedAsNew workflow UpdateWithNew case.`,
	)
	ReplicationMultipleBatches = NewGlobalBoolSetting(
		"history.ReplicationMultipleBatches",
		false,
		`ReplicationMultipleBatches is the flag to enable replication of multiple history event batches`,
	)
	ValidateReplicationTaskSourceCluster = NewGlobalBoolSetting(
		"history.validateReplicationTaskSourceCluster",
		true,
		`ValidateReplicationTaskSourceCluster controls whether inbound workflow replication tasks are accepted only from clusters in the namespace cluster list.`,
	)
	ReplicationTaskConverterLowPriorityLockMaxAttempts = NewGlobalIntSetting(
		"history.ReplicationTaskConverterLowPriorityLockMaxAttempts",
		3,
		`ReplicationTaskConverterLowPriorityLockMaxAttempts is the number of busy-workflow conversion failures using
a low priority workflow lock before subsequent stream sender conversion attempts use a high priority lock.`,
	)
	HistoryTaskDLQEnabled = NewGlobalBoolSetting(
		"history.TaskDLQEnabled",
		true,
		`HistoryTaskDLQEnabled enables the history task DLQ. This applies to internal tasks like transfer and timer tasks.`,
	)
	HistoryTaskDLQUnexpectedErrorAttempts = NewGlobalIntSetting(
		"history.TaskDLQUnexpectedErrorAttempts",
		70, // 70 attempts takes about an hour
		`HistoryTaskDLQUnexpectedErrorAttempts is the number of task execution attempts before sending the task to DLQ.`,
	)
	HistoryTaskDLQInternalErrors = NewGlobalBoolSetting(
		"history.TaskDLQInternalErrors",
		false,
		`HistoryTaskDLQInternalErrors causes history task processing to send tasks failing with serviceerror.Internal to
the dlq (or will drop them if not enabled)`,
	)
	HistoryTaskDLQErrorRules = NewGlobalTypedSettingWithConverter(
		"history.TaskDLQErrorRules",
		ConvertTaskDLQErrorRules,
		nil,
		`HistoryTaskDLQErrorRules is a list of rules. A task whose processing error matches any rule is sent to DLQ.`,
	)

	MaxLocalParentWorkflowVerificationDuration = NewGlobalDurationSetting(
		"history.maxLocalParentWorkflowVerificationDuration",
		5*time.Minute,
		`MaxLocalParentWorkflowVerificationDuration controls the maximum duration to verify on the local cluster before requesting to resend parent workflow.`,
	)

	ReplicationStreamSyncStatusDuration = NewGlobalDurationSetting(
		"history.ReplicationStreamSyncStatusDuration",
		1*time.Second,
		`ReplicationStreamSyncStatusDuration sync replication status duration`,
	)
	ReplicationProcessorSchedulerQueueSize = NewGlobalIntSetting(
		"history.ReplicationProcessorSchedulerQueueSize",
		128,
		`ReplicationProcessorSchedulerQueueSize is the replication task executor queue size`,
	)
	ReplicationProcessorSchedulerWorkerCount = NewGlobalIntSetting(
		"history.ReplicationProcessorSchedulerWorkerCount",
		512,
		`ReplicationProcessorSchedulerWorkerCount is the replication task executor worker count`,
	)
	ReplicationLowPriorityProcessorSchedulerWorkerCount = NewGlobalIntSetting(
		"history.ReplicationLowPriorityProcessorSchedulerWorkerCount",
		128,
		`ReplicationLowPriorityProcessorSchedulerWorkerCount is the low priority replication task executor worker count`,
	)
	ReplicationLowPriorityTaskParallelism = NewGlobalIntSetting(
		"history.ReplicationLowPriorityTaskParallelism",
		1,
		`ReplicationLowPriorityTaskParallelism is the number of executions' low priority replication tasks that can be processed in parallel`,
	)

	EnableReplicationContinueAsNewHistoryBatching = NewGlobalBoolSetting(
		"history.enableReplicationContinueAsNewHistoryBatching",
		false,
		`EnableReplicationContinueAsNewHistoryBatching writes the current run's closing history batch together with the successor's opening batch during state-based replication.`,
	)
	EnableReplicationTaskBatching = NewGlobalBoolSetting(
		"history.EnableReplicationTaskBatching",
		false,
		`EnableReplicationTaskBatching is a feature flag for batching replicate history event task`,
	)
	EnableReplicationTaskTieredProcessing = NewGlobalBoolSetting(
		"history.EnableReplicationTaskTieredProcessing",
		false,
		`EnableReplicationTaskTieredProcessing is a feature flag for enabling tiered replication task processing stack`,
	)
	EnableReplicationReaderGroup = NewGlobalBoolSetting(
		"history.EnableReplicationReaderGroup",
		false,
		`EnableReplicationReaderGroup routes replication stream reader-state handling through the
replicationReaderGroup abstraction, a refactor of the per-priority cursor arithmetic in the
stream sender. Behavior is unchanged; this flag exists to allow a safe rollout of the
refactored path. Changing it restarts replication streams.`,
	)
	ReplicationStreamReadBufferSize = NewGlobalIntSetting(
		"history.ReplicationStreamReadBufferSize",
		0,
		`ReplicationStreamReadBufferSize is the per-shard capacity, in tasks, of the read-through
buffer over the replication task queue's tip. All replication stream senders on a shard (every
remote cluster, every priority lane) scan the same queue; the buffer lets those overlapping
scans share one persistence read, with only readers below the buffered range falling through
to persistence. The buffer holds slim queue rows (task metadata, not event payloads).
0 disables the buffer.`,
	)
	ReplicationStreamSenderHighPriorityQPS = NewGlobalIntSetting(
		"history.ReplicationStreamSenderHighPriorityQPS",
		100,
		`Maximum number of high priority replication tasks that can be sent per second per shard`,
	)
	ReplicationStreamSenderLowPriorityQPS = NewGlobalIntSetting(
		"history.ReplicationStreamSenderLowPriorityQPS",
		100,
		`Maximum number of low priority replication tasks that can be sent per second per shard`,
	)
	EnableReplicationGradualConnect = NewGlobalBoolSetting(
		"history.enableReplicationGradualConnect",
		false,
		`Controls whether replication stream senders honor gradual-connect ramps.`,
	)
	ReplicationStreamEventLoopRetryMaxAttempts = NewGlobalIntSetting(
		"history.ReplicationStreamEventLoopRetryMaxAttempts",
		100, // 0 means retry forever
		`Max attempts for retrying replication stream event loop`,
	)
	ReplicationReceiverMaxOutstandingTaskCount = NewGlobalIntSetting(
		"history.ReplicationReceiverMaxOutstandingTaskCount",
		500,
		`Maximum number of outstanding tasks allowed for a single shard in the stream receiver`,
	)
	ReplicationReceiverSlowSubmissionLatencyThreshold = NewGlobalDurationSetting(
		"history.ReplicationReceiverSubmissionLatencyThreshold",
		1*time.Second,
		`Scheduler latency threshold for recording slow scheduler submission`,
	)
	ReplicationReceiverSlowSubmissionWindow = NewGlobalDurationSetting(
		"history.ReplicationReceiverSlowSubmissionWindow",
		10*time.Second,
		`Time window within which a slow submission will pause replication flow control`,
	)
	EnableReplicationReceiverSlowSubmissionFlowControl = NewGlobalBoolSetting(
		"history.EnableReplicationReceiverSlowSubmissionFlowControl",
		false,
		`Enable slow submission flow control check in replication receiver`,
	)
	ReplicationResendMaxBatchCount = NewGlobalIntSetting(
		"history.ReplicationResendMaxBatchCount",
		10,
		`Maximum number of resend events batch for a single replication request`,
	)
	ReplicationProgressCacheMaxSize = NewGlobalIntSetting(
		"history.ReplicationProgressCacheMaxSize",
		128000,
		`ReplicationProgressCacheMaxSize is the maximum accounted payload size in bytes of the replication progress cache per history host. The size is checked every minute. Changes recreate the cache without a restart, discarding cached progress`,
	)
	ReplicationProgressCacheTTL = NewGlobalDurationSetting(
		"history.ReplicationProgressCacheTTL",
		time.Hour,
		`ReplicationProgressCacheTTL is TTL of replication progress cache`,
	)
	ReplicationStreamSendEmptyTaskDuration = NewGlobalDurationSetting(
		"history.ReplicationStreamSendEmptyTaskDuration",
		time.Minute,
		`ReplicationStreamSendEmptyTaskDuration is the interval to sync status when there is no replication task`,
	)
	ReplicationStreamReceiverLivenessMultiplier = NewGlobalIntSetting(
		"history.ReplicationReceiverLivenessMultiplier",
		3,
		"ReplicationStreamSendEmptyTask is the multiplier of liveness check interval on stream receiver",
	)
	ReplicationStreamSenderLivenessMultiplier = NewGlobalIntSetting(
		"history.ReplicationStreamSenderLivenessMultiplier",
		10,
		"ReplicationStreamSenderLivenessMultiplier is the multiplier of liveness check interval on stream sender",
	)
	ReplicationStreamMaxLifetime = NewGlobalDurationSetting(
		"history.ReplicationStreamMaxLifetime",
		0,
		`ReplicationStreamMaxLifetime, if greater than 0, bounds how long a single replication
stream may live before the stream receiver gracefully recycles it (stops it, after which the
stream receiver monitor reopens a fresh stream). A jitter is applied to spread recycling across
streams. This lets proxies (e.g. Envoy) gracefully drain connections that would otherwise be
pinned open indefinitely by endless replication streams. 0 disables the max lifetime (default).`,
	)
	ReplicationStreamMaxLifetimeJitter = NewGlobalFloatSetting(
		"history.ReplicationStreamMaxLifetimeJitter",
		0.1,
		`ReplicationStreamMaxLifetimeJitter is the +/- jitter coefficient applied to
ReplicationStreamMaxLifetime so that streams sharing a connection do not all recycle at the same
time (mirrors gRPC MaxConnectionAge's +/-10% jitter). Values outside [0, 1] are clamped.`,
	)
	HistoryReplicationRateLimiter = NewNamespaceTypedSettingWithConverter(
		"history.EnableHistoryReplicationRateLimiter",
		convertHistoryReplicationRateLimiterSettings,
		HistoryReplicationRateLimiterSettings{},
		`HistoryReplicationRateLimiter controls the rate limiter on history events appended by replication. Enabled turns it
on and Scope, which is required, selects the appends it applies to: "all" or "openForceReplication". A bool value is
also accepted and applies to all appends. An invalid value disables the rate limiter.`,
	)
	ReplicationEnableRateLimit = NewGlobalBoolSetting(
		"history.ReplicationEnableRateLimit",
		true,
		`ReplicationEnableRateLimit is the feature flag to enable replication global rate limiter`,
	)
	ReplicationEnableRateLimitShadowMode = NewGlobalBoolSetting(
		"history.ReplicationEnableRateLimitShadowMode",
		false,
		`ReplicationEnableRateLimitShadowMode enables shadow mode for replication rate limiter (emit metrics only, no throttling)`,
	)
	ReplicationStreamSenderErrorRetryWait = NewGlobalDurationSetting(
		"history.ReplicationStreamSenderErrorRetryWait",
		1*time.Second,
		`ReplicationStreamSenderErrorRetryWait is the initial retry wait when we see errors in sending replication tasks`,
	)
	ReplicationStreamSenderErrorRetryBackoffCoefficient = NewGlobalFloatSetting(
		"history.ReplicationStreamSenderErrorRetryBackoffCoefficient",
		1.2,
		`ReplicationStreamSenderErrorRetryBackoffCoefficient is the retry wait backoff time coefficient`,
	)
	ReplicationStreamSenderErrorRetryMaxInterval = NewGlobalDurationSetting(
		"history.ReplicationStreamSenderErrorRetryMaxInterval",
		3*time.Second,
		`ReplicationStreamSenderErrorRetryMaxInterval is the retry wait backoff max duration`,
	)
	ReplicationStreamSenderErrorRetryMaxAttempts = NewGlobalIntSetting(
		"history.ReplicationStreamSenderErrorRetryMaxAttempts",
		80,
		`ReplicationStreamSenderErrorRetryMaxAttempts is the max retry attempts for sending replication tasks`,
	)
	ReplicationStreamSenderErrorRetryExpiration = NewGlobalDurationSetting(
		"history.ReplicationStreamSenderErrorRetryExpiration",
		3*time.Minute,
		`ReplicationStreamSenderErrorRetryExpiration is the max retry duration for sending replication tasks`,
	)
	ReplicationStreamSenderSkipStuckTask = NewGlobalBoolSetting(
		"history.ReplicationStreamSenderSkipStuckTask",
		false,
		`ReplicationStreamSenderSkipStuckTask, when true, logs, emits a metric, and skips a task after conversion exhausts retries with an explicitly identified unknown task type, unsupported task type during serialization, or missing event/version in the source version histories. Other conversion errors and replication stream send errors fail the stream without skipping the task.`,
	)
	ReplicationExecutableTaskErrorRetryWait = NewGlobalDurationSetting(
		"history.ReplicationExecutableTaskErrorRetryWait",
		1*time.Second,
		`ReplicationExecutableTaskErrorRetryWait is the initial retry wait when we see errors in executing replication tasks`,
	)
	ReplicationExecutableTaskErrorRetryBackoffCoefficient = NewGlobalFloatSetting(
		"history.ReplicationExecutableTaskErrorRetryBackoffCoefficient",
		1.2,
		`ReplicationExecutableTaskErrorRetryBackoffCoefficient is the retry wait backoff time coefficient`,
	)
	ReplicationExecutableTaskErrorRetryMaxInterval = NewGlobalDurationSetting(
		"history.ReplicationExecutableTaskErrorRetryMaxInterval",
		5*time.Second,
		`ReplicationExecutableTaskErrorRetryMaxInterval is the retry wait backoff max duration`,
	)
	ReplicationExecutableTaskErrorRetryMaxAttempts = NewGlobalIntSetting(
		"history.ReplicationExecutableTaskErrorRetryMaxAttempts",
		80,
		`ReplicationExecutableTaskErrorRetryMaxAttempts is the max retry attempts for executing replication tasks`,
	)
	ReplicationExecutableTaskErrorRetryExpiration = NewGlobalDurationSetting(
		"history.ReplicationExecutableTaskErrorRetryExpiration",
		10*time.Minute,
		`ReplicationExecutableTaskErrorRetryExpiration is the max retry duration for executing replication tasks`,
	)
	WorkflowIdReuseMinimalInterval = NewNamespaceDurationSetting(
		"history.workflowIdReuseMinimalInterval",
		1*time.Second,
		`WorkflowIdReuseMinimalInterval is used for timing how soon users can create new workflow with the same workflow ID.`,
	)
	EnableWorkflowIdReuseStartTimeValidation = NewNamespaceBoolSetting(
		"history.enableWorkflowIdReuseStartTimeValidation",
		false,
		`If true, validate the start time of the old workflow is older than WorkflowIdReuseMinimalInterval when reusing workflow ID.`,
	)
	EnableResetWorkflowRequestIDDeduplication = NewNamespaceBoolSetting(
		"history.enableResetWorkflowRequestIdDeduplication",
		true,
		`If true, the run created by ResetWorkflowExecution is tagged with the reset request's ID, so a retry
with the same request ID returns the existing reset run instead of creating another one. If false, the
reset run inherits the request ID of the original run's start. This config exists to safely rollback to the old
behavior, and will be removed in the future.`,
	)
	EnableSignalWithStartRequestIDDeduplication = NewNamespaceBoolSetting(
		"history.enableSignalWithStartRequestIdDeduplication",
		true,
		`If true, a SignalWithStartWorkflowExecution retry whose request ID was already handled by the
current run returns that run instead of starting a second one, and reports Started=true when that
request ID created the run (matching StartWorkflowExecution).`,
	)
	EnableSyncReplication = NewNamespaceBoolSetting(
		"history.enableSyncReplication",
		false,
		`EnableSyncReplication enables synchronous ("sync + hold") replication for requests that ask for it
through the __temporal_replication header: the consumers of a tagged transition (client response, task
dispatch) are held until the passive cluster confirms it has the transition. Requires transition history.`,
	)
	SyncReplicationPassiveHealthy = NewNamespaceBoolSetting(
		"history.syncReplicationPassiveHealthy",
		true,
		`SyncReplicationPassiveHealthy is the control plane's view of the passive replica's health for sync
replication. When false, new sync starts are rejected before commit (OnUnavailable=FAIL) or started with
asynchronous replication (OnUnavailable=ASYNC). Request-id dedupe still happens first.`,
	)
	SyncReplicationDefaultTimeout = NewNamespaceDurationSetting(
		"history.syncReplicationDefaultTimeout",
		2*time.Second,
		`SyncReplicationDefaultTimeout is the barrier deadline used when a sync replication request does not set one.`,
	)
	EnableSyncReplicationUpdates = NewNamespaceBoolSetting(
		"history.enableSyncReplicationUpdates",
		false,
		`EnableSyncReplicationUpdates makes UpdateWorkflowExecution / PollWorkflowExecutionUpdate /
UpdateWithStart honor the __temporal_replication header in the update's input: the update's acceptance
and completion are tagged, and the response is held until the passive confirms the stage it reports.
Requires history.enableSyncReplication.`,
	)
	SyncReplicationUpdateHoldsWorkflowTask = NewNamespaceBoolSetting(
		"history.syncReplicationUpdateHoldsWorkflowTask",
		true,
		`SyncReplicationUpdateHoldsWorkflowTask: when true, the next workflow task of a run is held until the
latest accept/complete transition of each replicated update is confirmed (like activity completions).`,
	)
	SyncReplicationReleaseHeldAsAsync = NewNamespaceBoolSetting(
		"history.syncReplicationReleaseHeldAsAsync",
		false,
		`SyncReplicationReleaseHeldAsAsync is the OPERATOR escape hatch for a permanently lost passive in FAIL mode: when
true, every held sync replication barrier of the namespace (start, activity/child/signal/update/close holds and their
pending replies) is released DURABLY as async: the active writes the barrier's async_released marker (monotonic: turning
the switch off again never re-holds a released barrier), emits sync_replication_operator_async_release and logs
operator.async_release. Replies report async_fallback.`,
	)
	SyncReplicationUpdateReapplyOntoClosed = NewNamespaceStringSetting(
		"history.syncReplicationUpdateReapplyOntoClosed",
		"drop",
		`SyncReplicationUpdateReapplyOntoClosed (decision UPD-6): what conflict-resolution reapply does with an
UNCONFIRMED replicated update from the losing branch. Onto a RUNNING winner it is always reapplied (dedupe by update id,
UPD-5). Onto a CLOSED winner: "drop" (default, option C) skips it (metric sync_replication_update_reapply_dropped) and
never resets/reopens the closed run; "reapply" keeps vanilla behaviour (resets the closed winner to run it, option A).`,
	)
	SyncReplicationEnsureRPCTimeout = NewNamespaceDurationSetting(
		"history.syncReplicationEnsureRPCTimeout",
		2*time.Second,
		`SyncReplicationEnsureRPCTimeout bounds one EnsureReplicated call from a task executor gate.`,
	)
	SyncReplicationServerCompletesBarrier = NewNamespaceBoolSetting(
		"history.syncReplicationServerCompletesBarrier",
		true,
		`SyncReplicationServerCompletesBarrier (SDK-5): the server completes the AwaitReplicated barrier activity
("__temporal_replication_barrier") itself once its scheduling is confirmed, instead of dispatching a no-op to a
worker. No activity poller is needed and no worker round trip is paid; the reacting workflow task is not held a
second time (everything before the barrier is already confirmed).`,
	)
	SyncReplicationPassiveReleaseFromMark = NewNamespaceBoolSetting(
		"history.syncReplicationPassiveReleaseFromMark",
		true,
		`SyncReplicationPassiveReleaseFromMark lets a NON-active member release its local readers (close visibility,
long-poll masking) from the active's durable per-member mark (ReplicationBarrier.confirmed_clusters), and send re-mark
hints when the mark does not cover its view. Default true (the P_mark_f trace was the SRV-7 precondition, not the mark).
Safe only under SRV-7: every history host of EVERY member cluster has applied a membership change before catch-up,
failover eligibility, or teardown. Set false to make non-active members never release from the mark (with three or
more members their local readers then stay held; with two, the receiving-side rule applies). The active's own gates
and replies are unaffected.`,
	)
	SyncReplicationChildInheritsParent = NewNamespaceBoolSetting(
		"history.syncReplicationChildInheritsParent",
		true,
		`SyncReplicationChildInheritsParent (decision PC-1): a StartChildWorkflow command of a sync-replicated
parent that does not mention replication in its header is replicated with the parent's mode (the child's
start is a sync start, its close is held, the parent's reaction is held). A header with mode "async" opts out.`,
	)
	EnableSyncReplicationSignals = NewNamespaceBoolSetting(
		"history.enableSyncReplicationSignals",
		false,
		`EnableSyncReplicationSignals makes signals that carry the __temporal_replication header replicated (phase 2,
also requires history.enableSyncReplication): SignalWorkflowExecution, the signal of a SignalWithStart that signals an
existing run, SignalExternalWorkflowExecution commands with the header, and RequestCancelExternal issued by a sync-started
run. The response (and the workflow task that delivers the signal) is held until the passive confirms the signal.
It also makes losing-branch signal reapply dedupe by signal request id.`,
	)
	SyncReplicationSignalPauseAdmit = NewNamespaceBoolSetting(
		"history.syncReplicationSignalPauseAdmit",
		true,
		`SyncReplicationSignalPauseAdmit (TLA rule pauseAdmit + fifoAdmit, SURF-W-PAUSEADMIT): a replicated signal that
arrives while the run has a scheduled workflow task whose dispatch is held by the signal barrier waits, uncommitted and
without the workflow lock, in a per-workflow FIFO until that task is dispatched (or the hold is released otherwise), so a
continuous stream of replicated signals cannot keep moving the held task's barrier target. Bounded by the signal's own
timeout; on expiry the signal is rejected before commit with ReplicationBusy (retryable, not written).`,
	)
	SyncReplicationSignalPauseFastReschedule = NewNamespaceBoolSetting(
		"history.syncReplicationSignalPauseFastReschedule",
		true,
		`SyncReplicationSignalPauseFastReschedule (SURF-W-PAUSE-PERF): when a barrier of a workflow with replicated signals
queued by pauseAdmit is confirmed, re-drive the namespace's held tasks immediately (at most every 25ms) instead of
waiting for the 1s-debounced namespace rescheduler.`,
	)
	EnableSyncReplicationClientOps = NewNamespaceBoolSetting(
		"history.enableSyncReplicationClientOps",
		true,
		`EnableSyncReplicationClientOps (surface-client) makes client writes that carry the temporal-replication request
header replicated (also requires history.enableSyncReplication): RequestCancelWorkflowExecution, TerminateWorkflowExecution,
ResetWorkflowExecution, UpdateWorkflowExecutionOptions, RespondActivityTask{Completed,Failed,Canceled}[ById], and the
replication-consistent DescribeWorkflowExecution. The reply is held until the passive confirms the write. Default true: the
behavior is opted into per call by the header; this is a kill switch (false: the header is ignored, status none).`,
	)
	SyncReplicationSignalInFlightPolicy = NewNamespaceStringSetting(
		"history.syncReplicationSignalInFlightPolicy",
		"wait",
		`SyncReplicationSignalInFlightPolicy selects what a replicated signal does when a workflow task is in flight (the
signal is buffered and the workflow cannot replicate until that task finishes): "wait" (default) commits it and waits for
the flush, then confirms; "reject" rejects it before commit with a retryable ResourceExhausted (ReplicationBusy:).`,
	)
	EnableCrossRunRequestIDDedup = NewNamespaceBoolSetting(
		"history.enableCrossRunRequestIDDedup",
		false,
		`If true, a workflow start retry with the same request ID returns the run it created even when
it is no longer current. Run IDs of started workflows are derived from the request ID instead of being
random.`,
	)
	BusinessIDReuseRate = NewNamespaceIntSetting(
		"history.businessIDReuseRate",
		0,
		`BusinessIDReuseRate limits the rate of new execution creation per
(namespace, businessID, archetype) tuple on a single history host. 0 = disabled (default).`,
	)
	BusinessIDReuseBurstRatio = NewNamespaceFloatSetting(
		"history.businessIDReuseBurstRatio",
		1.0,
		`BusinessIDReuseBurstRatio is the burst-to-rate ratio for the per-(namespace, businessID, archetype)
start rate limiter. Burst = max(1, int(rps * ratio)). Default 1.0 (no burst above rate).`,
	)
	BusinessIDReuseLimiterCacheSize = NewGlobalIntSetting(
		"history.businessIDReuseLimiterCacheSize",
		10000,
		`BusinessIDReuseLimiterCacheSize is the max number of per-(namespace, businessID, archetype) rate limiters
cached on a single history shard. Requires service restart to take effect.`,
	)
	BusinessIDReuseLimiterCacheTTL = NewGlobalDurationSetting(
		"history.businessIDReuseLimiterCacheTTL",
		60*time.Second,
		`BusinessIDReuseLimiterCacheTTL is the TTL for per-(namespace, businessID, archetype) rate limiter cache entries.
Requires service restart to take effect.`,
	)
	HealthPersistenceLatencyFailure = NewGlobalFloatSetting(
		"history.healthPersistenceLatencyFailure",
		500,
		"History service health check on persistence average latency (millisecond) threshold",
	)
	HealthPersistenceErrorRatio = NewGlobalFloatSetting(
		"history.healthPersistenceErrorRatio",
		0.90,
		"History service health check on persistence error ratio",
	)
	HealthRPCLatencyFailure = NewGlobalFloatSetting(
		"history.healthRPCLatencyFailure",
		500,
		"History service health check on RPC average latency (millisecond) threshold",
	)
	HealthRPCErrorRatio = NewGlobalFloatSetting(
		"history.healthRPCErrorRatio",
		0.90,
		"History service health check on RPC error ratio",
	)
	HealthHistoryInitializationTime = NewGlobalDurationSetting(
		"history.healthHistoryInitializationTime",
		60*time.Second,
		"gRPC health server NOT_SERVING will be suppressed from DeepHealthCheck for this long")
	SendRawHistoryBetweenInternalServices = NewGlobalBoolSetting(
		"history.sendRawHistoryBetweenInternalServices",
		false,
		`SendRawHistoryBetweenInternalServices is whether to send raw history events between internal temporal services`,
	)
	// SendRawHistoryBytesToMatchingService controls which field is used when sending raw history
	// from history service to matching service. IMPORTANT: Only enable this flag after all services
	// (history, matching, frontend) are upgraded to a version that supports this feature.
	// NOTE: This flag only has effect when SendRawHistoryBetweenInternalServices is also enabled.
	// If SendRawHistoryBetweenInternalServices is false, this flag is ignored.
	SendRawHistoryBytesToMatchingService = NewGlobalBoolSetting(
		"history.sendRawHistoryBytesToMatchingService",
		false,
		`SendRawHistoryBytesToMatchingService controls whether to use the new raw_history_bytes field (21) instead of raw_history field (20) when sending history to matching service. Only enable after all services are upgraded. NOTE: This flag only has effect when SendRawHistoryBetweenInternalServices is also enabled.`,
	)

	EnableChasm = NewNamespaceBoolSetting(
		"history.enableChasm",
		true,
		"Use real chasm tree implementation instead of the noop one",
	)
	EnableCHASMSkipPersistence = NewNamespaceBoolSetting(
		"history.enableCHASMSkipPersistence",
		false,
		`EnableCHASMSkipPersistence controls whether CHASM CloseTransaction omits nodes whose serialized data is unchanged.
This optimization should only be enabled after every cluster that may receive CHASM replication supports invalidating
hydrated ancestor components when applying child-node mutations.`,
	)

	EnableCHASMSkipCleanUpdates = NewNamespaceBoolSetting(
		"history.enableCHASMSkipCleanUpdates",
		false,
		`EnableCHASMSkipCleanUpdates controls whether a CHASM UpdateComponent call skips persisting a non-workflow
execution when the update made no durable change, e.g. because it only changed ephemeral components or didn't change
anything.`,
	)
	VerifyCHASMSkipCleanUpdates = NewNamespaceBoolSetting(
		"history.verifyCHASMSkipCleanUpdates",
		false,
		`VerifyCHASMSkipCleanUpdates makes a CHASM UpdateComponent call that would skip persisting a clean update persist
it anyway, and log a failed assertion ("CHASM transaction judged clean has changes to persist") if the write changes
anything that skipping it would have dropped. It takes precedence over history.enableCHASMSkipCleanUpdates, and costs a
copy of the execution info and state per transaction of a non-workflow execution.
This setting is temporary, for the rollout of history.enableCHASMSkipCleanUpdates: turn it on first, and turn on the
skip only after it has run for a while without logging that assertion. Functional tests run with it on. It will be
removed once the skip is enabled by default.`,
	)

	ChasmDLQScheduledPureTaskOnValidation = NewNamespaceBoolSetting(
		"history.chasmDLQScheduledPureTaskOnValidation",
		false,
		`ChasmDLQScheduledPureTaskOnValidation controls whether scheduled CHASM pure tasks that remain valid
after successful execution are sent to DLQ instead of retried indefinitely. A pure task that is still
valid after execution would otherwise loop forever; enabling this flag detects that condition and
terminates the task via DLQ. Immediate pure tasks are never affected by this setting.`,
	)

	ChasmMaxInMemoryPureTasks = NewGlobalIntSetting(
		"history.chasmMaxInMemoryPureTasks",
		32,
		`ChasmMaxInMemoryPureTasks is the maximum number of physical pure tasks that can be held in memory for best effort task deletion.`,
	)

	ChasmLogicalTaskCountAlertThreshold = NewChasmTaskTypeIntSetting(
		"history.chasmLogicalTaskCountAlertThreshold",
		0,
		`ChasmLogicalTaskCountAlertThreshold overrides the number of logical CHASM tasks of one task type a single
execution may accumulate before chasm_logical_task_count and chasm_logical_task_count_exceeded are emitted.
Only applies to task types registered with chasm.WithTaskCountMetric. A value of 0 means not set, so the
threshold registered via chasm.WithTaskCountMetric applies. A negative value disables the metrics. The chasmTaskType constraint takes a task's fully qualified name,
e.g. "callback.invoke".`,
	)

	EnableCHASMSchedulerCreation = NewNamespaceBoolSetting(
		"history.enableCHASMSchedulerCreation",
		true,
		`EnableCHASMSchedulerCreation controls whether new schedules are created using the CHASM (V2) implementation
instead of the existing (V1) implementation.`,
	)

	CHASMSchedulerCreationRolloutPercent = NewNamespaceIntSetting(
		"history.chasmSchedulerCreationRolloutPercent",
		100,
		`CHASMSchedulerCreationRolloutPercent is the per-namespace percentage of new schedules that will be
created on the CHASM (V2) implementation. This setting is only consulted when EnableCHASMSchedulerCreation is true and
is re-evaluated on every CreateSchedule RPC.`,
	)

	EnableCHASMSchedulerRouting = NewNamespaceBoolSetting(
		"history.enableCHASMSchedulerRouting",
		true,
		`EnableCHASMSchedulerRouting controls whether schedule RPCs are routed to the CHASM (V2) implementation
first (with fallback to V1), excluding CreateSchedule.`,
	)

	EnableCHASMSchedulerMigration = NewNamespaceBoolSetting(
		"history.enableCHASMSchedulerMigration",
		false,
		`EnableCHASMSchedulerMigration controls whether existing V1 schedules are automatically migrated
to the CHASM (V2) implementation on active scheduler workflows.`,
	)

	CHASMSchedulerMigrationRolloutPercent = NewNamespaceIntSetting(
		"history.chasmSchedulerMigrationRolloutPercent",
		0,
		`CHASMSchedulerMigrationRolloutPercent is the per-namespace percentage of V1 schedules that will be
migrated to the CHASM (V2) implementation This setting is only consulted when
EnableCHASMSchedulerMigration is true. The decision is re-evaluated when a
scheduler workflow starts or continues-as-new.`,
	)

	EnableCHASMSchedulerMigrationWithRunningWorkflows = NewNamespaceBoolSetting(
		"history.enableCHASMSchedulerMigrationWithRunningWorkflows",
		false,
		`EnableCHASMSchedulerMigrationWithRunningWorkflows, when set to false, prevents schedules with
running workflows from being migrated. This works around a known bug in 3P SDKs involving updating
existing workflows to attach callbacks.`,
	)

	EnableCHASMSchedulerSentinels = NewNamespaceBoolSetting(
		"history.enableCHASMSchedulerSentinels",
		true,
		`EnableCHASMSchedulerSentinels enables ID-space collision sentinels, and must be enabled and propagated in advance of EnableCHASMSchedulerCreation.`,
	)

	EnableCHASMCallbacks = NewNamespaceBoolSetting(
		"history.enableCHASMCallbacks",
		true,
		`Controls whether new callbacks are created using the CHASM implementation
instead of the previous HSM backed implementation.`,
	)

	EnableSignalWithStartFromWorkflow = NewNamespaceBoolSetting(
		"history.enableSignalWithStartFromWorkflow",
		false,
		`Controls whether signal with start from workflow is enabled.`,
	)

	EnableCHASMSignalBacklinks = NewNamespaceBoolSetting(
		"history.enableCHASMSignalBacklinks",
		false,
		`Controls whether incoming signal request IDs are tracked in the CHASM IncomingSignals
map to enable DescribeWorkflow to resolve RequestIDRef signal backlinks. Requires EnableChasm.
Only enable once all servers in the fleet have been upgraded to a version that understands
the IncomingSignals CHASM field.`,
	)
	EnableCHASMWorkflowRootOnStart = NewNamespaceBoolSetting(
		"history.enableCHASMWorkflowRootOnStart",
		true,
		`Controls whether the CHASM Workflow root component is persisted in the transaction that
applies the WorkflowExecutionStarted event, instead of lazily on first use of a CHASM feature.
Requires EnableChasm.`,
	)
	EnableWorkflowUpdateCallbacks = NewNamespaceBoolSetting(
		"history.enableUpdateCallbacks",
		false,
		`Controls whether completion callbacks are created for workflow updates using
the CHASM implementation. When disabled, new update callbacks will not be registered,
but existing callbacks will still be processed and fired.`,
	)

	VersionMembershipCacheTTL = NewGlobalDurationSetting(
		"history.versionMembershipCacheTTL",
		1*time.Second,
		`TTL for caching RPC results that check whether a version is present in a task queue.`,
	)

	VersionMembershipCacheMaxSize = NewGlobalIntSetting(
		"history.versionMembershipCacheMaxSize",
		10000,
		`Maximum number of entries in the version membership cache.`,
	)

	ReactivationSignalDedupCacheMaxSize = NewGlobalIntSetting(
		"worker.reactivationSignalDedupCacheMaxSize",
		10000,
		`Maximum number of entries in the per-pod reactivation-signal dedup cache on the
		worker deployment client. Each entry tracks the highest revision signaled for one
		target version workflow.`,
	)

	EnableVersionReactivationSignals = NewGlobalBoolSetting(
		"history.enableVersionReactivationSignals",
		true,
		`EnableVersionReactivationSignals controls whether reactivation signals are sent to version workflows
		when workflows are pinned to a potentially DRAINED/INACTIVE version. Set to false to disable signals
		globally if load becomes problematic.`,
	)

	RoutingInfoCacheTTL = NewGlobalDurationSetting(
		"history.routingInfoCacheTTL",
		1*time.Second,
		`TTL for caching task queue routing info (deployment versions and ramping state).`,
	)

	RoutingInfoCacheMaxSize = NewGlobalIntSetting(
		"history.routingInfoCacheMaxSize",
		10000,
		`Maximum number of entries in the routing info cache.`,
	)

	ExternalPayloadsEnabled = NewNamespaceBoolSetting(
		"history.externalPayloadsEnabled",
		true,
		`ExternalPayloadsEnabled controls whether external payload features are enabled for a namespace.`,
	)

	// keys for worker

	WorkerPersistenceMaxQPS = NewGlobalIntSetting(
		"worker.persistenceMaxQPS",
		500,
		`WorkerPersistenceMaxQPS is the max qps worker host can query DB`,
	)
	WorkerPersistenceGlobalMaxQPS = NewGlobalIntSetting(
		"worker.persistenceGlobalMaxQPS",
		0,
		`WorkerPersistenceGlobalMaxQPS is the max qps worker cluster can query DB`,
	)
	WorkerPersistenceNamespaceMaxQPS = NewNamespaceIntSetting(
		"worker.persistenceNamespaceMaxQPS",
		0,
		`WorkerPersistenceNamespaceMaxQPS is the max qps each namespace on worker host can query DB`,
	)
	WorkerPersistenceGlobalNamespaceMaxQPS = NewNamespaceIntSetting(
		"worker.persistenceGlobalNamespaceMaxQPS",
		0,
		`WorkerPersistenceNamespaceMaxQPS is the max qps each namespace in worker cluster can query DB`,
	)
	WorkerPersistenceDynamicRateLimitingParams = NewGlobalTypedSetting(
		"worker.persistenceDynamicRateLimitingParams",
		DefaultDynamicRateLimitingParams,
		`WorkerPersistenceDynamicRateLimitingParams is a struct that contains all adjustable dynamic rate limiting params.
Fields: Enabled, RefreshInterval, LatencyThreshold, ErrorThreshold, RateBackoffStepSize, RateIncreaseStepSize, RateMultiMin, RateMultiMax.
See DynamicRateLimitingParams comments for more details.`,
	)
	WorkerIndexerConcurrency = NewGlobalIntSetting(
		"worker.indexerConcurrency",
		100,
		`WorkerIndexerConcurrency is the max concurrent messages to be processed at any given time`,
	)
	WorkerESProcessorNumOfWorkers = NewGlobalIntSetting(
		"worker.ESProcessorNumOfWorkers",
		2,
		`WorkerESProcessorNumOfWorkers is num of workers for esProcessor`,
	)
	WorkerESProcessorBulkActions = NewGlobalIntSetting(
		"worker.ESProcessorBulkActions",
		500,
		`WorkerESProcessorBulkActions is max number of requests in bulk for esProcessor`,
	)
	WorkerESProcessorBulkSize = NewGlobalIntSetting(
		"worker.ESProcessorBulkSize",
		16*1024*1024,
		`WorkerESProcessorBulkSize is max total size of bulk in bytes for esProcessor`,
	)
	WorkerESProcessorFlushInterval = NewGlobalDurationSetting(
		"worker.ESProcessorFlushInterval",
		1*time.Second,
		`WorkerESProcessorFlushInterval is flush interval for esProcessor`,
	)
	WorkerESProcessorAckTimeout = NewGlobalDurationSetting(
		"worker.ESProcessorAckTimeout",
		30*time.Second,
		`WorkerESProcessorAckTimeout is the timeout that store will wait to get ack signal from ES processor.
Should be at least WorkerESProcessorFlushInterval+<time to process request>.`,
	)
	WorkerThrottledLogRPS = NewGlobalIntSetting(
		"worker.throttledLogRPS",
		20,
		`WorkerThrottledLogRPS is the rate limit on number of log messages emitted per second for throttled logger`,
	)
	WorkerScannerMaxConcurrentActivityExecutionSize = NewGlobalIntSetting(
		"worker.ScannerMaxConcurrentActivityExecutionSize",
		10,
		`WorkerScannerMaxConcurrentActivityExecutionSize indicates worker scanner max concurrent activity execution size`,
	)
	WorkerScannerMaxConcurrentWorkflowTaskExecutionSize = NewGlobalIntSetting(
		"worker.ScannerMaxConcurrentWorkflowTaskExecutionSize",
		10,
		`WorkerScannerMaxConcurrentWorkflowTaskExecutionSize indicates worker scanner max concurrent workflow execution size`,
	)
	WorkerScannerMaxConcurrentActivityTaskPollers = NewGlobalIntSetting(
		"worker.ScannerMaxConcurrentActivityTaskPollers",
		8,
		`WorkerScannerMaxConcurrentActivityTaskPollers indicates worker scanner max concurrent activity pollers`,
	)
	WorkerScannerMaxConcurrentWorkflowTaskPollers = NewGlobalIntSetting(
		"worker.ScannerMaxConcurrentWorkflowTaskPollers",
		8,
		`WorkerScannerMaxConcurrentWorkflowTaskPollers indicates worker scanner max concurrent workflow pollers`,
	)
	ScannerPersistenceMaxQPS = NewGlobalIntSetting(
		"worker.scannerPersistenceMaxQPS",
		100,
		`ScannerPersistenceMaxQPS is the maximum rate of persistence calls from worker.Scanner`,
	)
	ExecutionScannerPerHostQPS = NewGlobalIntSetting(
		"worker.executionScannerPerHostQPS",
		10,
		`ExecutionScannerPerHostQPS is the maximum rate of calls per host from executions.Scanner`,
	)
	ExecutionScannerPerShardQPS = NewGlobalIntSetting(
		"worker.executionScannerPerShardQPS",
		1,
		`ExecutionScannerPerShardQPS is the maximum rate of calls per shard from executions.Scanner`,
	)
	ExecutionDataDurationBuffer = NewGlobalDurationSetting(
		"worker.executionDataDurationBuffer",
		time.Hour*24*90,
		`ExecutionDataDurationBuffer is the data TTL duration buffer of execution data`,
	)
	ExecutionScannerWorkerCount = NewGlobalIntSetting(
		"worker.executionScannerWorkerCount",
		8,
		`ExecutionScannerWorkerCount is the execution scavenger worker count`,
	)
	ExecutionScannerHistoryEventIdValidator = NewGlobalBoolSetting(
		"worker.executionEnableHistoryEventIdValidator",
		true,
		`ExecutionScannerHistoryEventIdValidator is the flag to enable history event id validator`,
	)
	TaskQueueScannerEnabled = NewGlobalBoolSetting(
		"worker.taskQueueScannerEnabled",
		true,
		`TaskQueueScannerEnabled indicates if task queue scanner should be started as part of worker.Scanner`,
	)
	BuildIdScavengerEnabled = NewGlobalBoolSetting(
		"worker.buildIdScavengerEnabled",
		false,
		`BuildIdScavengerEnabled indicates if the build id scavenger should be started as part of worker.Scanner`,
	)
	HistoryScannerEnabled = NewGlobalBoolSetting(
		"worker.historyScannerEnabled",
		true,
		`HistoryScannerEnabled indicates if history scanner should be started as part of worker.Scanner`,
	)
	ExecutionsScannerEnabled = NewGlobalBoolSetting(
		"worker.executionsScannerEnabled",
		false,
		`ExecutionsScannerEnabled indicates if executions scanner should be started as part of worker.Scanner. This flag has no effect when SQL persistence is used,
because executions scanner support for SQL is not yet implemented.`,
	)
	HistoryScannerDataMinAge = NewGlobalDurationSetting(
		"worker.historyScannerDataMinAge",
		60*24*time.Hour,
		`HistoryScannerDataMinAge indicates the history scanner cleanup minimum age.`,
	)
	HistoryScannerVerifyRetention = NewGlobalBoolSetting(
		"worker.historyScannerVerifyRetention",
		true,
		`HistoryScannerVerifyRetention indicates if the history scavenger should verify data retention.
When enabled, the scavenger will delete completed workflow execution data that are older than the namespace retention period plus worker.executionDataDurationBuffer.`,
	)
	EnableBatcherNamespace = NewNamespaceBoolSetting(
		"worker.enableNamespaceBatcher",
		true,
		`EnableBatcher decides whether to start new (per-namespace) batcher in our worker`,
	)
	BatcherRPS = NewNamespaceIntSetting(
		"worker.batcherRPS",
		50,
		`BatcherRPS controls number the rps of one batch operation`,
	)
	BatcherConcurrency = NewNamespaceIntSetting(
		"worker.batcherConcurrency",
		5,
		`BatcherConcurrency controls the concurrency of one batch or admin batch operation`,
	)
	AdminBatcherHostRPS = NewGlobalIntSetting(
		"worker.adminBatcherHostRPS",
		100,
		`AdminBatcherHostRPS controls the rps of all admin batch operations per host`,
	)
	AdminBatcherGlobalRPS = NewGlobalIntSetting(
		"worker.adminBatcherGlobalRPS",
		0,
		`AdminBatcherGlobalRPS controls the rps of all admin batch operations across all worker hosts.
The configured value will be divided by the number of worker hosts to get the per host rps limit.
0 means no global limit and each host will use AdminBatcherHostRPS.`,
	)
	WorkerParentCloseMaxConcurrentActivityExecutionSize = NewGlobalIntSetting(
		"worker.ParentCloseMaxConcurrentActivityExecutionSize",
		1000,
		`WorkerParentCloseMaxConcurrentActivityExecutionSize indicates worker parent close worker max concurrent activity execution size`,
	)
	WorkerParentCloseMaxConcurrentWorkflowTaskExecutionSize = NewGlobalIntSetting(
		"worker.ParentCloseMaxConcurrentWorkflowTaskExecutionSize",
		1000,
		`WorkerParentCloseMaxConcurrentWorkflowTaskExecutionSize indicates worker parent close worker max concurrent workflow execution size`,
	)
	WorkerParentCloseMaxConcurrentActivityTaskPollers = NewGlobalIntSetting(
		"worker.ParentCloseMaxConcurrentActivityTaskPollers",
		4,
		`WorkerParentCloseMaxConcurrentActivityTaskPollers indicates worker parent close worker max concurrent activity pollers`,
	)
	WorkerParentCloseMaxConcurrentWorkflowTaskPollers = NewGlobalIntSetting(
		"worker.ParentCloseMaxConcurrentWorkflowTaskPollers",
		4,
		`WorkerParentCloseMaxConcurrentWorkflowTaskPollers indicates worker parent close worker max concurrent workflow pollers`,
	)
	WorkerPerNamespaceWorkerCount = NewNamespaceIntSetting(
		"worker.perNamespaceWorkerCount",
		1,
		`WorkerPerNamespaceWorkerCount controls number of per-ns (scheduler, batcher, etc.) workers to run per namespace`,
	)
	WorkerPerNamespaceWorkerOptions = NewNamespaceTypedSetting(
		"worker.perNamespaceWorkerOptions",
		sdkworker.Options{},
		`WorkerPerNamespaceWorkerOptions are SDK worker options for per-namespace workers`,
	)
	WorkerPerNamespaceWorkerStartRate = NewGlobalFloatSetting(
		"worker.perNamespaceWorkerStartRate",
		10.0,
		`WorkerPerNamespaceWorkerStartRate controls how fast per-namespace workers can be started (workers/second)`,
	)
	WorkerEnableScheduler = NewNamespaceBoolSetting(
		"worker.enableScheduler",
		true,
		`WorkerEnableScheduler controls whether to start the worker for scheduled workflows`,
	)
	WorkerStickyCacheSize = NewGlobalIntSetting(
		"worker.stickyCacheSize",
		0,
		`WorkerStickyCacheSize controls the sticky cache size for SDK workers on worker nodes
(shared between all workers in the process, cannot be changed after startup)`,
	)
	SchedulerNamespaceStartWorkflowRPS = NewNamespaceFloatSetting(
		"worker.schedulerNamespaceStartWorkflowRPS",
		30.0,
		`SchedulerNamespaceStartWorkflowRPS is the per-namespace limit for starting workflows by schedules`,
	)
	SchedulerLocalActivitySleepLimit = NewNamespaceDurationSetting(
		"worker.schedulerLocalActivitySleepLimit",
		5*time.Second,
		`How long to sleep within a local activity before pushing to workflow level sleep (don't make this
close to or more than the workflow task timeout)`,
	)
	SchedulerSpecMaxIterations = NewGlobalIntSetting(
		"scheduler.specMaxIterations",
		2*7*24*60*60,
		`SchedulerSpecMaxIterations is the hard bound on how many excluded candidate times the
scheduler evaluates while searching for a schedule's next action time before giving up with an
error and stopping the schedule.`,
	)
	SchedulerSpecWarnIterations = NewGlobalIntSetting(
		"scheduler.specWarnIterations",
		24*60*60,
		`SchedulerSpecWarnIterations is how many excluded candidate times the scheduler evaluates
while searching for a schedule's next action time before emitting a warning (metric + log). It
is non-fatal: the search continues past this threshold.`,
	)
	SchedulerV1VersionCeiling = NewNamespaceIntSetting(
		"worker.schedulerV1VersionCeiling",
		-1,
		`SchedulerV1VersionCeiling caps the workflow version the V1 scheduler records into history, so histories written on this cluster stay replayable on peer clusters that do not support newer versions. Set it to the highest scheduler version supported by the lowest peer. Intended for multi-cluster failover and rollback. The supported floor is version 1 (OSS v1.20). A negative value (the default) disables the cap.
The ceiling is reread on every tweakables evaluation. The version never decreases within a run, but raising or removing a ceiling can advance it on the next evaluation. A lower ceiling is recorded immediately; if it is below the version already recorded for the run, that version is retained.
Operational notes: (1) A ceiling below 12 holds fresh or not-yet-advanced runs below CHASM migration support, so it pauses their V1->V2 CHASM migrations until the ceiling is lifted (deferred, not dropped). It cannot downgrade a version already recorded in an existing run. (2) A ceiling below 6 skips custom search-attribute updates on schedule edits in fresh or not-yet-advanced runs. (3) This caps V1 scheduler histories only; schedules already migrated to CHASM V2 are not made rollback-safe by it.`,
	)
	SchedulerV1VersionOverride = NewNamespaceIntSetting(
		"worker.schedulerV1VersionOverride",
		-1,
		`SchedulerV1VersionOverride selects a supported V1 scheduler workflow version without waiting for a server release to change the default. Set it to a version from the current default through the latest version supported by this binary. A negative value (the default), a value below the default, or a value above the latest supported version is ignored.
The override is reread during every scheduler tweakables evaluation through MutableSideEffect. It can advance the version in the current workflow run at the next evaluation, subject to the current SchedulerV1VersionCeiling. Neither a lower override nor a newly lower ceiling can reduce a version already recorded in that run.`,
	)
	WorkerDeleteNamespaceActivityLimits = NewGlobalTypedSetting(
		"worker.deleteNamespaceActivityLimitsConfig",
		sdkworker.Options{},
		`WorkerDeleteNamespaceActivityLimitsConfig is a struct with relevant sdkworker.Options
settings for controlling remote activity concurrency for delete namespace workflows.
Valid fields: MaxConcurrentActivityExecutionSize, TaskQueueActivitiesPerSecond,
WorkerActivitiesPerSecond, MaxConcurrentActivityTaskPollers.
`,
	)
	WorkerGenerateMigrationTaskViaFrontend = NewGlobalBoolSetting(
		"worker.generateMigrationTaskViaFrontend",
		false,
		`WorkerGenerateMigrationTaskViaFrontend controls whether to generate migration tasks via frontend admin service.`,
	)
	WorkerEnableHistoryRateLimiter = NewGlobalBoolSetting(
		"worker.enableHistoryRateLimiter",
		false,
		`WorkerEnableHistoryRateLimiter decides whether to generate migration tasks with history length rate limiter.`,
	)
	MaxUserMetadataSummarySize = NewNamespaceIntSetting(
		"limit.userMetadataSummarySize",
		400,
		`MaxUserMetadataSummarySize is the maximum size of user metadata summary payloads in bytes.`,
	)
	MaxUserMetadataDetailsSize = NewNamespaceIntSetting(
		"limit.userMetadataDetailsSize",
		20000,
		`MaxUserMetadataDetailsSize is the maximum size of user metadata details payloads in bytes.`,
	)

	MaxServiceErrorMessageLength = NewGlobalIntSetting(
		"system.maxServiceErrorMessageLength",
		4000,
		"MaxServiceErrorMessageLength is the max length of service error message. If it's longer, it will be truncated.",
	)

	LogAllReqErrors = NewNamespaceBoolSetting(
		"system.logAllReqErrors",
		false,
		`When set to true, logs all RPC/request errors for the namespace, not just unexpected ones.`,
	)

	WorkflowRulesAPIsEnabled = NewNamespaceBoolSetting(
		"frontend.workflowRulesAPIsEnabled",
		false,
		`WorkflowRulesAPIsEnabled is a "feature enable" flag. `,
	)

	MaxWorkflowRulesPerNamespace = NewNamespaceIntSetting(
		"frontend.maxWorkflowRulesPerNamespace",
		10,
		`Maximum number of workflow rules in a given namespace`,
	)

	SlowRequestLoggingThreshold = NewGlobalDurationSetting(
		"rpc.slowRequestLoggingThreshold",
		5*time.Second,
		`SlowRequestLoggingThreshold is the threshold above which a gRPC request is considered slow and logged.`,
	)

	WorkerHeartbeatsEnabled = NewNamespaceBoolSetting(
		"frontend.WorkerHeartbeatsEnabled",
		true,
		`WorkerHeartbeatsEnabled is a "feature enable" flag. It allows workers to send periodic heartbeats to the server.`,
	)

	EnableCancelWorkerPollsOnShutdown = NewNamespaceBoolSetting(
		"frontend.enableCancelWorkerPollsOnShutdown",
		true,
		`EnableCancelWorkerPollsOnShutdown enables eager cancellation of outstanding polls when a worker shuts down.
		When enabled, ShutdownWorker will cancel all outstanding polls for the worker before processing,
		preventing task orphaning that can occur if tasks are dispatched to a shutting-down worker.`,
	)

	EnableMatchingFanOutForPollCancellation = NewNamespaceBoolSetting(
		"frontend.enableMatchingFanOutForPollCancellation",
		true,
		`EnableMatchingFanOutForPollCancellation controls where poll cancellation fan-out happens.
		When enabled, frontend sends root partition only; matching fans out to all partitions.
		When disabled, frontend iterates partitions; matching handles each partition locally.`,
	)

	// Deprecated: ListWorkersEnabled is no longer honored. ListWorkers and DescribeWorker APIs are
	// always enabled. The write path is gated by WorkerHeartbeatsEnabled.
	ListWorkersEnabled = NewNamespaceBoolSetting(
		"frontend.ListWorkersEnabled",
		true,
		`Deprecated: no longer honored. ListWorkers and DescribeWorker are always enabled.`,
	)

	WorkerCommandsEnabled = NewNamespaceBoolSetting(
		"frontend.WorkerCommandsEnabled",
		true,
		`WorkerCommandsEnabled is a "feature enable" flag. It allows clients to send commands to the workers.`,
	)

	PollerAutoscalingAutoEnroll = NewNamespaceBoolSetting(
		"frontend.pollerAutoscalingAutoEnroll",
		false,
		`When true, workers should use poller autoscaling by default unless explicitly configured otherwise.`,
	)

	WorkflowPauseEnabled = NewNamespaceBoolSetting(
		"frontend.WorkflowPauseEnabled",
		false,
		`WorkflowPauseEnabled is a "feature enable" flag. When enabled it allows clients to pause workflows.`,
	)

	// time-skipping config
	WorkflowTimeSkippingEnabled = NewNamespaceBoolSetting(
		"system.workflowTimeSkippingEnabled",
		false,
		`WorkflowTimeSkippingEnabled is a "feature enable" flag. When enabled it allows clients to skip time in executions.`,
	)
	CHASMSchedulerTimeSkippingEnabled = NewNamespaceBoolSetting(
		"system.chasmSchedulerTimeSkippingEnabled",
		false,
		`CHASMSchedulerTimeSkippingEnabled allows time skipping for CHASM schedules.`,
	)
	TimeSkippingMaxSkipPerSession = NewNamespaceIntSetting(
		"system.timeSkippingMaxSkipPerSession",
		200,
		"TimeSkippingMaxSkipPerSession is the default max-skip-per-session applied to requests that don't set one; callers may override it with a higher value.",
	)
	TimeSkippingMaxAccumulatedDuration = NewGlobalDurationSetting(
		"system.timeSkippingMaxAccumulatedDuration",
		10*365*24*time.Hour,
		"TimeSkippingMaxAccumulatedDuration caps the total time skipped by an execution.",
	)

	TestingFailpointRules = NewGlobalTypedSettingWithConverter(
		"testing.failpointRules",
		func(value any) (failpoint.RuleSetSpec, error) {
			spec, err := failpoint.DecodeRules(value)
			if err != nil {
				return failpoint.RuleSetSpec{}, err
			}
			if _, err := spec.Resolve(failpointscope.RuleDimensions, 0); err != nil {
				return failpoint.RuleSetSpec{}, err
			}
			return spec, nil
		},
		failpoint.RuleSetSpec{},
		`testing.failpointRules configures the failpoint rules of servers with failpoints enabled.
A server doesn't start with an invalid value, and keeps the previous rules if the value becomes invalid.`,
	)
)
