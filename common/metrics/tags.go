package metrics

import (
	"fmt"
	"strconv"
	"strings"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/util"
)

const (
	gitRevisionTag   = "git_revision"
	buildDateTag     = "build_date"
	buildVersionTag  = "build_version"
	buildPlatformTag = "build_platform"
	goVersionTag     = "go_version"

	instance                = "instance"
	namespace               = "namespace"
	namespaceID             = "namespace_id"
	namespaceState          = "namespace_state"
	sourceCluster           = "source_cluster"
	targetCluster           = "target_cluster"
	transport               = "transport"
	taskSourceTag           = "source"
	forwardedTag            = "forwarded"
	pollResultTagName       = "poll_result"
	pollerScaleDecisionTag  = "decision"
	fromCluster             = "from_cluster"
	toCluster               = "to_cluster"
	taskQueue               = "taskqueue"
	workflowType            = "workflowType"
	activityType            = "activityType"
	commandType             = "commandType"
	serviceName             = "service_name"
	concurrencyLimitGroup   = "concurrency_limit_group"
	actionType              = "action_type"
	workerVersion           = "worker_version"
	workerVersioningVersion = "worker_versioning_version"
	workerDeploymentName    = "worker_deployment_name"
	workerDeploymentBuildID = "worker_build_id"
	destination             = "destination"
	// Generic reason tag can be used anywhere a reason is needed.
	reason = "reason"

	nexusSerializationContextMatch = "context_match"
	// See server.api.enums.v1.ReplicationTaskType
	replicationTaskType                            = "replicationTaskType"
	replicationTaskPriority                        = "replicationTaskPriority"
	taskAddResult                                  = "task_add_result"
	versioningBehavior                             = "versioning_behavior"
	continueAsNewVersioningBehavior                = "continue_as_new_versioning_behavior"
	suggestContinueAsNewReasonTooManyUpdates       = "suggest_continue_as_new_reason_too_many_updates"
	suggestContinueAsNewReasonTooManyHistoryEvents = "suggest_continue_as_new_reason_too_many_history_events"
	suggestContinueAsNewReasonHistorySizeTooLarge  = "suggest_continue_as_new_reason_history_size_too_large"
	isFirstAttempt                                 = "first-attempt"
	workflowStatus                                 = "workflow_status"
	behaviorBefore                                 = "behavior_before"
	behaviorAfter                                  = "behavior_after"
	runInitiator                                   = "run_initiator"
	fromUnversioned                                = "from_unversioned"
	toUnversioned                                  = "to_unversioned"
	queryTypeTag                                   = "query_type"
	namespaceAllValue                              = "all"
	clientName                                     = "client_name"
	eventType                                      = "event_type"
	isInternal                                     = "is_internal"
	unknownValue                                   = "_unknown_"
	totalMetricSuffix                              = "_total"
	tagExcludedValue                               = "_tag_excluded_"
	falseValue                                     = "false"
	trueValue                                      = "true"
	errorPrefix                                    = "*"
	ScalerShadowModeTagName                        = "scaler_shadow_mode"
	sessionAdmissionModeTagName                    = "session_admission_mode"

	queryTypeStackTrace       = "__stack_trace"
	queryTypeOpenSessions     = "__open_sessions"
	queryTypeWorkflowMetadata = "__temporal_workflow_metadata"
	queryTypeUserDefined      = "__user_defined"

	newRun      = "new"
	existingRun = "existing"
	childRun    = "child"
	canRun      = "can"
	retryRun    = "retry"
	cronRun     = "cron"
	unknownRun  = "unknown"
)

// Tag is a struct to define metrics tags
type Tag struct {
	Key   string
	Value string
}

func (v Tag) String() string {
	return fmt.Sprintf("tag{key: %q, value: %q}", v.Key, v.Value)
}

// NamespaceTag returns a new namespace tag. For timers, this also ensures that we
// dual emit the metric with the all tag. If a blank namespace is provided then
// this converts that to an unknown namespace.
func NamespaceTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: namespace, Value: value}
}

// NamespaceIDTag returns a new namespace ID tag.
func NamespaceIDTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: namespaceID, Value: value}
}

var namespaceUnknownTag = Tag{Key: namespace, Value: unknownValue}

// NamespaceUnknownTag returns a new namespace:unknown tag-value
func NamespaceUnknownTag() Tag {
	return namespaceUnknownTag
}

// NamespaceStateTag returns a new namespace state tag.
func NamespaceStateTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: namespaceState, Value: value}
}

var taskQueueUnknownTag = Tag{Key: taskQueue, Value: unknownValue}

// TaskQueueUnknownTag returns a new taskqueue:unknown tag-value
func TaskQueueUnknownTag() Tag {
	return taskQueueUnknownTag
}

// InstanceTag returns a new instance tag
func InstanceTag(value string) Tag {
	return Tag{Key: instance, Value: value}
}

// SourceClusterTag returns a new source cluster tag.
func SourceClusterTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: sourceCluster, Value: value}
}

// TargetClusterTag returns a new target cluster tag.
func TargetClusterTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: targetCluster, Value: value}
}

// TransportTag returns a new transport tag.
func TransportTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: transport, Value: value}
}

// FromClusterIDTag returns a new from cluster tag.
func FromClusterIDTag(value int32) Tag {
	return Tag{Key: fromCluster, Value: strconv.FormatInt(int64(value), 10)}
}

// ToClusterIDTag returns a new to cluster tag.
func ToClusterIDTag(value int32) Tag {
	return Tag{Key: toCluster, Value: strconv.FormatInt(int64(value), 10)}
}

// FromClusterTag returns a new from cluster tag keyed by cluster name.
func FromClusterTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: fromCluster, Value: value}
}

// ToClusterTag returns a new to cluster tag keyed by cluster name.
func ToClusterTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: toCluster, Value: value}
}

// UnsafeTaskQueueTag returns a new task queue tag.
// WARNING: Do not use this function directly in production code as it may create high number of unique task queue tag
// values that can trouble the observability stack. Instead, use one of the following helper functions and pass a proper
// breakdown boolean (typically based on the task queue dynamic configs):
// - `workflow.PerTaskQueueFamilyScope`
// - `tqid.PerTaskQueueFamilyScope`
// - `tqid.PerTaskQueueScope`
// - `tqid.PerTaskQueuePartitionScope`
func UnsafeTaskQueueTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: taskQueue, Value: value}
}

func TaskQueueTypeTag(tqType enumspb.TaskQueueType) Tag {
	return Tag{Key: TaskTypeTagName, Value: tqType.String()}
}

// Consider passing the value of "metrics.breakdownByBuildID" dynamic config to this function.
func WorkerVersionTag(version string, versionBreakdown bool) Tag {
	if version == "" {
		version = "__unversioned__"
	} else if !versionBreakdown {
		version = "__versioned__"
	}
	return Tag{Key: workerVersion, Value: version}
}

func WorkerVersioningVersionTag(featureVersion string) Tag {
	return Tag{Key: workerVersioningVersion, Value: featureVersion}
}

// AttachLimit identifies the dynamic config setting that rejected an attachment.
type AttachLimit string

const (
	attachLimitTagName = "limit"

	AttachLimitMaxCallbacksPerExecution  AttachLimit = "max_callbacks_per_execution"  // callback.maxPerExecution
	AttachLimitTotalCallbacksMaxSize     AttachLimit = "total_callbacks_max_size"     // callback.totalMaxSizePerExecution
	AttachLimitCallbackURLMaxLength      AttachLimit = "callback_url_max_length"      // frontend.callbackURLMaxLength
	AttachLimitCallbackHeaderMaxSize     AttachLimit = "callback_header_max_size"     // frontend.callbackHeaderMaxLength
	AttachLimitCallbackSourceContextSize AttachLimit = "callback_source_context_size" // callback.nexusHandler.sourceContext.maxSize
	AttachLimitMaxIDLength               AttachLimit = "max_id_length"                // limit.maxIDLength
	AttachLimitNexusServiceNameLength    AttachLimit = "nexus_service_name_length"    // nexusoperation.limit.service.name.length
	AttachLimitNexusOperationNameLength  AttachLimit = "nexus_operation_name_length"  // nexusoperation.limit.operation.name.length
	AttachLimitMaxLinksPerRequest        AttachLimit = "max_links_per_request"        // frontend.maxlinksPerRequest
	AttachLimitMaxLinksPerComponent      AttachLimit = "max_links_per_component"      // chasm.maxLinksPerComponent
	AttachLimitLinkMaxSize               AttachLimit = "link_max_size"                // frontend.linkMaxSize
	AttachLimitTotalLinksMaxSize         AttachLimit = "total_links_max_size"         // chasm.totalLinksMaxSizePerComponent
)

// AttachLimitTag identifies the configured limit that rejected an attachment.
func AttachLimitTag(limit AttachLimit) Tag {
	return Tag{Key: attachLimitTagName, Value: string(limit)}
}

// WorkerDeploymentLimitType identifies the limit that rejected a worker deployment request.
type WorkerDeploymentLimitType string

const (
	workerDeploymentLimitTypeTagName = "limit_type"

	WorkerDeploymentLimitTaskQueuesPerVersion      WorkerDeploymentLimitType = "task_queues"
	WorkerDeploymentLimitVersionsPerDeployment     WorkerDeploymentLimitType = "versions"
	WorkerDeploymentLimitVersionsPerTaskQueue      WorkerDeploymentLimitType = "versions_per_task_queue"
	WorkerDeploymentLimitDeploymentsPerNamespace   WorkerDeploymentLimitType = "deployments"
	WorkerDeploymentLimitWorkerControllerInstances WorkerDeploymentLimitType = "worker_controller_instances"
)

func WorkerDeploymentLimitTypeTag(limitType WorkerDeploymentLimitType) Tag {
	return Tag{Key: workerDeploymentLimitTypeTagName, Value: string(limitType)}
}

func WorkerDeploymentNameTag(deploymentName string, versionBreakdown bool) Tag {
	if !versionBreakdown {
		deploymentName = ""
	}
	return Tag{Key: workerDeploymentName, Value: deploymentName}
}

func WorkerDeploymentBuildIDTag(buildID string, versionBreakdown bool) Tag {
	if !versionBreakdown {
		buildID = ""
	}
	return Tag{Key: workerDeploymentBuildID, Value: buildID}
}

// WorkflowTypeTag returns a new workflow type tag.
func WorkflowTypeTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: workflowType, Value: value}
}

// ActivityTypeTag returns a new activity type tag.
func ActivityTypeTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: activityType, Value: value}
}

// CommandTypeTag returns a new command type tag.
func CommandTypeTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: commandType, Value: value}
}

// EventTypeTag returns a new event type tag.
func EventTypeTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: eventType, Value: value}
}

// WorkflowHeartbeatNotificationBuildErrorTag marks a failed notification construction.
func WorkflowHeartbeatNotificationBuildErrorTag() Tag {
	return Tag{Key: "result", Value: "whn_build_error"}
}

// WorkflowHeartbeatNotificationNotSupportedTag marks a worker without a control queue.
func WorkflowHeartbeatNotificationNotSupportedTag() Tag {
	return Tag{Key: "result", Value: "whn_not_supported"}
}

// Returns a new service role tag.
func ServiceRoleTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: ServiceRoleTagName, Value: value}
}

// Returns a new failure type tag
func FailureTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: FailureTagName, Value: value}
}

func FirstAttemptTag(attempt int32) Tag {
	value := falseValue
	if attempt == 1 {
		value = trueValue
	}
	return Tag{Key: isFirstAttempt, Value: value}
}

func FailureSourceTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: FailureSourceTagName, Value: value}
}

func TaskCategoryTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: TaskCategoryTagName, Value: value}
}

func TaskTypeTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: TaskTypeTagName, Value: value}
}

func ArchetypeTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: ArchetypeTagName, Value: value}
}

func ChasmTaskTypeTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: ChasmTaskTypeTagName, Value: value}
}

func PartitionTag(partition string) Tag {
	return Tag{Key: PartitionTagName, Value: partition}
}

func TaskPriorityTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: TaskPriorityTagName, Value: value}
}

func TaskSourceTag(source enumsspb.TaskSource) Tag {
	return Tag{Key: taskSourceTag, Value: source.String()}
}

func ForwardedTag(forwarded bool) Tag {
	return Tag{Key: forwardedTag, Value: strconv.FormatBool(forwarded)}
}

func PollResultTag(result string) Tag {
	return Tag{Key: pollResultTagName, Value: result}
}

// Values of task_add_result on tasks_added. Rejected adds are counted as errors on the
// AddWorkflowTask and AddActivityTask RPCs (service_requests, service_error_with_type).
const (
	TaskAddResultSyncMatch = "sync_match"
	TaskAddResultBacklog   = "backlog"
)

func TaskAddResultTag(result string) Tag {
	return Tag{Key: taskAddResult, Value: result}
}

const (
	PollerScaleDecisionUp   = "scale_up"
	PollerScaleDecisionDown = "scale_down"
	PollerScaleDecisionHold = "hold"
)

const (
	PollerScaleReasonIdle                 ReasonString = "idle"
	PollerScaleReasonDelay                ReasonString = "delay"
	PollerScaleReasonRatio                ReasonString = "ratio"
	PollerScaleReasonRateLimited          ReasonString = "rate_limited"
	PollerScaleReasonTaskQueueRateLimited ReasonString = "task_queue_rate_limited"
)

// Reasons for WorkflowTaskCompletionBufferLost.
const (
	BufferLostReasonNewPaginationLimit ReasonString = "new_pagination_limit"
	BufferLostReasonMemoryLimit        ReasonString = "memory_limit"
	BufferLostReasonMissingBuffer      ReasonString = "missing_buffer"
	BufferLostReasonMissingPage        ReasonString = "missing_page"
)

// PollerScaleDecisionTag records the direction of a poller scaling decision (scale up, scale
// down, or hold). Pair it with ReasonTag for the cause. See metrics.PollerScaleDecisionCounter.
func PollerScaleDecisionTag(decision string) Tag {
	return Tag{Key: pollerScaleDecisionTag, Value: decision}
}

func MatchingTaskPriorityTag(value int32) Tag {
	priStr := ""
	if value != 0 {
		priStr = strconv.FormatInt(int64(value), 10)
	}
	return Tag{Key: TaskPriorityTagName, Value: priStr}
}

func QueueReaderIDTag(readerID int64) Tag {
	return Tag{Key: QueueReaderIDTagName, Value: strconv.Itoa(int(readerID))}
}

func FailpointActionTag(value string) Tag {
	return Tag{Key: FailpointActionTagName, Value: value}
}

func QueueActionTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: QueueActionTagName, Value: value}
}

func QueueTypeTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: QueueTypeTagName, Value: value}
}

func VisibilityPluginNameTag(value string) Tag {
	if value == "" {
		value = unknownValue
	}
	return Tag{Key: visibilityPluginNameTagName, Value: value}
}

func VisibilityIndexNameTag(value string) Tag {
	if value == "" {
		value = unknownValue
	}
	return Tag{Key: visibilityIndexNameTagName, Value: value}
}

func WorkerPluginNameTag(value string) Tag {
	return Tag{Key: WorkerPluginNameTagName, Value: value}
}

func WorkerStorageDriverTypeTag(value string) Tag {
	return Tag{Key: WorkerStorageDriverTypeTagName, Value: value}
}

// VersionedTag represents whether a loaded task queue manager represents a specific version set or build ID or not.
func VersionedTag(versioned string) Tag {
	return Tag{Key: versionedTagName, Value: versioned}
}

func ServiceErrorTypeTag(err error) Tag {
	return Tag{Key: ErrorTypeTagName, Value: strings.TrimPrefix(util.ErrorType(err), errorPrefix)}
}

func OutcomeTag(outcome string) Tag {
	return Tag{Key: outcomeTagName, Value: outcome}
}

func NexusMethodTag(value string) Tag {
	return Tag{Key: nexusMethodTagName, Value: value}
}

func NexusEndpointTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: nexusEndpointTagName, Value: value}
}

func NexusServiceTag(value string) Tag {
	return Tag{Key: nexusServiceTagName, Value: value}
}

func NexusOperationTag(value string) Tag {
	return Tag{Key: nexusOperationTagName, Value: value}
}

func NexusOperationBackendTag(value string) Tag {
	return Tag{Key: nexusOperationBackendTagName, Value: value}
}

func NexusSerializationContextMatchTag(value ReasonString) Tag {
	return Tag{Key: nexusSerializationContextMatch, Value: string(value)}
}

// HttpStatusTag returns a new httpStatusTag.
func HttpStatusTag(value int) Tag {
	return Tag{Key: httpStatusTagName, Value: strconv.Itoa(value)}
}

func ResourceExhaustedCauseTag(cause enumspb.ResourceExhaustedCause) Tag {
	return Tag{Key: resourceExhaustedTag, Value: cause.String()}
}

func ResourceExhaustedScopeTag(scope enumspb.ResourceExhaustedScope) Tag {
	return Tag{Key: resourceExhaustedScopeTag, Value: scope.String()}
}

func ConcurrencyLimitGroupTag(value string) Tag {
	if len(value) == 0 {
		value = "not_applicable"
	}
	return Tag{Key: concurrencyLimitGroup, Value: value}
}

func LastAttemptCauseTag(value string) Tag {
	return Tag{Key: LastAttemptCauseTagName, Value: value}
}

// Values for AttemptStageTagName, identifying whether TaskAlertableAttempt was recorded
// mid-retry or at the attempt's final resolution.
const (
	AttemptStageInFlight = "in_flight"
	AttemptStageTerminal = "terminal"
)

var (
	AttemptStageInFlightTag = Tag{Key: AttemptStageTagName, Value: AttemptStageInFlight}
	AttemptStageTerminalTag = Tag{Key: AttemptStageTagName, Value: AttemptStageTerminal}
)

func ServiceNameTag(value primitives.ServiceName) Tag {
	return Tag{Key: serviceName, Value: string(value)}
}

func ActionType(value string) Tag {
	return Tag{Key: actionType, Value: value}
}

func OperationTag(value string) Tag {
	return Tag{Key: OperationTagName, Value: value}
}

func StringTag(key string, value string) Tag {
	return Tag{Key: key, Value: value}
}

func CacheTypeTag(value string) Tag {
	return Tag{Key: CacheTypeTagName, Value: value}
}

func PriorityTag(value locks.Priority) Tag {
	return Tag{Key: PriorityTagName, Value: strconv.Itoa(int(value))}
}

// ReasonString is just a string but the special type is defined here to remind callers of ReasonTag to limit the
// cardinality of possible reasons.
type ReasonString string

// ReasonTag is a generic tag can be used anywhere a reason is needed.
// Make sure that the value is of limited cardinality.
func ReasonTag(value ReasonString) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: reason, Value: string(value)}
}

// ReplicationTaskTypeTag returns a new replication task type tag.
func ReplicationTaskTypeTag(value enumsspb.ReplicationTaskType) Tag {
	return Tag{Key: replicationTaskType, Value: value.String()}
}

// ReplicationTaskPriorityTag returns a replication task priority tag.
func ReplicationTaskPriorityTag(value enumsspb.TaskPriority) Tag {
	return Tag{Key: replicationTaskPriority, Value: value.String()}
}

// DestinationTag is a tag for metrics emitted by outbound task executors for the task's destination.
func DestinationTag(value string) Tag {
	return Tag{Key: destination, Value: value}
}

// NexusCompletionSourceTag identifies the CHASM component that delivered a completion callback, by
// its fully qualified name, e.g. "workflow.workflow". An empty value means the framework could not
// resolve the callback's parent.
func NexusCompletionSourceTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: nexusCompletionSourceTagName, Value: value}
}

func VersioningBehaviorTag(behavior enumspb.VersioningBehavior) Tag {
	return Tag{Key: versioningBehavior, Value: behavior.String()}
}

func ContinueAsNewVersioningBehaviorTag(canBehavior enumspb.ContinueAsNewVersioningBehavior) Tag {
	return Tag{Key: continueAsNewVersioningBehavior, Value: canBehavior.String()}
}

func SuggestContinueAsNewReasonTooManyUpdatesTag(present bool) Tag {
	v := falseValue
	if present {
		v = trueValue
	}
	return Tag{Key: suggestContinueAsNewReasonTooManyUpdates, Value: v}
}

func SuggestContinueAsNewReasonTooManyHistoryEventsTag(present bool) Tag {
	v := falseValue
	if present {
		v = trueValue
	}
	return Tag{Key: suggestContinueAsNewReasonTooManyHistoryEvents, Value: v}
}

func SuggestContinueAsNewReasonHistorySizeTooLargeTag(present bool) Tag {
	v := falseValue
	if present {
		v = trueValue
	}
	return Tag{Key: suggestContinueAsNewReasonHistorySizeTooLarge, Value: v}
}

func WorkflowStatusTag(status string) Tag {
	return Tag{Key: workflowStatus, Value: status}
}

func QueryTypeTag(queryType string) Tag {
	if queryType == queryTypeStackTrace || queryType == queryTypeOpenSessions || queryType == queryTypeWorkflowMetadata {
		return Tag{Key: queryTypeTag, Value: queryType}
	}
	// group all user defined queries into a single tag value
	return Tag{Key: queryTypeTag, Value: queryTypeUserDefined}
}

func VersioningBehaviorBeforeOverrideTag(behavior enumspb.VersioningBehavior) Tag {
	return Tag{Key: behaviorBefore, Value: behavior.String()}
}

func VersioningBehaviorAfterOverrideTag(behavior enumspb.VersioningBehavior) Tag {
	return Tag{Key: behaviorAfter, Value: behavior.String()}
}

// RunInitiatorTag creates a tag indicating how a workflow run was initiated.
// It handles both new workflow runs and continuations from previous runs.
// When attributes is nil (e.g. during AddWorkflowExecutionOptionsUpdatedEvent),
// it returns a tag indicating an existing run.
func RunInitiatorTag(prevRunID string, attributes *historypb.WorkflowExecutionStartedEventAttributes) Tag {
	if attributes == nil {
		return Tag{Key: runInitiator, Value: existingRun}
	} else if attributes.GetParentWorkflowExecution() != nil {
		return Tag{Key: runInitiator, Value: childRun}
	}

	switch attributes.GetInitiator() {
	case enumspb.CONTINUE_AS_NEW_INITIATOR_UNSPECIFIED:
		return Tag{Key: runInitiator, Value: newRun}
	case enumspb.CONTINUE_AS_NEW_INITIATOR_WORKFLOW:
		return Tag{Key: runInitiator, Value: canRun}
	case enumspb.CONTINUE_AS_NEW_INITIATOR_RETRY:
		return Tag{Key: runInitiator, Value: retryRun}
	case enumspb.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE:
		return Tag{Key: runInitiator, Value: cronRun}
	default:
		return Tag{Key: runInitiator, Value: unknownRun}
	}
}

func FromUnversionedTag(version string) Tag {
	if version == "_unversioned_" {
		return Tag{Key: fromUnversioned, Value: trueValue}
	}
	return Tag{Key: fromUnversioned, Value: falseValue}
}

func ToUnversionedTag(version string) Tag {
	if version == "_unversioned_" {
		return Tag{Key: toUnversioned, Value: trueValue}
	}
	return Tag{Key: toUnversioned, Value: falseValue}
}

// ClientNameTag returns a new client_name tag for the SDK client name.
func ClientNameTag(value string) Tag {
	if len(value) == 0 {
		value = unknownValue
	}
	return Tag{Key: clientName, Value: value}
}

func IsInternalTag(internal bool) Tag {
	return Tag{Key: isInternal, Value: strconv.FormatBool(internal)}
}

func PersistenceDBKindTag(kind string) Tag {
	return Tag{Key: PersistenceDBKindTagName, Value: kind}
}

func HeaderCallsiteTag(kind string) Tag {
	return Tag{Key: headerCallsiteTagName, Value: kind}
}

func TimeoutTypeTag(timeoutType string) Tag {
	return Tag{Key: timeoutTypeTagName, Value: timeoutType}
}

// SessionAdmissionModeTag is the admission mode of the worker a workflow is bound to: single or multi session.
func SessionAdmissionModeTag(exclusive bool) Tag {
	if exclusive {
		return Tag{Key: sessionAdmissionModeTagName, Value: "single"}
	}
	return Tag{Key: sessionAdmissionModeTagName, Value: "multi"}
}

func ScalerShadowModeTag(enabled bool) Tag {
	v := falseValue
	if enabled {
		v = trueValue
	}
	return Tag{Key: ScalerShadowModeTagName, Value: v}
}
