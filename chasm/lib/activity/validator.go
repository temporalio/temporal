package activity

import (
	"strings"

	"github.com/google/uuid"
	activitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/priorities"
	"go.temporal.io/server/common/retrypolicy"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/common/util"
	"google.golang.org/protobuf/types/known/durationpb"
)

// ValidateAndNormalizeStandaloneActivity validates and normalizes the attributes for a standalone activity.
func ValidateAndNormalizeStandaloneActivity(
	activityID string,
	activityType string,
	getDefaultActivityRetrySettings dynamicconfig.TypedPropertyFnWithNamespaceFilter[retrypolicy.DefaultRetrySettings],
	maxIDLengthLimit int,
	namespaceName namespace.Name,
	options *activitypb.ActivityOptions,
	priority *commonpb.Priority,
) error {
	// Standalone activities always use user defined task queues, so we can enforce user defined task queue validation
	if err := tqid.NormalizeAndValidateUserDefined(options.TaskQueue, "", "", maxIDLengthLimit); err != nil {
		return err
	}

	err := validateActivityAttributes(activityID, activityType, getDefaultActivityRetrySettings,
		maxIDLengthLimit, namespaceName, options, priority)
	if err != nil {
		return err
	}

	if options.GetHandoffOptions() != nil {
		// TODO: Reuse shared handoff timeout validation for opted-in workflow activities when WFA
		// handoff is supported, preserving workflow-specific limits.
		defaults := getDefaultActivityRetrySettings(namespaceName.String())
		return validateAndNormalizeHandoffOptions(options, &defaults)
	}

	return validateAndNormalizeTimeouts(activityID, activityType, durationpb.New(0), options)
}

// ValidateAndNormalizeEmbeddedActivity validates and normalizes workflow activity attributes.
func ValidateAndNormalizeEmbeddedActivity(
	activityID string,
	activityType string,
	getDefaultActivityRetrySettings dynamicconfig.TypedPropertyFnWithNamespaceFilter[retrypolicy.DefaultRetrySettings],
	maxIDLengthLimit int,
	namespaceName namespace.Name,
	options *activitypb.ActivityOptions,
	priority *commonpb.Priority,
	runTimeout *durationpb.Duration,
	workflowTaskQueueName string,
) error {
	if err := tqid.NormalizeAndValidateUserDefined(options.TaskQueue, "", workflowTaskQueueName, maxIDLengthLimit); err != nil {
		return err
	}

	if options.GetHandoffOptions() != nil {
		err := validateActivityAttributes(
			activityID,
			activityType,
			getDefaultActivityRetrySettings,
			maxIDLengthLimit,
			namespaceName,
			options,
			priority,
		)
		if err != nil {
			return err
		}

		defaults := getDefaultActivityRetrySettings(namespaceName.String())
		if err := validateAndNormalizeHandoffOptions(options, &defaults); err != nil {
			return err
		}

		capActivityTimeouts(options, runTimeout)

		return nil
	}

	return validateAndNormalizeActivityAttributes(
		activityID,
		activityType,
		getDefaultActivityRetrySettings,
		maxIDLengthLimit,
		namespaceName,
		options,
		priority,
		runTimeout)
}

// ValidateAndNormalizeActivityAttributes validates and normalizes the common activity request attributes.
// This validation is shared by standalone and workflow activities.
// IMPORTANT: this method mutates the input params; in cases where it's critical to maintain immutability
// (i.e., when incoming request can potentially be retried), clone the params first before passing it in.
//
// The timeout normalization logic is as follows:
// 1. If ScheduleToClose is set, fill in missing ScheduleToStart and StartToClose from ScheduleToClose
// 2. If StartToClose is set but ScheduleToClose is not set, set ScheduleToClose to runTimeout, and fill in missing ScheduleToStart from runTimeout
// 3. If neither ScheduleToClose nor StartToClose is set, return error
// 4. Ensure all timeouts do not exceed runTimeout if runTimeout is set (>0)
// 5. Ensure HeartbeatTimeout does not exceed StartToClose
func validateAndNormalizeActivityAttributes(
	activityID string,
	activityType string,
	getDefaultActivityRetrySettings dynamicconfig.TypedPropertyFnWithNamespaceFilter[retrypolicy.DefaultRetrySettings],
	maxIDLengthLimit int,
	namespaceName namespace.Name,
	options *activitypb.ActivityOptions,
	priority *commonpb.Priority,
	runTimeout *durationpb.Duration,
) error {
	err := validateActivityAttributes(activityID, activityType, getDefaultActivityRetrySettings,
		maxIDLengthLimit, namespaceName, options, priority)
	if err != nil {
		return err
	}

	return validateAndNormalizeTimeouts(activityID, activityType, runTimeout, options)
}

func validateActivityAttributes(
	activityID, activityType string,
	getDefaultActivityRetrySettings dynamicconfig.TypedPropertyFnWithNamespaceFilter[retrypolicy.DefaultRetrySettings],
	maxIDLengthLimit int,
	namespaceName namespace.Name,
	options *activitypb.ActivityOptions,
	priority *commonpb.Priority,
) error {
	if activityID == "" {
		return serviceerror.NewInvalidArgument("activityId is not set")
	}
	if activityType == "" {
		return serviceerror.NewInvalidArgument("activityType is not set")
	}

	if err := validateActivityRetryPolicy(namespaceName, options.RetryPolicy, getDefaultActivityRetrySettings); err != nil {
		return err
	}

	if len(activityID) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("activityId exceeds length limit. Length=%d Limit=%d",
			len(activityID), maxIDLengthLimit)
	}
	if len(activityType) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("activityType exceeds length limit. Length=%d Limit=%d",
			len(activityType), maxIDLengthLimit)
	}

	if err := priorities.Validate(priority); err != nil {
		return serviceerror.NewInvalidArgumentf("invalid priorities: %v", err)
	}

	return nil
}

func validatePropagatedNexusSerializationContext(nexusContext *nexuspb.PropagatedSerializationContext, maxIDLengthLimit int) error {
	if len(nexusContext.GetEndpoint()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("Nexus serialization context endpoint exceeds length limit. Length=%d Limit=%d",
			len(nexusContext.GetEndpoint()), maxIDLengthLimit)
	}
	if len(nexusContext.GetService()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("Nexus serialization context service exceeds length limit. Length=%d Limit=%d",
			len(nexusContext.GetService()), maxIDLengthLimit)
	}
	if len(nexusContext.GetOperation()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("Nexus serialization context operation exceeds length limit. Length=%d Limit=%d",
			len(nexusContext.GetOperation()), maxIDLengthLimit)
	}
	return nil
}

func validateStartDelay(startDelay *durationpb.Duration) error {
	if err := timestamp.ValidateAndCapProtoDuration(startDelay); err != nil {
		return serviceerror.NewInvalidArgumentf("invalid StartDelay: %v", err)
	}
	return nil
}

func validateActivityRetryPolicy(
	namespaceName namespace.Name,
	retryPolicy *commonpb.RetryPolicy,
	getDefaultActivityRetrySettings dynamicconfig.TypedPropertyFnWithNamespaceFilter[retrypolicy.DefaultRetrySettings],
) error {
	if retryPolicy == nil {
		return nil
	}
	defaultActivityRetrySettings := getDefaultActivityRetrySettings(namespaceName.String())
	retrypolicy.EnsureDefaults(retryPolicy, defaultActivityRetrySettings)
	return retrypolicy.Validate(retryPolicy)
}

func validateAndNormalizeTimeouts(
	activityID string,
	activityType string,
	runTimeout *durationpb.Duration,
	options *activitypb.ActivityOptions,
) error {
	// Only attempt to deduce and fill in unspecified timeouts only when all timeouts are non-negative.
	if err := timestamp.ValidateAndCapProtoDuration(options.GetScheduleToCloseTimeout()); err != nil {
		return serviceerror.NewInvalidArgumentf("invalid ScheduleToCloseTimeout: %v", err)
	}
	if err := timestamp.ValidateAndCapProtoDuration(options.GetScheduleToStartTimeout()); err != nil {
		return serviceerror.NewInvalidArgumentf("invalid ScheduleToStartTimeout: %v", err)
	}
	if err := timestamp.ValidateAndCapProtoDuration(options.GetStartToCloseTimeout()); err != nil {
		return serviceerror.NewInvalidArgumentf("invalid StartToCloseTimeout: %v", err)
	}
	if err := timestamp.ValidateAndCapProtoDuration(options.GetHeartbeatTimeout()); err != nil {
		return serviceerror.NewInvalidArgumentf("invalid HeartbeatTimeout: %v", err)
	}

	scheduleToCloseSet := options.GetScheduleToCloseTimeout().AsDuration() > 0
	scheduleToStartSet := options.GetScheduleToStartTimeout().AsDuration() > 0
	startToCloseSet := options.GetStartToCloseTimeout().AsDuration() > 0

	if scheduleToCloseSet {
		if scheduleToStartSet {
			options.ScheduleToStartTimeout = timestamp.MinDurationPtr(options.ScheduleToStartTimeout, options.ScheduleToCloseTimeout)
		} else {
			options.ScheduleToStartTimeout = options.ScheduleToCloseTimeout
		}
		if startToCloseSet {
			options.StartToCloseTimeout = timestamp.MinDurationPtr(options.StartToCloseTimeout, options.ScheduleToCloseTimeout)
		} else {
			options.StartToCloseTimeout = options.ScheduleToCloseTimeout
		}
	} else if startToCloseSet {
		// We are in !validScheduleToClose due to the first if above
		options.ScheduleToCloseTimeout = runTimeout
		if !scheduleToStartSet {
			options.ScheduleToStartTimeout = runTimeout
		}
	} else {
		// Deduction failed as there's not enough information to fill in missing timeouts.
		return serviceerror.NewInvalidArgumentf("a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the activity. ActivityId=%s ActivityType=%s",
			activityID, activityType)
	}

	capActivityTimeouts(options, runTimeout)

	options.HeartbeatTimeout = timestamp.MinDurationPtr(options.HeartbeatTimeout, options.StartToCloseTimeout)

	return nil
}

// validateOriginalOptionsRestorable checks that a captured "original options" snapshot has enough
// information to safely restore. An activity persisted before original_options existed (or
// otherwise missing a snapshot) has original == nil; restoring it would silently wipe TaskQueue and
// both close/start timeouts, leaving an invalid activity configuration, so reject the request instead.
func validateOriginalOptionsRestorable(original *activitypb.ActivityOptions) error {
	if original.GetTaskQueue().GetName() == "" {
		return serviceerror.NewInvalidArgument("cannot restore original options: no original task queue was recorded for this activity")
	}

	noPhaseCoverage := original.GetHandoffOptions().GetStartToHandoffTimeout().AsDuration() <= 0 ||
		original.GetHandoffOptions().GetHandoffToCloseTimeout().AsDuration() <= 0
	if original.GetScheduleToCloseTimeout().AsDuration() <= 0 &&
		original.GetStartToCloseTimeout().AsDuration() <= 0 && noPhaseCoverage {
		return serviceerror.NewInvalidArgument("cannot restore original options: a positive schedule-to-close or start-to-close timeout, or both handoff phase timeouts, is required")
	}
	return nil
}

func validateAndNormalizeIDPolicy(req *workflowservice.StartActivityExecutionRequest) error {
	if req.GetIdReusePolicy() == enumspb.ACTIVITY_ID_REUSE_POLICY_UNSPECIFIED {
		req.IdReusePolicy = enumspb.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE
	}

	if req.GetIdConflictPolicy() == enumspb.ACTIVITY_ID_CONFLICT_POLICY_UNSPECIFIED {
		req.IdConflictPolicy = enumspb.ACTIVITY_ID_CONFLICT_POLICY_FAIL
	}

	return nil
}

// validateOnConflictOptions validates the on_conflict_options of a start request:
//   - attach_completion_callbacks requires attach_request_id. A completion callback is recorded
//     against the request ID (see addCompletionCallbacks, which keys the callback by request ID).
//   - attach_request_id requires at least one completion callback or link, since attaching a
//     request ID is only meaningful alongside something to attach.
//
// attach_links is independent and may be set on its own.
func validateOnConflictOptions(req *workflowservice.StartActivityExecutionRequest) error {
	onConflictOptions := req.GetOnConflictOptions()
	if onConflictOptions == nil {
		return nil
	}
	if onConflictOptions.GetAttachCompletionCallbacks() && !onConflictOptions.GetAttachRequestId() {
		return serviceerror.NewInvalidArgument(
			"on_conflict_options: attach_completion_callbacks requires attach_request_id to be set")
	}
	if onConflictOptions.GetAttachRequestId() &&
		len(req.GetCompletionCallbacks()) == 0 &&
		len(req.GetLinks()) == 0 {
		return serviceerror.NewInvalidArgument(
			"on_conflict_options: attach_request_id requires at least one completion callback or link")
	}
	return nil
}

func validateBlobSize(
	activityID string,
	blobSizeViolationTagValue string,
	blobSizeLimitError dynamicconfig.IntPropertyFnWithNamespaceFilter,
	blobSizeLimitWarn dynamicconfig.IntPropertyFnWithNamespaceFilter,
	blobSize int,
	logger log.Logger,
	namespaceName string,
) error {
	sizeWarnLimit := blobSizeLimitWarn(namespaceName)
	sizeErrorLimit := blobSizeLimitError(namespaceName)

	if blobSize > sizeWarnLimit {
		logger.Warn("Activity blob size exceeds the warning limit.",
			tag.WorkflowNamespace(namespaceName),
			tag.ActivityID(activityID),
			tag.ActivitySize(int64(blobSize)),
			tag.BlobSizeViolationOperation(blobSizeViolationTagValue))
	}

	if blobSize > sizeErrorLimit {
		return common.ErrBlobSizeExceedsLimit
	}

	return nil
}

func validateAndNormalizeSearchAttributes(
	req *workflowservice.StartActivityExecutionRequest,
	saMapperProvider searchattribute.MapperProvider,
	saValidator *searchattribute.Validator,
) error {
	namespaceName := req.GetNamespace()

	// Unalias search attributes for validation.
	saToValidate := req.SearchAttributes
	if saMapperProvider != nil && saToValidate != nil {
		var err error
		saToValidate, err = searchattribute.UnaliasFields(saMapperProvider, saToValidate, namespaceName)
		if err != nil {
			return err
		}
	}

	if err := saValidator.Validate(saToValidate, namespaceName); err != nil {
		return err
	}

	return saValidator.ValidateSize(saToValidate, namespaceName)
}

func validateAndNormalizeDescribeActivityExecutionRequest(
	req *workflowservice.DescribeActivityExecutionRequest,
	maxIDLengthLimit int,
) error {
	if req.GetActivityId() == "" {
		return serviceerror.NewInvalidArgument("activity ID is required")
	}
	if len(req.GetActivityId()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("activity ID exceeds length limit. Length=%d Limit=%d",
			len(req.GetActivityId()), maxIDLengthLimit)
	}
	hasRunID := req.GetRunId() != ""
	hasLongPollToken := len(req.GetLongPollToken()) > 0

	if hasLongPollToken && !hasRunID {
		return serviceerror.NewInvalidArgument("run id is required when long poll token is provided")
	}
	if hasRunID {
		_, err := uuid.Parse(req.GetRunId())
		if err != nil {
			return serviceerror.NewInvalidArgument("invalid run id: must be a valid UUID")
		}
	}
	return nil
}

func validateAndNormalizePollActivityExecutionRequest(
	req *workflowservice.PollActivityExecutionRequest,
	maxIDLengthLimit int,
) error {
	if req.GetActivityId() == "" {
		return serviceerror.NewInvalidArgument("activity ID is required")
	}
	if len(req.GetActivityId()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("activity ID exceeds length limit. Length=%d Limit=%d",
			len(req.GetActivityId()), maxIDLengthLimit)
	}
	if runID := req.GetRunId(); runID != "" {
		_, err := uuid.Parse(runID)
		if err != nil {
			return serviceerror.NewInvalidArgument("invalid run id: must be a valid UUID")
		}
	}
	return nil
}

func validateAndNormalizeStartRequest(
	req *workflowservice.StartActivityExecutionRequest,
	config *Config,
	logger log.Logger,
	saMapperProvider searchattribute.MapperProvider,
	saValidator *searchattribute.Validator,
) error {
	maxIDLengthLimit := config.MaxIDLengthLimit()
	if len(req.GetRequestId()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("request ID exceeds length limit. Length=%d Limit=%d",
			len(req.GetRequestId()), maxIDLengthLimit)
	}

	if len(req.GetIdentity()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("identity exceeds length limit. Length=%d Limit=%d",
			len(req.GetIdentity()), maxIDLengthLimit)
	}

	if err := validateAndNormalizeIDPolicy(req); err != nil {
		return err
	}

	if err := validateBlobSize(
		req.GetActivityId(),
		"StartActivityExecution",
		config.BlobSizeLimitError,
		config.BlobSizeLimitWarn,
		req.Input.Size(),
		logger,
		req.GetNamespace()); err != nil {
		return serviceerror.NewInvalidArgument("input exceeds length limit")
	}
	if err := validateUserMetadata(
		req.GetNamespace(),
		req.GetUserMetadata(),
		config,
	); err != nil {
		return err
	}

	if req.GetSearchAttributes() != nil {
		if err := validateAndNormalizeSearchAttributes(req, saMapperProvider, saValidator); err != nil {
			return err
		}
	}

	return nil
}

func validateUserMetadata(
	namespaceName string,
	metadata *sdkpb.UserMetadata,
	config *Config,
) error {
	summarySize := metadata.GetSummary().Size()
	if limit := config.MaxUserMetadataSummarySize(namespaceName); summarySize > limit {
		return serviceerror.NewInvalidArgumentf(
			"user_metadata.summary exceeds size limit. Length=%d Limit=%d", summarySize, limit)
	}
	detailsSize := metadata.GetDetails().Size()
	if limit := config.MaxUserMetadataDetailsSize(namespaceName); detailsSize > limit {
		return serviceerror.NewInvalidArgumentf(
			"user_metadata.details exceeds size limit. Length=%d Limit=%d", detailsSize, limit)
	}
	return nil
}

func validateAndNormalizeRequestCancelActivityExecutionRequest(
	req *workflowservice.RequestCancelActivityExecutionRequest,
	maxIDLengthLimit int,
	blobSizeLimitError dynamicconfig.IntPropertyFnWithNamespaceFilter,
	blobSizeLimitWarn dynamicconfig.IntPropertyFnWithNamespaceFilter,
	logger log.Logger,
) error {
	if req.GetActivityId() == "" {
		return serviceerror.NewInvalidArgument("activity ID is required")
	}

	if len(req.GetActivityId()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("activity ID exceeds length limit. Length=%d Limit=%d",
			len(req.GetActivityId()), maxIDLengthLimit)
	}

	if err := validateAndNormalizeRequestID(&req.RequestId, maxIDLengthLimit); err != nil {
		return err
	}

	if len(req.GetIdentity()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("identity exceeds length limit. Length=%d Limit=%d",
			len(req.GetIdentity()), maxIDLengthLimit)
	}

	if runID := req.GetRunId(); runID != "" {
		_, err := uuid.Parse(runID)
		if err != nil {
			return serviceerror.NewInvalidArgument("invalid run id: must be a valid UUID")
		}
	}

	err := validateBlobSize(
		req.GetActivityId(),
		"RequestCancelActivityExecution",
		blobSizeLimitError,
		blobSizeLimitWarn,
		len(req.GetReason()),
		logger,
		req.GetNamespace())
	if err != nil {
		return serviceerror.NewInvalidArgument("reason exceeds length limit")
	}

	return nil
}

// supportedActivityOptionsUpdatePaths is the allowlist of update_mask paths (in camelCase JSON
// form, as produced by util.ConvertPathToCamel) that UpdateActivityExecutionOptions supports.
// It must stay in sync with the fields handled in MergeActivityOptions.
var supportedActivityOptionsUpdatePaths = map[string]struct{}{
	"taskQueue.name":                                {},
	"scheduleToCloseTimeout":                        {},
	"scheduleToStartTimeout":                        {},
	"startToCloseTimeout":                           {},
	"heartbeatTimeout":                              {},
	"priority":                                      {},
	"priority.priorityKey":                          {},
	"priority.fairnessKey":                          {},
	"priority.fairnessWeight":                       {},
	"retryPolicy":                                   {},
	"retryPolicy.initialInterval":                   {},
	"retryPolicy.backoffCoefficient":                {},
	"retryPolicy.maximumInterval":                   {},
	"retryPolicy.maximumAttempts":                   {},
	"startDelay":                                    {},
	"handoffOptions":                                {},
	"handoffOptions.startToHandoffTimeout":          {},
	"handoffOptions.handoffToCloseTimeout":          {},
	"handoffOptions.heartbeatTimeout":               {},
	"handoffOptions.retryPolicy":                    {},
	"handoffOptions.retryPolicy.initialInterval":    {},
	"handoffOptions.retryPolicy.backoffCoefficient": {},
	"handoffOptions.retryPolicy.maximumInterval":    {},
	"handoffOptions.retryPolicy.maximumAttempts":    {},
}

//nolint:revive // cyclomatic: per-field validation of a field-mask update requires explicit handling of each field
func ValidateAndNormalizeUpdateActivityExecutionOptionsRequest(
	req *workflowservice.UpdateActivityExecutionOptionsRequest,
	getDefaultActivityRetrySettings dynamicconfig.TypedPropertyFnWithNamespaceFilter[retrypolicy.DefaultRetrySettings],
	maxIDLengthLimit int,
) error {
	if err := validateAndNormalizeRequestID(&req.RequestId, maxIDLengthLimit); err != nil {
		return err
	}

	if req.GetActivityId() == "" {
		return serviceerror.NewInvalidArgument("activity ID is required")
	}

	if len(req.GetActivityId()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("activity ID exceeds length limit. Length=%d Limit=%d",
			len(req.GetActivityId()), maxIDLengthLimit)
	}

	if len(req.GetIdentity()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("identity exceeds length limit. Length=%d Limit=%d",
			len(req.GetIdentity()), maxIDLengthLimit)
	}

	if runID := req.GetRunId(); runID != "" {
		_, err := uuid.Parse(runID)
		if err != nil {
			return serviceerror.NewInvalidArgument("invalid run id: must be a valid UUID")
		}
	}

	if len(req.GetUpdateMask().GetPaths()) > 0 && req.GetRestoreOriginal() {
		return serviceerror.NewInvalidArgument("Both UpdateMask and RestoreOriginal are provided")
	}

	if req.GetRestoreOriginal() {
		return nil
	}

	if req.GetActivityOptions() == nil {
		return serviceerror.NewInvalidArgument("ActivityOptions are not provided")
	}
	if req.GetUpdateMask() == nil {
		return serviceerror.NewInvalidArgument("UpdateMask is not provided")
	}
	if len(req.GetUpdateMask().GetPaths()) == 0 {
		return serviceerror.NewInvalidArgument("UpdateMask must specify at least one path")
	}
	for _, path := range req.GetUpdateMask().GetPaths() {
		jsonPath := strings.Join(util.ConvertPathToCamel(path), ".")
		if _, ok := supportedActivityOptionsUpdatePaths[jsonPath]; !ok {
			return serviceerror.NewInvalidArgumentf("unsupported update_mask path: %q", path)
		}
	}

	opts := req.GetActivityOptions()
	updateFields := util.ParseFieldMask(req.GetUpdateMask())

	// TaskQueue: enforce user-defined task queue to prevent scheduling on reserved queues
	// (e.g. the internal per-namespace-worker task queue).
	if _, ok := updateFields["taskQueue.name"]; ok {
		if err := tqid.NormalizeAndValidateUserDefined(opts.GetTaskQueue(), "", "", maxIDLengthLimit); err != nil {
			return err
		}
	}

	// Timeouts: validate each timeout value that is being updated.
	if _, ok := updateFields["scheduleToCloseTimeout"]; ok {
		if err := timestamp.ValidateAndCapProtoDuration(opts.GetScheduleToCloseTimeout()); err != nil {
			return serviceerror.NewInvalidArgumentf("invalid ScheduleToCloseTimeout: %v", err)
		}
	}
	if _, ok := updateFields["scheduleToStartTimeout"]; ok {
		if err := timestamp.ValidateAndCapProtoDuration(opts.GetScheduleToStartTimeout()); err != nil {
			return serviceerror.NewInvalidArgumentf("invalid ScheduleToStartTimeout: %v", err)
		}
	}
	if _, ok := updateFields["startToCloseTimeout"]; ok {
		if err := timestamp.ValidateAndCapProtoDuration(opts.GetStartToCloseTimeout()); err != nil {
			return serviceerror.NewInvalidArgumentf("invalid StartToCloseTimeout: %v", err)
		}
	}
	if _, ok := updateFields["heartbeatTimeout"]; ok {
		if err := timestamp.ValidateAndCapProtoDuration(opts.GetHeartbeatTimeout()); err != nil {
			return serviceerror.NewInvalidArgumentf("invalid HeartbeatTimeout: %v", err)
		}
	}

	// Priority: validate the full priority when replacing it, or validate individual sub-fields.
	if _, ok := updateFields["priority"]; ok {
		if err := priorities.Validate(opts.GetPriority()); err != nil {
			return err
		}
	}
	if _, ok := updateFields["priority.priorityKey"]; ok {
		if opts.GetPriority().GetPriorityKey() < 0 {
			return priorities.ErrInvalidPriority
		}
	}
	if _, ok := updateFields["priority.fairnessKey"]; ok {
		if err := priorities.ValidateFairnessKey(opts.GetPriority().GetFairnessKey()); err != nil {
			return err
		}
	}
	if _, ok := updateFields["priority.fairnessWeight"]; ok {
		if opts.GetPriority().GetFairnessWeight() < 0 {
			return priorities.ErrInvalidFairnessWeight
		}
	}

	// RetryPolicy: validate the full policy when replacing it, or validate individual sub-fields.
	if _, ok := updateFields["retryPolicy"]; ok {
		if opts.RetryPolicy == nil {
			opts.RetryPolicy = &commonpb.RetryPolicy{}
		}
		retrypolicy.EnsureDefaults(opts.RetryPolicy, getDefaultActivityRetrySettings(req.GetNamespace()))
		if err := retrypolicy.Validate(opts.GetRetryPolicy()); err != nil {
			return err
		}
	}
	if _, ok := updateFields["retryPolicy.initialInterval"]; ok {
		if err := timestamp.ValidateAndCapProtoDuration(opts.GetRetryPolicy().GetInitialInterval()); err != nil {
			return serviceerror.NewInvalidArgumentf("invalid InitialInterval set on retry policy: %v", err)
		}
	}
	if _, ok := updateFields["retryPolicy.backoffCoefficient"]; ok {
		if opts.GetRetryPolicy().GetBackoffCoefficient() < 1 {
			return serviceerror.NewInvalidArgument("BackoffCoefficient cannot be less than 1 on retry policy.")
		}
	}
	if _, ok := updateFields["retryPolicy.maximumInterval"]; ok {
		if err := timestamp.ValidateAndCapProtoDuration(opts.GetRetryPolicy().GetMaximumInterval()); err != nil {
			return serviceerror.NewInvalidArgumentf("invalid MaximumInterval set on retry policy: %v", err)
		}
	}
	if _, ok := updateFields["retryPolicy.maximumAttempts"]; ok {
		if opts.GetRetryPolicy().GetMaximumAttempts() < 0 {
			return serviceerror.NewInvalidArgument("MaximumAttempts cannot be negative on retry policy.")
		}
	}

	if util.FieldMaskHasPathOrSubPath(updateFields, "handoffOptions") {
		return validateHandoffOptionsUpdate(opts, updateFields, getDefaultActivityRetrySettings(req.GetNamespace()))
	}

	return nil
}

func validateAndNormalizeDeleteActivityExecutionRequest(
	req *workflowservice.DeleteActivityExecutionRequest,
	maxIDLengthLimit int,
) error {
	if req.GetActivityId() == "" {
		return serviceerror.NewInvalidArgument("activity ID is required")
	}

	if len(req.GetActivityId()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("activity ID exceeds length limit. Length=%d Limit=%d",
			len(req.GetActivityId()), maxIDLengthLimit)
	}

	if runID := req.GetRunId(); runID != "" {
		_, err := uuid.Parse(runID)
		if err != nil {
			return serviceerror.NewInvalidArgument("invalid run id: must be a valid UUID")
		}
	}

	return nil
}

func validateAndNormalizeTerminateActivityExecutionRequest(
	req *workflowservice.TerminateActivityExecutionRequest,
	maxIDLengthLimit int,
	blobSizeLimitError dynamicconfig.IntPropertyFnWithNamespaceFilter,
	blobSizeLimitWarn dynamicconfig.IntPropertyFnWithNamespaceFilter,
	logger log.Logger,
) error {
	if req.GetActivityId() == "" {
		return serviceerror.NewInvalidArgument("activity ID is required")
	}

	if len(req.GetActivityId()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("activity ID exceeds length limit. Length=%d Limit=%d",
			len(req.GetActivityId()), maxIDLengthLimit)
	}

	if err := validateAndNormalizeRequestID(&req.RequestId, maxIDLengthLimit); err != nil {
		return err
	}

	if len(req.GetIdentity()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("identity exceeds length limit. Length=%d Limit=%d",
			len(req.GetIdentity()), maxIDLengthLimit)
	}

	if runID := req.GetRunId(); runID != "" {
		_, err := uuid.Parse(runID)
		if err != nil {
			return serviceerror.NewInvalidArgument("invalid run id: must be a valid UUID")
		}
	}

	err := validateBlobSize(
		req.GetActivityId(),
		"TerminateActivityExecution",
		blobSizeLimitError,
		blobSizeLimitWarn,
		len(req.GetReason()),
		logger,
		req.GetNamespace())
	if err != nil {
		return serviceerror.NewInvalidArgument("reason exceeds length limit")
	}

	return nil
}

func validateAndNormalizePauseActivityExecutionRequest(
	req *workflowservice.PauseActivityExecutionRequest,
	maxIDLengthLimit int,
	blobSizeLimitError dynamicconfig.IntPropertyFnWithNamespaceFilter,
	blobSizeLimitWarn dynamicconfig.IntPropertyFnWithNamespaceFilter,
	logger log.Logger,
) error {
	if err := validateAndNormalizeRequestID(&req.RequestId, maxIDLengthLimit); err != nil {
		return err
	}
	if req.GetActivityId() == "" {
		return serviceerror.NewInvalidArgument("activity ID is required")
	}
	if len(req.GetActivityId()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("activity ID exceeds length limit. Length=%d Limit=%d",
			len(req.GetActivityId()), maxIDLengthLimit)
	}
	if len(req.GetIdentity()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("identity exceeds length limit. Length=%d Limit=%d",
			len(req.GetIdentity()), maxIDLengthLimit)
	}
	if runID := req.GetRunId(); runID != "" {
		_, err := uuid.Parse(runID)
		if err != nil {
			return serviceerror.NewInvalidArgument("invalid run id: must be a valid UUID")
		}
	}
	if err := validateBlobSize(
		req.GetActivityId(),
		"PauseActivityExecution",
		blobSizeLimitError,
		blobSizeLimitWarn,
		len(req.GetReason()),
		logger,
		req.GetNamespace()); err != nil {
		return serviceerror.NewInvalidArgument("reason exceeds length limit")
	}
	return nil
}

func validateAndNormalizeResetActivityExecutionRequest(
	req *workflowservice.ResetActivityExecutionRequest,
	maxIDLengthLimit int,
) error {
	if err := validateAndNormalizeRequestID(&req.RequestId, maxIDLengthLimit); err != nil {
		return err
	}

	if req.GetActivityId() == "" {
		return serviceerror.NewInvalidArgument("activity ID is required")
	}
	if len(req.GetActivityId()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("activity ID exceeds length limit. Length=%d Limit=%d",
			len(req.GetActivityId()), maxIDLengthLimit)
	}
	if len(req.GetIdentity()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("identity exceeds length limit. Length=%d Limit=%d",
			len(req.GetIdentity()), maxIDLengthLimit)
	}
	if runID := req.GetRunId(); runID != "" {
		_, err := uuid.Parse(runID)
		if err != nil {
			return serviceerror.NewInvalidArgument("invalid run id: must be a valid UUID")
		}
	}
	return validateJitter(req.GetJitter())
}

func validateAndNormalizeUnpauseActivityExecutionRequest(
	req *workflowservice.UnpauseActivityExecutionRequest,
	maxIDLengthLimit int,
) error {
	if err := validateAndNormalizeRequestID(&req.RequestId, maxIDLengthLimit); err != nil {
		return err
	}

	if req.GetActivityId() == "" {
		return serviceerror.NewInvalidArgument("activity ID is required")
	}
	if len(req.GetActivityId()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("activity ID exceeds length limit. Length=%d Limit=%d",
			len(req.GetActivityId()), maxIDLengthLimit)
	}
	if len(req.GetIdentity()) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("identity exceeds length limit. Length=%d Limit=%d",
			len(req.GetIdentity()), maxIDLengthLimit)
	}
	if runID := req.GetRunId(); runID != "" {
		_, err := uuid.Parse(runID)
		if err != nil {
			return serviceerror.NewInvalidArgument("invalid run id: must be a valid UUID")
		}
	}
	return validateJitter(req.GetJitter())
}

func validateAndNormalizeRequestID(requestID *string, maxIDLengthLimit int) error {
	if *requestID == "" {
		*requestID = uuid.NewString()
	}
	if len(*requestID) > maxIDLengthLimit {
		return serviceerror.NewInvalidArgumentf("request ID exceeds length limit. Length=%d Limit=%d",
			len(*requestID), maxIDLengthLimit)
	}
	return nil
}

func validateJitter(jitter *durationpb.Duration) error {
	if err := timestamp.ValidateAndCapProtoDuration(jitter); err != nil {
		return serviceerror.NewInvalidArgumentf("invalid jitter: %v", err)
	}
	return nil
}

// validateAndExtractHandoffRequest validates public input and extracts the token and routing ID.
func validateAndExtractHandoffRequest(
	request *workflowservice.RespondActivityTaskHandoffRequest,
	maxIDLength int,
) (*tokenspb.Task, string, error) {
	if len(request.GetTaskToken()) == 0 {
		return nil, "", serviceerror.NewInvalidArgument("task token is required")
	}

	if len(request.GetIdentity()) > maxIDLength {
		return nil, "", serviceerror.NewInvalidArgumentf("identity exceeds length limit. Length=%d Limit=%d",
			len(request.GetIdentity()), maxIDLength)
	}

	token, err := tasktoken.NewSerializer().Deserialize(request.GetTaskToken())
	if err != nil {
		return nil, "", serviceerror.NewInvalidArgument("invalid activity task token")
	}

	businessID, err := validateAndExtractHandoffTaskToken(token)
	if err != nil {
		return nil, "", err
	}

	return token, businessID, nil
}

func validateAndExtractHandoffTaskToken(token *tokenspb.Task) (string, error) {
	if token.GetNamespaceId() == "" {
		return "", serviceerror.NewInvalidArgument("invalid activity task token")
	}

	if token.GetAttempt() <= 0 {
		return "", serviceerror.NewInvalidArgument("activity task token attempt must be positive")
	}

	businessID := token.GetWorkflowId()
	if len(token.GetComponentRef()) != 0 {
		ref, err := tasktoken.NewSerializer().DeserializeChasmComponentRef(token.GetComponentRef())
		if err != nil {
			return "", serviceerror.NewInvalidArgument("malformed activity component reference")
		}

		if ref.GetNamespaceId() == "" {
			return "", serviceerror.NewInvalidArgument("activity component reference is missing namespace ID")
		}

		if ref.GetBusinessId() == "" {
			return "", serviceerror.NewInvalidArgument("activity component reference is missing business ID")
		}

		standalone := ref.GetArchetypeId() == ArchetypeID && len(ref.GetComponentPath()) == 0
		embedded := ref.GetArchetypeId() == chasm.WorkflowArchetypeID && len(ref.GetComponentPath()) > 0 && token.GetWorkflowId() == ref.GetBusinessId()
		if !standalone && !embedded {
			return "", serviceerror.NewInvalidArgument("activity task token does not reference an activity")
		}

		if ref.GetNamespaceId() != token.GetNamespaceId() {
			return "", serviceerror.NewInvalidArgument("token does not match namespace")
		}

		businessID = ref.GetBusinessId()
	}

	if businessID == "" {
		return "", serviceerror.NewInvalidArgument("activity task token does not identify an activity execution")
	}

	return businessID, nil
}

// validateAndNormalizeHandoffOptions normalizes opted-in options in place. Callers clone first and
// apply any workflow-specific outer bounds before calling. Start-to-close stays disabled when
// unset, including when schedule-to-close is positive. Phase-only coverage need not bound queue wait.
// A nil retryDefaults preserves the stored policy; creation and policy replacements supply defaults.
// Invalid user options return InvalidArgument. A nil projection is a caller error; legacy absence is a no-op.
func validateAndNormalizeHandoffOptions(options *activitypb.ActivityOptions, retryDefaults *retrypolicy.DefaultRetrySettings) error {
	if options == nil {
		return serviceerror.NewInternal("activity options projection is nil")
	}

	if options.GetHandoffOptions() == nil {
		return nil
	}

	handoff := options.GetHandoffOptions()
	for _, timeout := range []struct {
		name  string
		value *durationpb.Duration
	}{
		{name: "ScheduleToCloseTimeout", value: options.ScheduleToCloseTimeout},
		{name: "ScheduleToStartTimeout", value: options.ScheduleToStartTimeout},
		{name: "StartToCloseTimeout", value: options.StartToCloseTimeout},
		{name: "HeartbeatTimeout", value: options.HeartbeatTimeout},
		{name: "HandoffOptions.StartToHandoffTimeout", value: handoff.StartToHandoffTimeout},
		{name: "HandoffOptions.HandoffToCloseTimeout", value: handoff.HandoffToCloseTimeout},
		{name: "HandoffOptions.HeartbeatTimeout", value: handoff.HeartbeatTimeout},
	} {
		if err := timestamp.ValidateAndCapProtoDuration(timeout.value); err != nil {
			return serviceerror.NewInvalidArgumentf("invalid %s: %v", timeout.name, err)
		}
	}

	if options.GetStartToCloseTimeout().AsDuration() <= 0 && options.GetScheduleToCloseTimeout().AsDuration() <= 0 &&
		(handoff.GetStartToHandoffTimeout().AsDuration() <= 0 || handoff.GetHandoffToCloseTimeout().AsDuration() <= 0) {
		return serviceerror.NewInvalidArgument("a positive start-to-close or schedule-to-close timeout, or both handoff phase timeouts, is required")
	}

	if retryDefaults != nil {
		if handoff.RetryPolicy == nil {
			handoff.RetryPolicy = &commonpb.RetryPolicy{}
		}

		retrypolicy.EnsureDefaults(handoff.RetryPolicy, *retryDefaults)
	}

	if err := retrypolicy.Validate(handoff.RetryPolicy); err != nil {
		return err
	}

	options.StartToCloseTimeout = capPositive(options.StartToCloseTimeout, options.ScheduleToCloseTimeout)
	if options.GetScheduleToCloseTimeout().AsDuration() > 0 {
		if options.GetScheduleToStartTimeout().AsDuration() <= 0 {
			options.ScheduleToStartTimeout = durationpb.New(options.ScheduleToCloseTimeout.AsDuration())
		} else {
			options.ScheduleToStartTimeout = capPositive(options.ScheduleToStartTimeout, options.ScheduleToCloseTimeout)
		}
	}

	handoff.StartToHandoffTimeout = capPositive(handoff.StartToHandoffTimeout, options.StartToCloseTimeout, options.ScheduleToCloseTimeout)
	handoff.HandoffToCloseTimeout = capPositive(handoff.HandoffToCloseTimeout, options.StartToCloseTimeout, options.ScheduleToCloseTimeout)

	handoff.HeartbeatTimeout = capPositive(handoff.HeartbeatTimeout, handoff.StartToHandoffTimeout, options.StartToCloseTimeout, options.ScheduleToCloseTimeout)
	options.HeartbeatTimeout = capPositive(options.HeartbeatTimeout, handoff.HandoffToCloseTimeout, options.StartToCloseTimeout, options.ScheduleToCloseTimeout)

	return nil
}

func capPositive(value *durationpb.Duration, bounds ...*durationpb.Duration) *durationpb.Duration {
	if value.AsDuration() <= 0 {
		return value
	}

	result := value.AsDuration()
	for _, bound := range bounds {
		if limit := bound.AsDuration(); limit > 0 && limit < result {
			result = limit
		}
	}

	return durationpb.New(result)
}

// validateHandoffOptionsUpdate validates selected values; coverage is checked after merging with stored options.
func validateHandoffOptionsUpdate(options *activitypb.ActivityOptions, fields map[string]struct{}, defaults retrypolicy.DefaultRetrySettings) error {
	handoff := options.GetHandoffOptions()
	if util.FieldMaskHasSubPath(fields, "handoffOptions") && handoff == nil {
		return serviceerror.NewInvalidArgument("HandoffOptions is not provided")
	}

	if util.FieldMaskHasSubPath(fields, "handoffOptions.retryPolicy") && handoff.GetRetryPolicy() == nil {
		return serviceerror.NewInvalidArgument("HandoffOptions.RetryPolicy is not provided")
	}

	if handoff == nil {
		return nil
	}

	_, replaceOptions := fields["handoffOptions"]
	for _, field := range []struct {
		path, name string
		value      *durationpb.Duration
	}{
		{path: "handoffOptions.startToHandoffTimeout", name: "StartToHandoffTimeout", value: handoff.StartToHandoffTimeout},
		{path: "handoffOptions.handoffToCloseTimeout", name: "HandoffToCloseTimeout", value: handoff.HandoffToCloseTimeout},
		{path: "handoffOptions.heartbeatTimeout", name: "HeartbeatTimeout", value: handoff.HeartbeatTimeout},
	} {
		if _, selected := fields[field.path]; selected || replaceOptions {
			if err := timestamp.ValidateAndCapProtoDuration(field.value); err != nil {
				return serviceerror.NewInvalidArgumentf("invalid HandoffOptions.%s: %v", field.name, err)
			}
		}
	}

	return validateHandoffRetryPolicyUpdate(handoff, fields, defaults)
}

func validateHandoffRetryPolicyUpdate(
	handoff *activitypb.HandoffOptions,
	fields map[string]struct{},
	defaults retrypolicy.DefaultRetrySettings,
) error {
	if _, replacePolicy := fields["handoffOptions.retryPolicy"]; replacePolicy {
		if handoff.RetryPolicy == nil {
			handoff.RetryPolicy = &commonpb.RetryPolicy{}
		}

		retrypolicy.EnsureDefaults(handoff.RetryPolicy, defaults)
		return retrypolicy.Validate(handoff.RetryPolicy)
	}

	if _, replaceOptions := fields["handoffOptions"]; replaceOptions && handoff.GetRetryPolicy() != nil {
		// Validate a copy so omitted-policy intent remains available to the History update path.
		policy := common.CloneProto(handoff.GetRetryPolicy())
		retrypolicy.EnsureDefaults(policy, defaults)
		return retrypolicy.Validate(policy)
	}

	policy := handoff.GetRetryPolicy()
	for _, field := range []struct {
		path, name string
		value      *durationpb.Duration
	}{
		{path: "handoffOptions.retryPolicy.initialInterval", name: "InitialInterval", value: policy.GetInitialInterval()},
		{path: "handoffOptions.retryPolicy.maximumInterval", name: "MaximumInterval", value: policy.GetMaximumInterval()},
	} {
		if _, selected := fields[field.path]; selected {
			if err := timestamp.ValidateAndCapProtoDuration(field.value); err != nil {
				return serviceerror.NewInvalidArgumentf("invalid handoff %s: %v", field.name, err)
			}
		}
	}

	if _, selected := fields["handoffOptions.retryPolicy.backoffCoefficient"]; selected && policy.GetBackoffCoefficient() < 1 {
		return serviceerror.NewInvalidArgument("handoff BackoffCoefficient cannot be less than 1")
	}

	if _, selected := fields["handoffOptions.retryPolicy.maximumAttempts"]; selected && policy.GetMaximumAttempts() < 0 {
		return serviceerror.NewInvalidArgument("handoff MaximumAttempts cannot be negative")
	}

	return nil
}

// capActivityTimeouts caps enabled activity timeouts at maxTimeout, preserving disabled values.
func capActivityTimeouts(options *activitypb.ActivityOptions, maxTimeout *durationpb.Duration) {
	maxTimeoutDuration := maxTimeout.AsDuration()
	if maxTimeoutDuration <= 0 {
		return
	}

	for _, timeout := range []**durationpb.Duration{
		&options.ScheduleToCloseTimeout,
		&options.ScheduleToStartTimeout,
		&options.StartToCloseTimeout,
		&options.HeartbeatTimeout,
	} {
		if (*timeout).AsDuration() > maxTimeoutDuration {
			*timeout = maxTimeout
		}
	}

	if handoff := options.GetHandoffOptions(); handoff != nil {
		for _, timeout := range []**durationpb.Duration{
			&handoff.StartToHandoffTimeout,
			&handoff.HandoffToCloseTimeout,
			&handoff.HeartbeatTimeout,
		} {
			*timeout = capPositive(*timeout, maxTimeout)
		}
	}
}
