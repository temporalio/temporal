package workflow

import (
	"context"

	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/chasm"
	callbackspb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/effect"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/hsm"
	"go.temporal.io/server/service/history/hsm/callbacks"
	historyi "go.temporal.io/server/service/history/interfaces"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TaskSessionDirective marks a task pushed to the sticky queue of the worker its workflow is bound to, so Matching can
// check that worker's heartbeats. A bound workflow's sticky queue is its bound worker's queue, so any sticky push of a
// bound workflow goes there. Tasks of unbound workflows, and tasks pushed to the normal queue, carry no directive.
func TaskSessionDirective(sessionState *persistencespb.SessionState, taskQueue *taskqueuepb.TaskQueue) *taskqueuespb.TaskSessionDirective {
	if sessionState == nil || taskQueue.GetKind() != enumspb.TASK_QUEUE_KIND_STICKY {
		return nil
	}
	return &taskqueuespb.TaskSessionDirective{
		IsExclusiveWorkerAssigned: sessionState.GetExclusiveWorker(),
	}
}

// IsSingleSessionDirective reports whether the directive marks a task for the single-session worker its workflow is
// bound to.
func IsSingleSessionDirective(directive *taskqueuespb.TaskSessionDirective) bool {
	return directive.GetIsExclusiveWorkerAssigned()
}

// IsMultiSessionDirective reports whether the directive marks a task for the multi-session worker its workflow is bound
// to.
func IsMultiSessionDirective(directive *taskqueuespb.TaskSessionDirective) bool {
	return directive != nil && !directive.GetIsExclusiveWorkerAssigned()
}

func failWorkflowTask(
	mutableState historyi.MutableState,
	workflowTask *historyi.WorkflowTaskInfo,
	workflowTaskFailureCause enumspb.WorkflowTaskFailedCause,
) (*historypb.HistoryEvent, error) {

	// IMPORTANT: wtFailedEvent can be nil under some circumstances. Specifically, if WT is transient.
	wtFailedEvent, err := mutableState.AddWorkflowTaskFailedEvent(
		workflowTask,
		workflowTaskFailureCause,
		nil,
		consts.IdentityHistoryService,
		nil,
		"",
		"",
		"",
		0,
	)
	if err != nil {
		return nil, err
	}

	mutableState.FlushBufferedEvents()
	return wtFailedEvent, nil
}

func ScheduleWorkflowTask(
	mutableState historyi.MutableState,
) error {

	if mutableState.HasPendingWorkflowTask() {
		return nil
	}

	if mutableState.IsWorkflowExecutionStatusPaused() {
		return nil // workflow is paused, do not schedule a workflow task.
	}

	_, err := mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	if err != nil {
		return serviceerror.NewInternal("Failed to add workflow task scheduled event.")
	}
	return nil
}

func TimeoutWorkflow(
	mutableState historyi.MutableState,
	retryState enumspb.RetryState,
	continuedRunID string,
) error {

	if workflowTask := mutableState.GetStartedWorkflowTask(); workflowTask != nil {
		if _, err := failWorkflowTask(
			mutableState,
			workflowTask,
			enumspb.WORKFLOW_TASK_FAILED_CAUSE_FORCE_CLOSE_COMMAND,
		); err != nil {
			return err
		}
	}

	_, err := mutableState.AddTimeoutWorkflowEvent(
		retryState,
		continuedRunID,
	)
	return err
}

// TerminateWorkflow writes a WorkflowExecutionTerminated event. If a workflow
// task is currently started it is failed first, and then the terminate event
// is added.
func TerminateWorkflow(
	mutableState historyi.MutableState,
	terminateReason string,
	terminateDetails *commonpb.Payloads,
	terminateIdentity string,
	deleteAfterTerminate bool,
	links []*commonpb.Link,
) error {

	if workflowTask := mutableState.GetStartedWorkflowTask(); workflowTask != nil {
		if _, err := failWorkflowTask(
			mutableState,
			workflowTask,
			enumspb.WORKFLOW_TASK_FAILED_CAUSE_FORCE_CLOSE_COMMAND,
		); err != nil {
			return err
		}
	}

	_, err := mutableState.AddWorkflowExecutionTerminatedEvent(
		terminateReason,
		terminateDetails,
		terminateIdentity,
		deleteAfterTerminate,
		links,
	)
	return err
}

func ForceTerminateWorkflow(
	mutableState historyi.MutableState,
	terminateReason string,
	terminateDetails *commonpb.Payloads,
	terminateIdentity string,
	deleteAfterTerminate bool,
	links []*commonpb.Link,
	metricsHandler metrics.Handler,
	forceTerminationReason metrics.ReasonString,
) error {
	if err := TerminateWorkflow(
		mutableState,
		terminateReason,
		terminateDetails,
		terminateIdentity,
		deleteAfterTerminate,
		links,
	); err != nil {
		return err
	}

	namespaceName := ""
	if namespaceEntry := mutableState.GetNamespaceEntry(); namespaceEntry != nil {
		namespaceName = namespaceEntry.Name().String()
	}

	metrics.ExecutionForceTerminations.With(metricsHandler).Record(
		1,
		metrics.NamespaceTag(namespaceName),
		metrics.ArchetypeTag(chasm.WorkflowArchetype),
		metrics.ReasonTag(forceTerminationReason),
	)
	return nil
}

// FindAutoResetPoint returns the auto reset point
func FindAutoResetPoint(
	timeSource clock.TimeSource,
	verifyChecksum func(string) error,
	autoResetPoints *workflowpb.ResetPoints,
) (string, *workflowpb.ResetPointInfo) {
	if autoResetPoints == nil {
		return "", nil
	}
	now := timeSource.Now()
	for _, p := range autoResetPoints.Points {
		if err := verifyChecksum(p.GetBinaryChecksum()); err != nil && p.GetResettable() {
			expireTime := timestamp.TimeValue(p.GetExpireTime())
			if !expireTime.IsZero() && now.After(expireTime) {
				// reset point has expired and we may already deleted the history
				continue
			}
			return err.Error(), p
		}
	}
	return "", nil
}

func WithEffects(effects effect.Controller, ms historyi.MutableState) MutableStateWithEffects {
	return MutableStateWithEffects{
		MutableState: ms,
		Controller:   effects,
	}
}

type MutableStateWithEffects struct {
	historyi.MutableState
	effect.Controller
}

func (mse MutableStateWithEffects) CanAddEvent() bool {
	// Event can be added to the history if workflow is still running.
	return mse.IsWorkflowExecutionRunning()
}

// HasCallbackAttachment reports whether callbacks were already attached for requestID.
func (mse MutableStateWithEffects) HasCallbackAttachment(updateID, requestID string) (bool, error) {
	// TODO: Propagate the caller's context through update.EventStore. This lookup is in-memory today,
	// but CHASM component reads may use persistence once partial loading is supported.
	storesUpdateCallbacksInChasm := mse.StoresUpdateCallbacksInChasm()
	if !storesUpdateCallbacksInChasm && mse.HasRequestID(requestID) {
		return true, nil
	}
	// Check CHASM for existing attachments even when new Update callbacks are disabled.
	wf, chasmCtx, err := readCallbackWorkflow(context.Background(), mse.MutableState)
	if err != nil {
		return false, err
	}
	if wf == nil {
		// Normal retries used the workflow-wide request ID before CHASM ownership checks.
		return storesUpdateCallbacksInChasm && mse.HasRequestID(requestID), nil
	}
	return wf.HasUpdateCallbackAttachmentForRequestID(chasmCtx, updateID, requestID), nil
}

// ResolveCallbackAttachmentEventReference prefers the CHASM WorkflowUpdate reference and
// falls back to legacy mutable state for attachments written by older servers.
func ResolveCallbackAttachmentEventReference(
	ctx context.Context,
	mutableState historyi.MutableState,
	updateID string,
	requestID string,
) (chasmworkflow.CallbackAttachmentEventReference, bool, error) {
	wf, chasmCtx, err := readCallbackWorkflow(ctx, mutableState)
	if wf != nil {
		if reference, found := wf.CallbackAttachmentEventReference(chasmCtx, updateID, requestID); found {
			return reference, true, nil
		}
	}

	if requestIDInfo := mutableState.GetExecutionState().GetRequestIds()[requestID]; requestIDInfo != nil && requestIDInfo.GetAttachTime() == nil {
		return chasmworkflow.CallbackAttachmentEventReference{
			EventType: requestIDInfo.GetEventType(),
			EventID:   requestIDInfo.GetEventId(),
		}, true, nil
	}

	return chasmworkflow.CallbackAttachmentEventReference{}, false, err
}

func readCallbackWorkflow(
	ctx context.Context,
	mutableState historyi.MutableState,
) (*chasmworkflow.Workflow, chasm.Context, error) {
	if !mutableState.ChasmEnabled() {
		return nil, nil, nil
	}
	wf, chasmCtx, err := mutableState.ChasmWorkflowComponentReadOnly(ctx)
	if err != nil {
		// Older executions may not have a CHASM Workflow root.
		if common.IsNotFoundError(err) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	return wf, chasmCtx, nil
}

// HasUpdateCallbackAttachment checks CHASM ownership for reset reapply independently of whether
// new Update callbacks can be stored in CHASM.
func HasUpdateCallbackAttachment(ctx context.Context, ms historyi.MutableState, updateID, requestID string) (bool, error) {
	if updateID == "" {
		return false, nil
	}
	wf, chasmCtx, err := readCallbackWorkflow(ctx, ms)
	if err != nil || wf == nil {
		return false, err
	}
	return wf.HasUpdateCallbackAttachmentForRequestID(chasmCtx, updateID, requestID), nil
}

// GetEffectiveDeployment returns the effective deployment in the following order:
//  1. DeploymentVersionTransition.Deployment: this is returned when the wf is transitioning to a
//     new deployment
//  2. VersioningOverride target: this is returned when user has set a PINNED override or
//     pending one-time move at wf start time, or later via UpdateWorkflowExecutionOptions.
//  3. Deployment: this is returned when there is no transition and no override (the most
//     common case). Deployment is set based on the worker-sent deployment in the latest WFT
//     completion. Exception: if Deployment is set but the workflow's effective behavior is
//     UNSPECIFIED, it means the workflow is unversioned, so effective deployment will be nil.
//
// Note: Deployment objects are immutable, never change their fields.
//
//nolint:revive // cognitive complexity to reduce after old code clean up
func GetEffectiveDeployment(versioningInfo *workflowpb.WorkflowExecutionVersioningInfo) *deploymentpb.Deployment {
	if versioningInfo == nil {
		return nil
	} else if transition := versioningInfo.GetVersionTransition(); transition != nil {
		if v := transition.GetDeploymentVersion(); v != nil { // v0.32
			return worker_versioning.DeploymentFromExternalDeploymentVersion(v)
		}
		v, _ := worker_versioning.WorkerDeploymentVersionFromStringV31(transition.GetVersion()) //nolint:staticcheck // SA1019: worker versioning v0.31
		return worker_versioning.DeploymentFromDeploymentVersion(v)
	} else if transition := versioningInfo.GetDeploymentTransition(); transition != nil { // //nolint:staticcheck // SA1019: worker versioning v0.30
		return transition.GetDeployment()
	} else if overrideTarget := worker_versioning.GetOverrideTargetDeploymentVersion(versioningInfo.GetVersioningOverride()); overrideTarget != nil {
		// Pinned and pending one-time overrides route to their stored target version.
		return worker_versioning.DeploymentFromExternalDeploymentVersion(overrideTarget)
	} else if GetEffectiveVersioningBehavior(versioningInfo) != enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED || // v0.30 and v0.31 auto-upgrade
		versioningInfo.GetVersioningOverride().GetAutoUpgrade() { // v0.32 auto-upgrade
		//nolint:revive // nesting will be reduced after old code clean up
		if v := versioningInfo.GetDeploymentVersion(); v != nil { // v0.32 auto-upgrade
			return worker_versioning.DeploymentFromExternalDeploymentVersion(v)
		}
		if v := versioningInfo.GetVersion(); v != "" { // //nolint:staticcheck // SA1019: worker versioning v0.31
			dv, _ := worker_versioning.WorkerDeploymentVersionFromStringV31(v)
			return worker_versioning.DeploymentFromDeploymentVersion(dv)
		}
		return versioningInfo.GetDeployment() // //nolint:staticcheck // SA1019: worker versioning v0.30
	}
	return nil
}

// GetEffectiveVersioningBehavior returns the effective versioning behavior in the following
// order:
//  1. DeploymentVersionTransition: if there is a transition, then effective behavior is AUTO_UPGRADE.
//  2. VersioningOverride behavior: this is returned when user has set a behavior override
//     or pending one-time move at wf start time, or later via UpdateWorkflowExecutionOptions.
//  3. Behavior: this is returned when there is no override (most common case). Behavior is
//     set based on the worker-sent deployment in the latest WFT completion.
func GetEffectiveVersioningBehavior(versioningInfo *workflowpb.WorkflowExecutionVersioningInfo) enumspb.VersioningBehavior {
	if versioningInfo == nil {
		return enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED
	} else if t := versioningInfo.GetVersionTransition(); t != nil {
		return enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE
	}
	return getVersioningBehaviorIgnoringTransition(versioningInfo)
}

// getVersioningBehaviorIgnoringTransition returns the current behavior as if there were no ongoing transition.
func getVersioningBehaviorIgnoringTransition(versioningInfo *workflowpb.WorkflowExecutionVersioningInfo) enumspb.VersioningBehavior {
	if override := versioningInfo.GetVersioningOverride(); override != nil {
		return worker_versioning.ExtractVersioningBehaviorFromOverride(override)
	}
	return versioningInfo.GetBehavior()
}

// OverrideChangesVersioning returns true if an override update moves the workflow to another version or behavior. before
// and after must differ only in their versioning override, and both must still hold the ongoing transition, if any.
func OverrideChangesVersioning(before, after *workflowpb.WorkflowExecutionVersioningInfo) bool {
	if !GetEffectiveDeployment(before).Equal(GetEffectiveDeployment(after)) ||
		GetEffectiveVersioningBehavior(before) != GetEffectiveVersioningBehavior(after) {
		return true
	}
	// During a transition the effective deployment and behavior are the transition's, so they do not show that the
	// workflow is now pinned. Pinning ends the transition. An update of other options, such as priority, applies the
	// same override again and must not end it.
	inTransition := after.GetVersionTransition() != nil || after.GetDeploymentTransition() != nil //nolint:staticcheck // SA1019: worker versioning v0.30
	return inTransition &&
		!proto.Equal(before.GetVersioningOverride(), after.GetVersioningOverride()) &&
		getVersioningBehaviorIgnoringTransition(after) == enumspb.VERSIONING_BEHAVIOR_PINNED
}

// ShouldReapplyEvent returns true if the event should be reapplied to the workflow execution.
func ShouldReapplyEvent(stateMachineRegistry *hsm.Registry, event *historypb.HistoryEvent) bool {
	switch event.GetEventType() { // nolint:exhaustive
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED:
		return true
	case enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
		enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED:
		// command events are never cherry-picked; user logic reschedules the command instead
		return false
	}

	// events registered in the hsm framework that are potentially cherry-pickable
	// CONSIDER: also check the CHASM workflow registry once HSM nexus events are removed.
	if _, ok := stateMachineRegistry.EventDefinition(event.GetEventType()); ok {
		return true
	}

	return false
}

func getCompletionCallbacksAsProtoSlice(ctx context.Context, ms historyi.MutableState) ([]*commonpb.Callback, error) {
	coll := callbacks.MachineCollection(ms.HSM())
	result := make([]*commonpb.Callback, 0, coll.Size())
	for _, node := range coll.List() {
		cb, err := coll.Data(node.Key.ID)
		if err != nil {
			return nil, err
		}
		if _, ok := cb.Trigger.Variant.(*persistencespb.CallbackInfo_Trigger_WorkflowClosed); !ok {
			continue
		}
		cbSpec, err := PersistenceCallbackToAPICallback(cb.Callback)
		if err != nil {
			return nil, err
		}
		result = append(result, cbSpec)
	}

	// Collect CHASM callbacks
	if ms.ChasmEnabled() {
		wf, ctx, err := ms.ChasmWorkflowComponentReadOnly(ctx)
		if err != nil {
			return nil, err
		}

		for _, field := range wf.Callbacks {
			cb := field.Get(ctx)
			// Only include callbacks in STANDBY state (not already triggered)
			if cb.Status != callbackspb.CALLBACK_STATUS_STANDBY {
				continue
			}
			// Convert CHASM callback to API callback
			cbSpec, err := cb.ToAPICallback()
			if err != nil {
				return nil, err
			}
			result = append(result, cbSpec)
		}
	}
	// }

	return result, nil
}

func PersistenceCallbackToAPICallback(cb *persistencespb.Callback) (*commonpb.Callback, error) {
	res := &commonpb.Callback{
		Links: cb.GetLinks(),
	}
	switch variant := cb.Variant.(type) {
	case *persistencespb.Callback_Nexus_:
		res.Variant = &commonpb.Callback_Nexus_{
			Nexus: &commonpb.Callback_Nexus{
				Url:    variant.Nexus.GetUrl(),
				Header: variant.Nexus.GetHeader(),
			},
		}
	default:
		data, err := proto.Marshal(cb)
		if err != nil {
			return nil, err
		}
		res.Variant = &commonpb.Callback_Internal_{
			Internal: &commonpb.Callback_Internal{
				Data: data,
			},
		}
	}
	return res, nil
}

func timeNotSet(ts *timestamppb.Timestamp) bool {
	return ts == nil || ts.AsTime().IsZero()
}
