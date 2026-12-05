package history

import (
	"context"
	"errors"
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/contextutil"
	"go.temporal.io/server/common/convert"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/softassert"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/deletemanager"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/workflow"
	"go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/fx"
)

type (
	ChasmEngine struct {
		executionCache         cache.Cache
		shardController        shard.Controller
		registry               *chasm.Registry
		config                 *configs.Config
		notifier               *ChasmNotifier
		logger                 log.Logger
		historyServiceResolver membership.ServiceResolver
		hostInfoProvider       membership.HostInfoProvider
	}

	newExecutionParams struct {
		executionRef     chasm.ComponentRef
		executionContext historyi.WorkflowContext
		mutableState     historyi.MutableState
		snapshot         *persistence.WorkflowSnapshot
		events           []*persistence.WorkflowEvents
	}

	currentExecutionInfo struct {
		createRequestID string
		*persistence.CurrentWorkflowConditionFailedError
	}
)

var defaultTransitionOptions = chasm.TransitionOptions{
	ReusePolicy:    chasm.BusinessIDReusePolicyAllowDuplicate,
	ConflictPolicy: chasm.BusinessIDConflictPolicyFail,
	RequestID:      "",
	Speculative:    false,
}

var ChasmEngineModule = fx.Options(
	fx.Provide(NewChasmNotifier),
	fx.Provide(newChasmEngine),
	fx.Provide(func(impl *ChasmEngine) chasm.Engine { return impl }),
	fx.Invoke(func(impl *ChasmEngine, shardController shard.Controller) {
		impl.SetShardController(shardController)
	}),
)

func newChasmEngine(
	executionCache cache.Cache,
	registry *chasm.Registry,
	config *configs.Config,
	notifier *ChasmNotifier,
	logger log.Logger,
	historyServiceResolver membership.ServiceResolver,
	hostInfoProvider membership.HostInfoProvider,
) *ChasmEngine {
	return &ChasmEngine{
		executionCache:         executionCache,
		registry:               registry,
		config:                 config,
		notifier:               notifier,
		logger:                 logger,
		historyServiceResolver: historyServiceResolver,
		hostInfoProvider:       hostInfoProvider,
	}
}

// This is for breaking fx cycle dependency.
// ChasmEngine -> ShardController -> ShardContextFactory -> HistoryEngineFactory -> QueueFactory -> ChasmEngine
func (e *ChasmEngine) SetShardController(
	shardController shard.Controller,
) {
	e.shardController = shardController
}

func (e *ChasmEngine) NotifyExecution(key chasm.ExecutionKey) {
	e.notifier.Notify(key)
}

func (e *ChasmEngine) setContextMetadata(
	ctx context.Context,
	chasmTree *chasm.Node,
) chasm.Context {
	chasmContext := chasm.NewContext(ctx, chasmTree)

	rootComponent, err := chasmTree.Component(chasmContext, chasm.ComponentRef{})
	if err != nil {
		executionKey := chasmContext.ExecutionKey()
		e.logger.Error(
			"Failed to resolve CHASM root component for context metadata",
			tag.WorkflowNamespaceID(executionKey.NamespaceID),
			tag.WorkflowID(executionKey.BusinessID),
			tag.WorkflowRunID(executionKey.RunID),
			tag.Error(err),
		)
		return chasmContext
	}

	root, ok := rootComponent.(chasm.RootComponent)
	if !ok {
		softassert.Fail(
			e.logger,
			"root node must implement RootComponent interface",
			tag.NewStringTag("component_type", fmt.Sprintf("%T", rootComponent)),
		)
		return chasmContext
	}

	for key, value := range root.ContextMetadata(chasmContext) {
		contextutil.ContextMetadataSet(ctx, key, value)
	}

	return chasmContext
}

func chasmTreeFromMutableState(
	logger log.Logger,
	mutableState historyi.MutableState,
) (*chasm.Node, error) {
	chasmTree, ok := mutableState.ChasmTree().(*chasm.Node)
	if !ok {
		return nil, softassert.UnexpectedInternalErr(
			logger,
			"CHASM tree implementation not properly wired up",
			fmt.Errorf("encountered type: %T, expected type: %T", mutableState.ChasmTree(), &chasm.Node{}),
		)
	}
	return chasmTree, nil
}

func (e *ChasmEngine) setContextMetadataFromMutableState(
	ctx context.Context,
	mutableState historyi.MutableState,
) {
	chasmTree, err := chasmTreeFromMutableState(e.logger, mutableState)
	if err != nil {
		e.logger.Error("Failed to resolve CHASM tree for context metadata", tag.Error(err))
		return
	}
	e.setContextMetadata(ctx, chasmTree)
}

func (e *ChasmEngine) StartExecution(
	ctx context.Context,
	executionRef chasm.ComponentRef,
	startFn func(chasm.MutableContext) (chasm.RootComponent, error),
	opts ...chasm.TransitionOption,
) (chasm.StartExecutionResult, error) {
	options := e.constructTransitionOptions(opts...)
	result, err := e.startExecution(ctx, executionRef, startFn, options)
	return result, e.convertError(err, executionRef, options.RequestID)
}

func (e *ChasmEngine) prepareStartExecution(
	ctx context.Context,
	ref chasm.ComponentRef,
) (historyi.ShardContext, chasm.ArchetypeID, error) {
	shardContext, err := e.getShardContext(ctx, ref)
	if err != nil {
		return nil, chasm.UnspecifiedArchetypeID, err
	}

	_, err = api.GetActiveNamespace(shardContext, namespace.ID(ref.NamespaceID), ref.BusinessID)
	if err != nil {
		return nil, chasm.UnspecifiedArchetypeID, err
	}

	archetypeID, err := ref.ArchetypeID(e.registry)
	if err != nil {
		return nil, chasm.UnspecifiedArchetypeID, err
	}
	return shardContext, archetypeID, nil
}

func (e *ChasmEngine) startExecution(
	ctx context.Context,
	executionRef chasm.ComponentRef,
	startFn func(chasm.MutableContext) (chasm.RootComponent, error),
	options chasm.TransitionOptions,
) (result chasm.StartExecutionResult, retErr error) {
	shardContext, archetypeID, err := e.prepareStartExecution(ctx, executionRef)
	if err != nil {
		return chasm.StartExecutionResult{}, err
	}

	if executionRef.RunID != "" {
		return chasm.StartExecutionResult{}, serviceerror.NewUnimplemented("setting runID is not supported for StartExecution")
	}

	if options.Speculative || options.SpeculativeIf != nil {
		return chasm.StartExecutionResult{}, chasm.ErrSpeculativeStartExecution
	}

	currentExecutionReleaseFn, err := e.lockCurrentExecution(
		ctx,
		shardContext,
		namespace.ID(executionRef.NamespaceID),
		executionRef.BusinessID,
		archetypeID,
	)
	if err != nil {
		return chasm.StartExecutionResult{}, err
	}
	defer func() {
		currentExecutionReleaseFn(retErr)
	}()

	newExecutionParams, err := e.createNewExecution(
		ctx,
		shardContext,
		executionRef,
		archetypeID,
		startFn,
		options,
	)
	if err != nil {
		return chasm.StartExecutionResult{}, err
	}

	currentRunInfo, hasCurrentRun, err := e.persistAsBrandNew(
		ctx,
		shardContext,
		newExecutionParams,
	)
	if err != nil {
		// Even though Created is false, it's not guaranteed the execution wasn't created.
		// The persistence layer writes history events outside the main transaction, so on errors
		// like network timeouts etc., the operation outcome is ambiguous.
		return chasm.StartExecutionResult{}, err
	}
	if !hasCurrentRun {
		e.setContextMetadataFromMutableState(ctx, newExecutionParams.mutableState)
		serializedRef, err := newExecutionParams.executionRef.Serialize(e.registry)
		if err != nil {
			// Created is true here because persistAsBrandNew succeeded, but we failed to serialize the ref.
			return chasm.StartExecutionResult{
				ExecutionKey: newExecutionParams.executionRef.ExecutionKey,
				Created:      true,
			}, err
		}
		return chasm.StartExecutionResult{
			ExecutionKey: newExecutionParams.executionRef.ExecutionKey,
			ExecutionRef: serializedRef,
			Created:      true,
		}, nil
	}

	return e.handleExecutionConflict(
		ctx,
		shardContext,
		newExecutionParams,
		currentRunInfo,
		options,
	)
}

func (e *ChasmEngine) UpdateWithStartExecution(
	ctx context.Context,
	executionRef chasm.ComponentRef,
	startFn func(chasm.MutableContext) (chasm.RootComponent, error),
	updateFn func(chasm.MutableContext, chasm.Component) error,
	opts ...chasm.TransitionOption,
) (chasm.EngineUpdateWithStartExecutionResult, error) {
	options := e.constructTransitionOptions(opts...)
	updateTransitionOptions := callerTransitionOptions(opts...)

	result, err := e.updateWithStartExecution(ctx, executionRef, startFn, updateFn, options, updateTransitionOptions)
	return result, e.convertError(err, executionRef, options.RequestID)
}

func (e *ChasmEngine) updateWithStartExecution(
	ctx context.Context,
	executionRef chasm.ComponentRef,
	startFn func(chasm.MutableContext) (chasm.RootComponent, error),
	updateFn func(chasm.MutableContext, chasm.Component) error,
	options chasm.TransitionOptions,
	updateTransitionOptions chasm.TransitionOptions,
) (result chasm.EngineUpdateWithStartExecutionResult, retError error) {
	shardContext, archetypeID, err := e.prepareStartExecution(ctx, executionRef)
	if err != nil {
		return chasm.EngineUpdateWithStartExecutionResult{}, err
	}

	if executionRef.RunID != "" {
		return chasm.EngineUpdateWithStartExecutionResult{}, serviceerror.NewUnimplemented("setting runID is not supported for UpdateWithStartExecution")
	}

	if options.AssumeNew {
		// Try the create first. On a conflict with an existing current run, fall through to the
		// lookup-first path below, which handles the running and closed cases.
		executionKey, newExecutionRef, created, err := e.startAndUpdateExecution(
			ctx,
			shardContext,
			executionRef,
			archetypeID,
			startFn,
			updateFn,
			options,
		)
		if err == nil {
			return chasm.EngineUpdateWithStartExecutionResult{
				ExecutionKey: executionKey,
				ExecutionRef: newExecutionRef,
				Created:      created,
			}, nil
		}
		if _, ok := errors.AsType[*persistence.CurrentWorkflowConditionFailedError](err); !ok {
			return chasm.EngineUpdateWithStartExecutionResult{}, err
		}
	}

	_, executionLease, err := e.getExecutionLease(ctx, executionRef)
	switch err.(type) {
	case nil:
		if executionLease.GetMutableState().IsWorkflowExecutionRunning() {
			return e.updateRunningForUpdateWithStart(
				ctx,
				shardContext,
				executionLease,
				executionRef,
				updateFn,
				updateTransitionOptions,
			)
		}

		defer func() {
			executionLease.GetReleaseFn()(retError)
		}()

		return e.startNewForClosedExecution(
			ctx,
			shardContext,
			executionLease,
			executionRef,
			archetypeID,
			startFn,
			updateFn,
			options,
		)
	case *serviceerror.NotFound:
		executionKey, newExecutionRef, created, err := e.startAndUpdateExecution(
			ctx,
			shardContext,
			executionRef,
			archetypeID,
			startFn,
			updateFn,
			options,
		)
		if err != nil {
			return chasm.EngineUpdateWithStartExecutionResult{}, err
		}
		return chasm.EngineUpdateWithStartExecutionResult{
			ExecutionKey: executionKey,
			ExecutionRef: newExecutionRef,
			Created:      created,
		}, nil
	default:
		return chasm.EngineUpdateWithStartExecutionResult{}, err
	}
}

// Used after verified is Running and We want to update. All from a WithStart type command
func (e *ChasmEngine) updateRunningForUpdateWithStart(
	ctx context.Context,
	shardContext historyi.ShardContext,
	executionLease api.WorkflowLease,
	executionRef chasm.ComponentRef,
	updateFn func(chasm.MutableContext, chasm.Component) error,
	transitionOptions chasm.TransitionOptions,
) (result chasm.EngineUpdateWithStartExecutionResult, retError error) {
	mutableState := executionLease.GetMutableState()
	runningRef := executionRef
	runningRef.RunID = mutableState.GetWorkflowKey().RunID

	// A retry that already updated (or created) this execution returns it without running updateFn
	// again, the same way StartExecution returns the existing run for a retried start. This runs before
	// the conflict policy check, so a retry succeeds even under BusinessIDConflictPolicyFail.
	if transitionOptions.RequestID != "" && mutableState.HasRequestID(transitionOptions.RequestID) {
		executionLease.GetReleaseFn()(nil)
		serializedRef, err := runningRef.Serialize(e.registry)
		if err != nil {
			return chasm.EngineUpdateWithStartExecutionResult{}, err
		}
		return chasm.EngineUpdateWithStartExecutionResult{
			ExecutionKey: runningRef.ExecutionKey,
			ExecutionRef: serializedRef,
			Created:      false,
			Deduplicated: true,
		}, nil
	}

	if err := runningExecutionAllowsUpdate(shardContext, executionRef, mutableState, transitionOptions.ConflictPolicy); err != nil {
		executionLease.GetReleaseFn()(nil)
		return chasm.EngineUpdateWithStartExecutionResult{}, err
	}

	defer func() {
		executionLease.GetReleaseFn()(retError)
	}()

	serializedRef, err := e.applyUpdateWithLease(ctx, shardContext, executionLease, runningRef, updateFn, transitionOptions, true)
	if err != nil {
		return chasm.EngineUpdateWithStartExecutionResult{}, err
	}
	return chasm.EngineUpdateWithStartExecutionResult{
		ExecutionKey: runningRef.ExecutionKey,
		ExecutionRef: serializedRef,
		Created:      false,
	}, nil
}

// startNewForClosedExecution handles starting a new execution when we already hold a lease on a
// closed execution. It creates the new execution first, then delegates to handleExecutionConflict
// for policy checks and persistence.
func (e *ChasmEngine) startNewForClosedExecution(
	ctx context.Context,
	shardContext historyi.ShardContext,
	executionLease api.WorkflowLease,
	executionRef chasm.ComponentRef,
	archetypeID chasm.ArchetypeID,
	startFn func(chasm.MutableContext) (chasm.RootComponent, error),
	updateFn func(chasm.MutableContext, chasm.Component) error,
	options chasm.TransitionOptions,
) (chasm.EngineUpdateWithStartExecutionResult, error) {
	newExecutionParams, err := e.createNewExecutionWithUpdate(
		ctx,
		shardContext,
		executionRef,
		archetypeID,
		startFn,
		updateFn,
		options,
	)
	if err != nil {
		return chasm.EngineUpdateWithStartExecutionResult{}, err
	}

	currentRunInfo := currentExecutionInfoFromMutableState(executionLease.GetMutableState())
	// handleExecutionConflict returns the closed run without creating newExecutionParams when the
	// request ID was already used on it.
	_, deduplicated := currentRunInfo.RequestIDs[options.RequestID]

	result, err := e.handleExecutionConflict(ctx, shardContext, newExecutionParams, currentRunInfo, options)
	if err != nil {
		return chasm.EngineUpdateWithStartExecutionResult{}, err
	}
	return chasm.EngineUpdateWithStartExecutionResult{
		ExecutionKey: result.ExecutionKey,
		ExecutionRef: result.ExecutionRef,
		Created:      result.Created,
		Deduplicated: deduplicated,
	}, nil
}

// applyUpdateWithLease applies an update function to a component within a held lease,
// persists the changes, and returns the serialized component reference.
func (e *ChasmEngine) applyUpdateWithLease(
	ctx context.Context,
	shardContext historyi.ShardContext,
	executionLease api.WorkflowLease,
	ref chasm.ComponentRef,
	updateFn func(chasm.MutableContext, chasm.Component) error,
	transitionOptions chasm.TransitionOptions,
	isStartRequestID bool,
) ([]byte, error) {
	mutableState := executionLease.GetMutableState()
	chasmTree, err := chasmTreeFromMutableState(shardContext.GetLogger(), mutableState)
	if err != nil {
		return nil, err
	}

	mutableContext := chasm.NewMutableContext(ctx, chasmTree)
	component, err := chasmTree.Component(mutableContext, ref)
	if err != nil {
		return nil, err
	}

	if err := updateFn(mutableContext, component); err != nil {
		return nil, err
	}

	// Record the accepted request ID so a later reuse is deduplicated. The dedup check itself runs
	// earlier, before updateFn.
	if transitionOptions.RequestID != "" {
		if isStartRequestID {
			mutableState.AttachChasmRequestID(transitionOptions.RequestID)
		} else if err := e.recordUpdateRequestID(mutableState, chasmTree, transitionOptions); err != nil {
			return nil, err
		}
	}

	chasmContext := e.setContextMetadata(ctx, chasmTree)

	decision := chasm.TransitionDecision{PersistNow: true}
	if transitionOptions.Speculative || (transitionOptions.SpeculativeIf != nil && transitionOptions.SpeculativeIf()) {
		if err := chasmTree.ApplySpeculativeTransition(ctx); err != nil {
			return nil, err
		}
		if decision, err = chasmTree.SpeculativeTransitionDecision(ctx); err != nil {
			return nil, err
		}
	}

	deleteOnClose := false
	if decision.PersistNow {
		if deleteOnClose, err = e.shouldDeleteOnClose(chasmContext, shardContext, mutableState, chasmTree); err != nil {
			return nil, err
		}
	}

	if deleteOnClose {
		if err := e.deleteClosedExecution(ctx, shardContext, executionLease); err != nil {
			return nil, err
		}
	} else if decision.PersistNow {
		// The write is skipped if the update has nothing to persist, e.g. when it only changed ephemeral components.
		// Pollers aren't notified then, just as for a persisted write without CHASM node changes: no persisted state
		// changed, so no poll predicate can change. In verify mode the write isn't skipped, but is checked to persist
		// nothing that skipping it would have dropped.
		// TODO: Remove verify mode (VerifyCHASMSkipCleanUpdates and verifyOnly) once the skip is enabled by default.
		// It's only there to validate the skip during its rollout.
		nsName := mutableState.GetNamespaceEntry().Name().String()
		verifyOnly := e.config.VerifyCHASMSkipCleanUpdates(nsName)
		skipped := false
		if verifyOnly || e.config.EnableCHASMSkipCleanUpdates(nsName) {
			if skipped, err = mutableState.CloseTransactionIfClean(verifyOnly); err != nil {
				return nil, err
			}
		}
		if !skipped {
			if err := executionLease.GetContext().UpdateWorkflowExecutionAsActive(ctx, shardContext); err != nil {
				return nil, err
			}
		}
	} else {
		// The transition stays in the cached mutable state until the next normal transaction closes.
		if err := mutableState.ValidateChasmSpeculativeTransition(); err != nil {
			return nil, err
		}
		if decision.NotifyPollers {
			e.notifyPollers(mutableState.GetWorkflowKey())
		}
	}

	serializedRef, err := mutableContext.Ref(component)
	if err != nil {
		if errors.As(err, new(*serviceerror.NotFound)) {
			// The update may legitimately delete the addressed component, in which case
			// there is no new ref to return even though the transition succeeded.
			return nil, nil
		}
		return nil, serviceerror.NewInternalf("componentRef: %+v: %s", ref, err)
	}

	return serializedRef, nil
}

func (e *ChasmEngine) notifyPollers(workflowKey definition.WorkflowKey) {
	e.NotifyExecution(chasm.ExecutionKey{
		NamespaceID: workflowKey.NamespaceID,
		BusinessID:  workflowKey.WorkflowID,
		RunID:       workflowKey.RunID,
	})
}

// shouldDeleteOnClose reports whether the update closes an execution whose root component asks for it to be deleted
// on close, and the execution can be deleted without cleaning up visibility or other clusters.
func (e *ChasmEngine) shouldDeleteOnClose(
	chasmContext chasm.Context,
	shardContext historyi.ShardContext,
	mutableState historyi.MutableState,
	chasmTree *chasm.Node,
) (bool, error) {
	executionInfo := mutableState.GetExecutionInfo()
	// The execution state is updated when the transaction closes, so it is still running if this update closes it.
	if !mutableState.IsWorkflowExecutionRunning() || !executionInfo.GetVisibilityNeverQueued() {
		return false, nil
	}
	nsEntry := mutableState.GetNamespaceEntry()
	if nsEntry.ReplicationPolicy() != namespace.ReplicationPolicyOneCluster ||
		nsEntry.ActiveClusterName(namespace.RoutingKey{ID: executionInfo.GetWorkflowId()}) !=
			shardContext.GetClusterMetadata().GetCurrentClusterName() {
		return false, nil
	}
	rootComponent, err := chasmTree.Component(chasmContext, chasm.ComponentRef{})
	if err != nil {
		return false, err
	}
	deletable, ok := rootComponent.(chasm.DeleteOnCloseComponent)
	return ok && rootComponent.LifecycleState(chasmContext).IsClosed() && deletable.DeleteOnClose(chasmContext), nil
}

// deleteClosedExecution closes the transaction in memory and deletes the execution instead of persisting the
// transaction. The context keeps the closed mutable state for pollers notified of the close. If the closed
// execution can't be deleted, it's persisted with its retention tasks instead.
func (e *ChasmEngine) deleteClosedExecution(
	ctx context.Context,
	shardContext historyi.ShardContext,
	executionLease api.WorkflowLease,
) error {
	mutableState := executionLease.GetMutableState()
	mutation, _, err := mutableState.CloseTransactionAsMutation(ctx, historyi.TransactionPolicyActive)
	if err != nil {
		return err
	}
	if hasTasksOutsideExecution(mutation) {
		return persistClosedExecution(ctx, shardContext, mutableState, mutation, persistence.UpdateWorkflowModeUpdateCurrent)
	}

	branchToken, err := mutableState.GetCurrentBranchToken()
	if err != nil {
		return err
	}
	// The execution never queued a visibility task, and its namespace has no other cluster to replicate the delete to.
	stage := tasks.DeleteWorkflowExecutionStageVisibility | tasks.DeleteWorkflowExecutionStageReplication
	workflowKey := mutableState.GetWorkflowKey()
	// Unlike the update it replaces, this delete isn't fenced by the shard range ID, so a host that lost the shard
	// without noticing can still delete an execution that the new owner has changed.
	err = shardContext.DeleteWorkflowExecution(
		ctx,
		workflowKey,
		mutableState.ChasmTree().ArchetypeID(),
		common.EmptyVersion,
		branchToken,
		common.EmptyEventTaskID,
		time.Time{},
		time.Time{},
		time.Time{},
		&stage,
		false,
	)
	if err != nil {
		if deleted, err := persistClosedExecutionAfterFailedDelete(ctx, shardContext, mutableState, mutation, stage); err != nil || !deleted {
			return err
		}
	}

	executionLease.GetContext().MarkDeletedOnClose()
	e.notifyPollers(workflowKey)
	return nil
}

// hasTasksOutsideExecution reports whether the mutation has tasks that can't be dropped with the execution. Tasks in
// other categories, and timer tasks other than side-effect tasks, only maintain the execution itself, like the
// retention tasks generated on close.
func hasTasksOutsideExecution(mutation *persistence.WorkflowMutation) bool {
	for category, categoryTasks := range mutation.Tasks {
		switch category {
		case tasks.CategoryTransfer, tasks.CategoryVisibility, tasks.CategoryOutbound, tasks.CategoryReplication:
			if len(categoryTasks) != 0 {
				return true
			}
		case tasks.CategoryTimer:
			for _, task := range categoryTasks {
				if _, ok := task.(*tasks.ChasmTask); ok {
					return true
				}
			}
		default:
		}
	}
	return false
}

// persistClosedExecutionAfterFailedDelete persists the closed execution, so that retention deletes it. It reports
// whether the execution turned out to be deleted already.
func persistClosedExecutionAfterFailedDelete(
	ctx context.Context,
	shardContext historyi.ShardContext,
	mutableState historyi.MutableState,
	mutation *persistence.WorkflowMutation,
	stage tasks.DeleteWorkflowExecutionStage,
) (bool, error) {
	if !stage.IsProcessed(tasks.DeleteWorkflowExecutionStageCurrent) &&
		persistClosedExecution(ctx, shardContext, mutableState, mutation, persistence.UpdateWorkflowModeUpdateCurrent) == nil {
		return false, nil
	}
	// The current record may have been deleted.
	err := persistClosedExecution(ctx, shardContext, mutableState, mutation, persistence.UpdateWorkflowModeIgnoreCurrent)
	if err == nil {
		return false, nil
	}
	if isExecutionMissing(err) {
		return true, nil
	}
	return false, err
}

func persistClosedExecution(
	ctx context.Context,
	shardContext historyi.ShardContext,
	mutableState historyi.MutableState,
	mutation *persistence.WorkflowMutation,
	mode persistence.UpdateWorkflowMode,
) error {
	_, _, err := workflow.NewTransaction(shardContext).UpdateWorkflowExecution(
		ctx,
		mode,
		mutableState.ChasmTree().ArchetypeID(),
		mutableState.GetCurrentVersion(),
		mutation,
		nil,
		nil,
		nil,
		nil,
		false,
		mutableState.IsWorkflow(),
	)
	return err
}

// isExecutionMissing reports whether a write failed because the execution doesn't exist. Stores report this as
// NotFound, ConditionFailedError, or WorkflowConditionFailedError without a DB record version.
func isExecutionMissing(err error) bool {
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return true
	}
	if _, ok := errors.AsType[*persistence.ConditionFailedError](err); ok {
		return true
	}
	conditionFailedErr, ok := errors.AsType[*persistence.WorkflowConditionFailedError](err)
	return ok && conditionFailedErr.DBRecordVersion == 0
}

// releaseIfDeletedOnClose releases the lease and returns NotFound if the execution was deleted on close. The
// release keeps the closed mutable state cached for pollers.
func releaseIfDeletedOnClose(executionLease api.WorkflowLease) error {
	if !executionLease.GetContext().DeletedOnClose() {
		return nil
	}
	executionLease.GetReleaseFn()(nil)
	return consts.ErrWorkflowExecutionNotFound
}

func (e *ChasmEngine) startAndUpdateExecution(
	ctx context.Context,
	shardContext historyi.ShardContext,
	executionRef chasm.ComponentRef,
	archetypeID chasm.ArchetypeID,
	startFn func(chasm.MutableContext) (chasm.RootComponent, error),
	updateFn func(chasm.MutableContext, chasm.Component) error,
	options chasm.TransitionOptions,
) (retKey chasm.ExecutionKey, retRef []byte, created bool, retErr error) {
	currentExecutionReleaseFn, err := e.lockCurrentExecution(
		ctx,
		shardContext,
		namespace.ID(executionRef.NamespaceID),
		executionRef.BusinessID,
		archetypeID,
	)
	if err != nil {
		return chasm.ExecutionKey{}, nil, false, err
	}
	defer func() {
		currentExecutionReleaseFn(retErr)
	}()

	newExecutionParams, err := e.createNewExecutionWithUpdate(
		ctx,
		shardContext,
		executionRef,
		archetypeID,
		startFn,
		updateFn,
		options,
	)
	if err != nil {
		return chasm.ExecutionKey{}, nil, false, err
	}

	currentRunInfo, hasCurrentRun, err := e.persistAsBrandNew(
		ctx,
		shardContext,
		newExecutionParams,
	)
	if err != nil {
		return chasm.ExecutionKey{}, nil, false, err
	}
	if hasCurrentRun {
		return chasm.ExecutionKey{}, nil, false, currentRunInfo.CurrentWorkflowConditionFailedError
	}

	e.setContextMetadataFromMutableState(ctx, newExecutionParams.mutableState)

	serializedRef, err := newExecutionParams.executionRef.Serialize(e.registry)

	return newExecutionParams.executionRef.ExecutionKey, serializedRef, true, err
}

// UpdateComponent applies updateFn to the component identified by the supplied component reference,
// returning the new component reference corresponding to the transition. An error is returned if
// the state transition specified by the supplied component reference is inconsistent with execution
// transition history.
func (e *ChasmEngine) UpdateComponent(
	ctx context.Context,
	ref chasm.ComponentRef,
	updateFn func(chasm.MutableContext, chasm.Component) error,
	opts ...chasm.TransitionOption,
) ([]byte, error) {
	options := e.constructTransitionOptions(opts...)
	result, err := e.updateComponent(ctx, ref, updateFn, callerTransitionOptions(opts...))
	return result, e.convertError(err, ref, options.RequestID)
}

// Use this for a update only command.
func (e *ChasmEngine) updateComponent(
	ctx context.Context,
	ref chasm.ComponentRef,
	updateFn func(chasm.MutableContext, chasm.Component) error,
	transitionOptions chasm.TransitionOptions,
) (updatedRef []byte, retError error) {
	shardContext, executionLease, err := e.getExecutionLease(ctx, ref)
	if err != nil {
		return nil, err
	}
	if err := releaseIfDeletedOnClose(executionLease); err != nil {
		return nil, err
	}

	// When a request ID has already been recorded, we know this is a retry of a successful call, so
	// reject it as non-retryable (FailedPrecondition) without running updateFn or persisting.
	if transitionOptions.RequestID != "" {
		used, err := e.isUpdateRequestIDUsed(shardContext.GetLogger(), executionLease.GetMutableState(), transitionOptions)
		if err != nil {
			executionLease.GetReleaseFn()(err)
			return nil, err
		}
		if used {
			executionLease.GetReleaseFn()(nil)
			return nil, chasm.ErrRequestIDAlreadyUsed
		}
	}

	defer func() {
		executionLease.GetReleaseFn()(retError)
	}()

	return e.applyUpdateWithLease(ctx, shardContext, executionLease, ref, updateFn, transitionOptions, false)
}

// isUpdateRequestIDUsed checks the data node and legacy execution state for an accepted update.
func (e *ChasmEngine) isUpdateRequestIDUsed(
	logger log.Logger,
	mutableState historyi.MutableState,
	transitionOptions chasm.TransitionOptions,
) (bool, error) {
	chasmTree, err := chasmTreeFromMutableState(logger, mutableState)
	if err != nil {
		return false, err
	}
	nsName := mutableState.GetNamespaceEntry().Name().String()
	used, err := chasmTree.HasRequestID(transitionOptions.RequestID, e.config.RequestIDMaxAge(nsName))
	if err != nil || used {
		return used, err
	}
	if !e.config.EnableChasmRequestIDDataNode(nsName) {
		return mutableState.HasRequestID(transitionOptions.RequestID), nil
	}
	// TODO: Remove the legacy execution-state lookup after the data-node rollout.
	legacyRequestIDInfo := mutableState.GetExecutionState().GetRequestIds()[transitionOptions.RequestID]
	return legacyRequestIDInfo.GetAttachTime() != nil, nil
}

// recordUpdateRequestID records an accepted UpdateComponent request ID.
//
// It is only checked by UpdateComponent, so it is recorded in the CHASM tree's request IDs data node,
// which is only written when an ID is added, when history.enableChasmRequestIDDataNode is on. While it is
// off, hosts that don't keep the data node may still be running, so it is recorded in the execution state.
func (e *ChasmEngine) recordUpdateRequestID(
	mutableState historyi.MutableState,
	chasmTree *chasm.Node,
	transitionOptions chasm.TransitionOptions,
) error {
	nsName := mutableState.GetNamespaceEntry().Name().String()
	if !e.config.EnableChasmRequestIDDataNode(nsName) {
		mutableState.AttachChasmRequestID(transitionOptions.RequestID)
		return nil
	}
	return chasmTree.AttachRequestID(
		transitionOptions.RequestID,
		e.config.MaximumRequestIDsInChasmDataNode(nsName),
		e.config.RequestIDMaxAge(nsName),
	)
}

// DeleteExecution deletes a CHASM execution. If the execution is still running on the active
// cluster, it is terminated first. A DeleteExecutionTask is then queued to remove all execution
// data from persistence. On standby clusters, the execution is deleted regardless of state.
func (e *ChasmEngine) DeleteExecution(
	ctx context.Context,
	ref chasm.ComponentRef,
	request chasm.DeleteExecutionRequest,
) error {
	return e.convertError(e.deleteExecution(ctx, ref, request), ref, request.RequestID)
}

func (e *ChasmEngine) deleteExecution(
	ctx context.Context,
	ref chasm.ComponentRef,
	request chasm.DeleteExecutionRequest,
) (retError error) {
	shardContext, executionLease, err := e.getExecutionLease(ctx, ref)
	if err != nil {
		return err
	}
	if err := releaseIfDeletedOnClose(executionLease); err != nil {
		return err
	}
	defer func() {
		executionLease.GetReleaseFn()(retError)
	}()

	mutableState := executionLease.GetMutableState()
	we := mutableState.GetWorkflowKey()

	e.setContextMetadataFromMutableState(ctx, mutableState)

	log.With(shardContext.GetLogger(),
		tag.WorkflowNamespaceID(ref.NamespaceID),
		tag.WorkflowID(we.WorkflowID),
		tag.WorkflowRunID(we.RunID),
	).Info("Deleting CHASM execution")

	if mutableState.IsWorkflowExecutionRunning() {
		ns, err := shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(ref.NamespaceID))
		if err != nil {
			return err
		}
		if ns.ActiveClusterName(namespace.RoutingKey{ID: ref.BusinessID}) == shardContext.GetClusterMetadata().GetCurrentClusterName() {
			chasmTree, ok := mutableState.ChasmTree().(*chasm.Node)
			if !ok {
				return serviceerror.NewInternalf(
					"CHASM tree implementation not properly wired up, encountered type: %T, expected type: %T",
					mutableState.ChasmTree(),
					&chasm.Node{},
				)
			}

			chasmTree.SetDeleteAfterClose(true)
			if err := chasmTree.Terminate(
				request.TerminateComponentRequest,
				chasm.ExecutionForceTerminationReasonDeleteExecution,
			); err != nil {
				return err
			}

			taskGenerator := workflow.GetTaskGeneratorProvider().NewTaskGenerator(shardContext, mutableState)
			deleteTask, err := taskGenerator.GenerateDeleteExecutionTask()
			if err != nil {
				return err
			}
			mutableState.AddTasks(deleteTask)

			return executionLease.GetContext().UpdateWorkflowExecutionAsActive(ctx, shardContext)
		}
	}

	// Execution is closed or namespace is standby: add delete task directly.
	return deletemanager.AddDeleteExecutionTask(
		ctx,
		shardContext,
		namespace.ID(ref.NamespaceID),
		&commonpb.WorkflowExecution{
			WorkflowId: we.WorkflowID,
			RunId:      we.RunID,
		},
		mutableState,
	)
}

// ReadComponent evaluates readFn against the current state of the component identified by the
// supplied component reference. An error is returned if the state transition specified by the
// component reference is inconsistent with execution transition history. opts are currently ignored.
func (e *ChasmEngine) ReadComponent(
	ctx context.Context,
	ref chasm.ComponentRef,
	readFn func(chasm.Context, chasm.Component) error,
	opts ...chasm.TransitionOption,
) error {
	options := e.constructTransitionOptions(opts...)
	return e.convertError(e.readComponent(ctx, ref, readFn), ref, options.RequestID)
}

func (e *ChasmEngine) readComponent(
	ctx context.Context,
	ref chasm.ComponentRef,
	readFn func(chasm.Context, chasm.Component) error,
) error {
	_, executionLease, err := e.getExecutionLease(ctx, ref)
	if err != nil {
		return err
	}
	defer func() {
		// Always release the lease with nil error since this is a read only operation
		// So even if it fails, we don't need to clear and reload mutable state.
		executionLease.GetReleaseFn()(nil)
	}()

	chasmTree, err := chasmTreeFromMutableState(e.logger, executionLease.GetMutableState())
	if err != nil {
		return err
	}

	chasmContext := e.setContextMetadata(ctx, chasmTree)
	component, err := chasmTree.Component(chasmContext, ref)
	if err != nil {
		return err
	}

	return readFn(chasmContext, component)
}

// PollComponent waits until the supplied predicate is satisfied when evaluated against the
// component identified by the supplied component reference. If there is no error, it returns (ref,
// nil) where ref is a component reference identifying the state at which the predicate was
// satisfied. It's possible that multiple state transitions (multiple notifications) occur between
// predicate checks, therefore the predicate must be monotonic: if it returns true at execution
// state transition s it must return true at all transitions t > s. It is an error if execution
// transition history is (after reloading from persistence) behind the requested ref, or if the ref
// is inconsistent with execution transition history. Thus when the predicate function is evaluated,
// it is guaranteed that the execution VT >= requestRef VT. opts are currently ignored.
// PollComponent subscribes to execution-level notifications. Suppose that an execution consists of
// one component A, and A has subcomponent B. Subscribers interested only in component B may be
// woken up unnecessarily (and thus evaluate the predicate unnecessarily) due to changes in parts of
// A that do not also belong to B.
func (e *ChasmEngine) PollComponent(
	ctx context.Context,
	requestRef chasm.ComponentRef,
	monotonicPredicate func(chasm.Context, chasm.Component) (bool, error),
	opts ...chasm.TransitionOption,
) ([]byte, error) {
	options := e.constructTransitionOptions(opts...)
	result, err := e.pollComponent(ctx, requestRef, monotonicPredicate)
	return result, e.convertError(err, requestRef, options.RequestID)
}

func (e *ChasmEngine) pollComponent(
	ctx context.Context,
	requestRef chasm.ComponentRef,
	monotonicPredicate func(chasm.Context, chasm.Component) (bool, error),
) (retRef []byte, retError error) {

	shardContext, err := e.getShardContext(ctx, requestRef)
	if err != nil {
		return nil, err
	}

	var ch <-chan struct{}
	var unsubscribe func()
	defer func() {
		if unsubscribe != nil {
			unsubscribe()
		}
	}()

	checkPredicateOrSubscribe := func() ([]byte, error) {
		_, executionLease, err := e.getExecutionLease(ctx, requestRef)
		if err != nil {
			return nil, err
		}
		defer executionLease.GetReleaseFn()(nil) //nolint:revive

		ref, err := e.predicateSatisfied(ctx, monotonicPredicate, requestRef, executionLease)
		if err != nil {
			return nil, err
		}
		if ref != nil {
			return ref, nil
		}
		// Predicate not satisfied; subscribe before releasing the lock.
		workflowKey := executionLease.GetContext().GetWorkflowKey()
		// Recheck the subscribed run by its ID, which still finds it in the cache if it is deleted on close.
		requestRef.RunID = workflowKey.RunID
		ch, unsubscribe = e.notifier.Subscribe(chasm.ExecutionKey{
			NamespaceID: workflowKey.NamespaceID,
			BusinessID:  workflowKey.WorkflowID,
			RunID:       workflowKey.RunID,
		})
		return nil, nil
	}

	ref, err := checkPredicateOrSubscribe()
	if err != nil || ref != nil {
		return ref, err
	}

	for {
		select {
		case <-ch:
			ref, err = checkPredicateOrSubscribe()
			if err != nil || ref != nil {
				return ref, err
			}
		case <-shardContext.GetLifecycleContext().Done():
			return nil, &persistence.ShardOwnershipLostError{
				ShardID: shardContext.GetShardID(),
				Msg:     "shard closed",
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// predicateSatisfied is a helper function for PollComponent. It returns (ref, err) where ref is non-nil
// iff there's no error and predicate evaluates to true.
func (e *ChasmEngine) predicateSatisfied(
	ctx context.Context,
	predicate func(chasm.Context, chasm.Component) (bool, error),
	ref chasm.ComponentRef,
	executionLease api.WorkflowLease,
) ([]byte, error) {
	chasmTree, err := chasmTreeFromMutableState(e.logger, executionLease.GetMutableState())
	if err != nil {
		return nil, err
	}

	chasmContext := e.setContextMetadata(ctx, chasmTree)

	component, err := chasmTree.Component(chasmContext, ref)
	if err != nil {
		return nil, err
	}
	satisfied, err := predicate(chasmContext, component)
	if err != nil {
		return nil, err
	}
	if !satisfied {
		return nil, nil
	}
	return chasmContext.Ref(component)
}

func (e *ChasmEngine) constructTransitionOptions(
	opts ...chasm.TransitionOption,
) chasm.TransitionOptions {
	options := defaultTransitionOptions
	for _, opt := range opts {
		opt(&options)
	}
	if options.RequestID == "" {
		options.RequestID = primitives.NewUUID().String()
	}
	return options
}

// callerTransitionOptions returns the options as set by the caller, without the request ID that
// constructTransitionOptions generates for tracing when none is supplied. A generated request ID isn't
// useful for idempotency, so an update only deduplicates and records a request ID the caller supplied.
func callerTransitionOptions(
	opts ...chasm.TransitionOption,
) chasm.TransitionOptions {
	options := defaultTransitionOptions
	for _, opt := range opts {
		opt(&options)
	}
	return options
}

func (e *ChasmEngine) lockCurrentExecution(
	ctx context.Context,
	shardContext historyi.ShardContext,
	namespaceID namespace.ID,
	businessID string,
	archetypeID chasm.ArchetypeID,
) (historyi.ReleaseWorkflowContextFunc, error) {
	currentExecutionReleaseFn, err := e.executionCache.GetOrCreateCurrentExecution(
		ctx,
		shardContext,
		namespaceID,
		businessID,
		archetypeID,
		locks.PriorityHigh,
	)
	if err != nil {
		return nil, err
	}

	return currentExecutionReleaseFn, nil
}

func (e *ChasmEngine) createNewExecution(
	ctx context.Context,
	shardContext historyi.ShardContext,
	executionRef chasm.ComponentRef,
	archetypeID chasm.ArchetypeID,
	startFn func(chasm.MutableContext) (chasm.RootComponent, error),
	options chasm.TransitionOptions,
) (newExecutionParams, error) {
	return e.createNewExecutionWithUpdate(
		ctx,
		shardContext,
		executionRef,
		archetypeID,
		startFn,
		nil,
		options,
	)
}

func (e *ChasmEngine) createNewExecutionWithUpdate(
	ctx context.Context,
	shardContext historyi.ShardContext,
	executionRef chasm.ComponentRef,
	archetypeID chasm.ArchetypeID,
	startFn func(chasm.MutableContext) (chasm.RootComponent, error),
	updateFn func(chasm.MutableContext, chasm.Component) error,
	options chasm.TransitionOptions,
) (newExecutionParams, error) {
	executionRef.RunID = primitives.NewUUID().String()

	executionKey := executionRef.ExecutionKey
	nsRegistry := shardContext.GetNamespaceRegistry()
	nsEntry, err := nsRegistry.GetNamespaceByID(namespace.ID(executionKey.NamespaceID))
	if err != nil {
		return newExecutionParams{}, err
	}

	mutableState := workflow.NewMutableState(
		shardContext,
		shardContext.GetEventsCache(),
		shardContext.GetLogger(),
		nsEntry,
		executionKey.BusinessID,
		executionKey.RunID,
		shardContext.GetTimeSource().Now(),
	)
	mutableState.GetExecutionInfo().VisibilityNeverQueued = options.VisibilityNeverQueued
	mutableState.AttachRequestID(options.RequestID, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 0)

	chasmTree, ok := mutableState.ChasmTree().(*chasm.Node)
	if !ok {
		return newExecutionParams{}, serviceerror.NewInternalf(
			"CHASM tree implementation not properly wired up, encountered type: %T, expected type: %T",
			mutableState.ChasmTree(),
			&chasm.Node{},
		)
	}

	chasmContext := chasm.NewMutableContext(ctx, chasmTree)

	rootComponent, err := startFn(chasmContext)
	if err != nil {
		return newExecutionParams{}, err
	}
	if err := chasmTree.SetRootComponent(rootComponent); err != nil {
		return newExecutionParams{}, err
	}

	if updateFn != nil {
		if err = updateFn(chasmContext, rootComponent); err != nil {
			return newExecutionParams{}, err
		}
	}

	snapshot, events, err := mutableState.CloseTransactionAsSnapshot(ctx, historyi.TransactionPolicyActive)
	if err != nil {
		return newExecutionParams{}, err
	}
	if len(events) != 0 {
		return newExecutionParams{}, serviceerror.NewInternal(
			fmt.Sprintf("CHASM framework does not support events yet, found events for new run: %v", events),
		)
	}

	return newExecutionParams{
		executionRef: executionRef,
		executionContext: workflow.NewContext(
			e.config,
			definition.NewWorkflowKey(
				executionKey.NamespaceID,
				executionKey.BusinessID,
				executionKey.RunID,
			),
			archetypeID,
			shardContext.GetLogger(),
			shardContext.GetThrottledLogger(),
			shardContext.GetMetricsHandler(),
			nil, // no pagination buffer limiter as it is a transient context
			testhooks.TestHooks{},
		),
		mutableState: mutableState,
		snapshot:     snapshot,
		events:       events,
	}, nil
}

func (e *ChasmEngine) persistAsBrandNew(
	ctx context.Context,
	shardContext historyi.ShardContext,
	newExecutionParams newExecutionParams,
) (currentExecutionInfo, bool, error) {
	err := newExecutionParams.executionContext.CreateWorkflowExecution(
		ctx,
		shardContext,
		persistence.CreateWorkflowModeBrandNew,
		"", // previousRunID
		0,  // prevlastWriteVersion
		newExecutionParams.mutableState,
		newExecutionParams.snapshot,
		newExecutionParams.events,
		historyi.TransactionPolicyActive,
	)
	if err == nil {
		return currentExecutionInfo{}, false, nil
	}

	currentRunConditionFailedError, ok := errors.AsType[*persistence.CurrentWorkflowConditionFailedError](err)
	if !ok || len(currentRunConditionFailedError.RunID) == 0 {
		return currentExecutionInfo{}, false, err
	}

	createRequestID := ""
	for requestID, info := range currentRunConditionFailedError.RequestIDs {
		if info.EventType == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
			createRequestID = requestID
		}
	}
	return currentExecutionInfo{
		createRequestID:                     createRequestID,
		CurrentWorkflowConditionFailedError: currentRunConditionFailedError,
	}, true, nil
}

func currentExecutionInfoFromMutableState(ms historyi.MutableState) currentExecutionInfo {
	execState := ms.GetExecutionState()
	state, status := ms.GetWorkflowStateStatus()
	return currentExecutionInfo{
		createRequestID: execState.GetCreateRequestId(),
		CurrentWorkflowConditionFailedError: &persistence.CurrentWorkflowConditionFailedError{
			RunID:            ms.GetWorkflowKey().RunID,
			State:            state,
			Status:           status,
			LastWriteVersion: ms.GetCurrentVersion(),
			RequestIDs:       execState.GetRequestIds(),
		},
	}
}

func (e *ChasmEngine) handleExecutionConflict(
	ctx context.Context,
	shardContext historyi.ShardContext,
	newExecutionParams newExecutionParams,
	currentRunInfo currentExecutionInfo,
	options chasm.TransitionOptions,
) (chasm.StartExecutionResult, error) {
	// Check if this a retried request using requestID.
	if _, ok := currentRunInfo.RequestIDs[options.RequestID]; ok {
		newExecutionParams.executionRef.RunID = currentRunInfo.RunID
		serializedRef, err := newExecutionParams.executionRef.Serialize(e.registry)
		if err != nil {
			return chasm.StartExecutionResult{}, err
		}
		return chasm.StartExecutionResult{
			ExecutionKey: newExecutionParams.executionRef.ExecutionKey,
			ExecutionRef: serializedRef,
		}, nil
	}

	mutableState := newExecutionParams.mutableState
	err := checkNamespaceActive(
		shardContext,
		mutableState.GetNamespaceEntry(),
		mutableState.GetCurrentVersion(),
		currentRunInfo.LastWriteVersion,
	)
	if err != nil {
		return chasm.StartExecutionResult{}, err
	}

	switch currentRunInfo.State {
	case enumsspb.WORKFLOW_EXECUTION_STATE_CREATED, enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING:
		return e.handleConflictPolicy(ctx, shardContext, newExecutionParams, currentRunInfo, options.ConflictPolicy)
	case enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED:
		return e.handleReusePolicy(ctx, shardContext, newExecutionParams, currentRunInfo, options.ReusePolicy)
	default:
		return chasm.StartExecutionResult{}, serviceerror.NewInternal(
			fmt.Sprintf("unexpected current run state when creating new execution: %v", currentRunInfo.State),
		)
	}
}

func checkNamespaceActive(
	shardContext historyi.ShardContext,
	nsEntry *namespace.Namespace,
	localVersion int64,
	lastWriteVersion int64,
) error {
	if localVersion >= lastWriteVersion {
		return nil
	}
	clusterMetadata := shardContext.GetClusterMetadata()
	return serviceerror.NewNamespaceNotActive(
		nsEntry.Name().String(),
		clusterMetadata.GetCurrentClusterName(),
		clusterMetadata.ClusterNameForFailoverVersion(nsEntry.IsGlobalNamespace(), lastWriteVersion),
	)
}

func runningExecutionAllowsUpdate(
	shardContext historyi.ShardContext,
	executionRef chasm.ComponentRef,
	mutableState historyi.MutableState,
	conflictPolicy chasm.BusinessIDConflictPolicy,
) error {
	nsEntry, err := shardContext.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(executionRef.NamespaceID))
	if err != nil {
		return err
	}
	currentRunInfo := currentExecutionInfoFromMutableState(mutableState)
	err = checkNamespaceActive(
		shardContext,
		nsEntry,
		nsEntry.FailoverVersion(executionRef.BusinessID),
		currentRunInfo.LastWriteVersion,
	)
	if err != nil {
		return err
	}
	return conflictPolicyAllowsUpdate(executionRef.BusinessID, currentRunInfo, conflictPolicy)
}

// newConflictPolicyFailErr returns the error for a start that BusinessIDConflictPolicyFail rejects
// because the current run is still running.
func newConflictPolicyFailErr(
	businessID string,
	currentRunInfo currentExecutionInfo,
	conflictPolicy chasm.BusinessIDConflictPolicy,
) error {
	return chasm.NewExecutionAlreadyStartedErr(
		fmt.Sprintf(
			"CHASM execution still running. BusinessID: %s, RunID: %s, ID Conflict Policy: %v",
			businessID,
			currentRunInfo.RunID,
			conflictPolicy,
		),
		currentRunInfo.createRequestID,
		currentRunInfo.RunID,
	)
}

// conflictPolicyAllowsUpdate returns nil if the conflict policy lets UpdateWithStartExecution update the
// running execution currentRunInfo describes, or the error to return instead.
//
// The switch deliberately has no default case, so the exhaustive linter flags it when a new
// BusinessIDConflictPolicy is added; a value outside the enum falls through to the Internal error.
func conflictPolicyAllowsUpdate(
	businessID string,
	currentRunInfo currentExecutionInfo,
	conflictPolicy chasm.BusinessIDConflictPolicy,
) error {
	switch conflictPolicy {
	case chasm.BusinessIDConflictPolicyUseExisting:
		return nil
	case chasm.BusinessIDConflictPolicyFail:
		return newConflictPolicyFailErr(businessID, currentRunInfo, conflictPolicy)
	case chasm.BusinessIDConflictPolicyTerminateExisting:
		return serviceerror.NewUnimplemented("ID Conflict Policy Terminate Existing is not supported for UpdateWithStartExecution")
	}
	return serviceerror.NewInternalf("unknown business ID conflict policy: %v", conflictPolicy)
}

func (e *ChasmEngine) handleConflictPolicy(
	_ context.Context,
	_ historyi.ShardContext,
	newExecutionParams newExecutionParams,
	currentRunInfo currentExecutionInfo,
	conflictPolicy chasm.BusinessIDConflictPolicy,
) (chasm.StartExecutionResult, error) {
	switch conflictPolicy {
	case chasm.BusinessIDConflictPolicyFail:
		return chasm.StartExecutionResult{}, newConflictPolicyFailErr(
			newExecutionParams.executionRef.BusinessID,
			currentRunInfo,
			conflictPolicy,
		)
	case chasm.BusinessIDConflictPolicyTerminateExisting:
		// TODO: handle BusinessIDConflictPolicyTerminateExisting and update TestNewExecution_ConflictPolicy_TerminateExisting.
		//
		// Today's state-based replication logic can not existly handle this policy correctly
		// (or any operation that close and starts a new run in one transaction).
		// The termination and creation of new run can not be replicated transactionally.
		//
		// The main blocker is that state-based replication works on the current state,
		// and we may have a chain of runs all created via TerminateExisting policy, meaning
		// replication has to replicated all of them transactionally.
		// We need a way to break this chain into consistent pieces and replicate them one by one.
		return chasm.StartExecutionResult{}, serviceerror.NewUnimplemented("ID Conflict Policy Terminate Existing is not yet supported")
	case chasm.BusinessIDConflictPolicyUseExisting:
		existingExecutionRef := newExecutionParams.executionRef
		existingExecutionRef.RunID = currentRunInfo.RunID
		serializedRef, err := existingExecutionRef.Serialize(e.registry)
		if err != nil {
			return chasm.StartExecutionResult{}, err
		}
		return chasm.StartExecutionResult{
			ExecutionKey: existingExecutionRef.ExecutionKey,
			ExecutionRef: serializedRef,
		}, nil
	default:
		return chasm.StartExecutionResult{}, serviceerror.NewInternal(
			fmt.Sprintf("unknown business ID conflict policy: %v", conflictPolicy),
		)
	}
}

func (e *ChasmEngine) handleReusePolicy(
	ctx context.Context,
	shardContext historyi.ShardContext,
	newExecutionParams newExecutionParams,
	currentRunInfo currentExecutionInfo,
	reusePolicy chasm.BusinessIDReusePolicy,
) (chasm.StartExecutionResult, error) {
	switch reusePolicy {
	case chasm.BusinessIDReusePolicyAllowDuplicate:
		// No more check needed.
		// Fallthrough to persist the new execution as current run.
	case chasm.BusinessIDReusePolicyAllowDuplicateFailedOnly:
		if _, ok := consts.FailedWorkflowStatuses[currentRunInfo.Status]; !ok {
			return chasm.StartExecutionResult{}, chasm.NewExecutionAlreadyStartedErr(
				fmt.Sprintf(
					"CHASM execution already completed successfully. BusinessID: %s, RunID: %s, ID Reuse Policy: %v",
					newExecutionParams.executionRef.BusinessID,
					currentRunInfo.RunID,
					reusePolicy,
				),
				currentRunInfo.createRequestID,
				currentRunInfo.RunID,
			)
		}
		// Fallthrough to persist the new execution as current run.
	case chasm.BusinessIDReusePolicyRejectDuplicate:
		return chasm.StartExecutionResult{}, chasm.NewExecutionAlreadyStartedErr(
			fmt.Sprintf(
				"CHASM execution already finished. BusinessID: %s, RunID: %s, ID Reuse Policy: %v",
				newExecutionParams.executionRef.BusinessID,
				currentRunInfo.RunID,
				reusePolicy,
			),
			currentRunInfo.createRequestID,
			currentRunInfo.RunID,
		)
	default:
		return chasm.StartExecutionResult{}, serviceerror.NewInternal(
			fmt.Sprintf("unknown business ID reuse policy: %v", reusePolicy),
		)
	}

	// If current execution is closed after the newExecutionParams are prepared,
	// the LastRunningClock in the prepared execution snapshot will be smaller than
	// the current execution's LastRunningClock, causing the new execution to be marked
	// as zombie in standby cluster.
	//
	// Here we basically refresh the LastRunningClock in the prepared execution snapshot to avoid this issue.
	updatedExecutionInfo, updatedEvents, err := newExecutionParams.mutableState.UpdateLastRunningClock(newExecutionParams.events)
	if err != nil {
		return chasm.StartExecutionResult{}, err
	}
	// Following assignments are technically not necessary since those pointers point to the same underlying fields that are updated,
	// but it makes the code more explicit and easier to read.
	newExecutionParams.snapshot.ExecutionInfo = updatedExecutionInfo
	newExecutionParams.events = updatedEvents

	if err := newExecutionParams.executionContext.CreateWorkflowExecution(
		ctx,
		shardContext,
		persistence.CreateWorkflowModeUpdateCurrent,
		currentRunInfo.RunID,
		currentRunInfo.LastWriteVersion,
		newExecutionParams.mutableState,
		newExecutionParams.snapshot,
		newExecutionParams.events,
		historyi.TransactionPolicyActive,
	); err != nil {
		return chasm.StartExecutionResult{}, err
	}

	e.setContextMetadataFromMutableState(ctx, newExecutionParams.mutableState)

	serializedRef, err := newExecutionParams.executionRef.Serialize(e.registry)
	if err != nil {
		return chasm.StartExecutionResult{ExecutionKey: newExecutionParams.executionRef.ExecutionKey, Created: true}, err
	}
	return chasm.StartExecutionResult{
		ExecutionKey: newExecutionParams.executionRef.ExecutionKey,
		ExecutionRef: serializedRef,
		Created:      true,
	}, nil
}

func (e *ChasmEngine) getShardContext(
	ctx context.Context,
	ref chasm.ComponentRef,
) (historyi.ShardContext, error) {
	shardContext, err := e.shardController.GetShardByID(
		common.WorkflowIDToHistoryShard(
			ref.NamespaceID,
			ref.BusinessID,
			e.config.NumberOfShards,
		),
	)
	if err != nil {
		return nil, err
	}

	// Block until shard is acquired and ready to serve traffic.
	_, err = shardContext.GetEngine(ctx)
	if err != nil {
		return nil, err
	}
	return shardContext, nil
}

// getExecutionLease returns shard context and mutable state for the chasm execution, with the lock
// held. An error is returned if the state transition specified by the component reference is
// inconsistent with mutable state transition history. If the state transition specified by the
// component reference is consistent with mutable state being stale, then mutable state is reloaded
// from persistence. The returned mutable state is guaranteed not to be stale with respect to the
// supplied component reference.
func (e *ChasmEngine) getExecutionLease(
	ctx context.Context,
	ref chasm.ComponentRef,
) (historyi.ShardContext, api.WorkflowLease, error) {
	shardContext, err := e.getShardContext(ctx, ref)
	if err != nil {
		return nil, nil, err
	}

	consistencyChecker := api.NewWorkflowConsistencyChecker(
		shardContext,
		e.executionCache,
	)

	lockPriority := locks.PriorityHigh
	callerType := headers.GetCallerInfo(ctx).CallerType
	if callerType == headers.CallerTypeBackgroundHigh ||
		callerType == headers.CallerTypeBackgroundLow ||
		callerType == headers.CallerTypePreemptable {
		lockPriority = locks.PriorityLow
	}

	archetypeID, err := ref.ArchetypeID(e.registry)
	if err != nil {
		return nil, nil, err
	}

	var predicateErr error
	var needReload bool
	executionLease, err := consistencyChecker.GetChasmLeaseWithConsistencyCheck(
		ctx,
		nil,
		func(mutableState historyi.MutableState) bool {
			err := mutableState.ChasmTree().IsStale(ref)
			needReload = errors.Is(err, consts.ErrStaleState)
			if !needReload {
				// Reference itself might be stale.
				// No need to reload mutable state in this case, but request should be failed.
				predicateErr = err
			}

			// Return false (i.e. consistency predicate check failed)
			// here to indicate reload is needed.
			return !needReload
		},
		definition.NewWorkflowKey(
			ref.NamespaceID,
			ref.BusinessID,
			ref.RunID,
		),
		archetypeID,
		lockPriority,
	)
	if err != nil {
		return nil, nil, err
	}

	if predicateErr != nil {
		executionLease.GetReleaseFn()(nil)
		return nil, nil, predicateErr
	}

	if !needReload {
		return shardContext, executionLease, nil
	}

	// Mutable state was previously detected as stale and got reloaded,
	// do a final check to ensure mutable state is not stale after reload.
	err = executionLease.GetMutableState().ChasmTree().IsStale(ref)
	if err != nil {
		logger := log.With(shardContext.GetLogger(),
			tag.WorkflowNamespaceID(ref.NamespaceID),
			tag.WorkflowID(ref.BusinessID),
			tag.WorkflowRunID(ref.RunID),
		)

		if errors.Is(err, consts.ErrStaleState) {
			// This could happen when there's a replication lag upon force failover,
			// and caller is using the reference from the original cluster in the
			// new cluster before replication catches up.
			//
			// This could also happen due to data loss in the database,
			// but we can't really distinguish the two cases here, so always return
			// a retryable error here.
			//
			// TODO: consider adding a clusterID field to the generated token to distinguish
			// the two cases.
			logger.Warn(
				"stale state after mutable state reload, could due to force namespace failover or data loss",
				tag.Error(err),
			)

			executionLease.GetReleaseFn()(nil)
			return nil, nil, serviceerror.NewUnavailablef("stale state, please retry")
		}

		// Stale reference case is already handled above.
		executionLease.GetReleaseFn()(nil)
		return nil, nil, softassert.UnexpectedInternalErr(
			logger,
			"Unexpected stale reference in final execution staleness check",
			err,
		)
	}

	return shardContext, executionLease, nil
}

// convertError converts non-serviceerror errors to appropriate serviceerror types.
// Known persistence errors are converted to service errors with a request ID for correlation.
// All other errors (service errors, context errors, chasm errors, unknown errors) pass through unchanged.
// When the component ref has a known archetype and businessID, NotFound errors get enriched messages.
// NOTE: Keep in sync with Handler.convertError in handler.go. The CHASM engine is a superset that additionally handles
// ConditionFailedError and includes a request ID in error messages for debugging correlation.
func (e *ChasmEngine) convertError(
	err error,
	ref chasm.ComponentRef,
	requestID string,
) error {
	if err == nil {
		return nil
	}

	if solErr, ok := errors.AsType[*persistence.ShardOwnershipLostError](err); ok {
		hostInfo := e.hostInfoProvider.HostInfo()
		e.logger.Error("chasm ShardOwnershipLostError", tag.Error(err), tag.RequestID(requestID))
		if ownerInfo, lookupErr := e.historyServiceResolver.Lookup(convert.Int32ToString(solErr.ShardID)); lookupErr == nil {
			return serviceerrors.NewShardOwnershipLost(ownerInfo.GetAddress(), hostInfo.GetAddress())
		}
		return serviceerrors.NewShardOwnershipLost("", hostInfo.GetAddress())
	}
	if _, ok := errors.AsType[*persistence.AppendHistoryTimeoutError](err); ok {
		e.logger.Error("chasm AppendHistoryTimeoutError", tag.Error(err), tag.RequestID(requestID))
		return serviceerror.NewUnavailablef("append history timed out (request ID: %s)", requestID)
	}
	if _, ok := errors.AsType[*persistence.WorkflowConditionFailedError](err); ok {
		e.logger.Error("chasm WorkflowConditionFailedError", tag.Error(err), tag.RequestID(requestID))
		return serviceerror.NewUnavailablef("workflow condition failed (request ID: %s)", requestID)
	}
	if cwcfe, ok := errors.AsType[*persistence.CurrentWorkflowConditionFailedError](err); ok {
		e.logger.Error("chasm CurrentWorkflowConditionFailedError", tag.Error(err), tag.RequestID(requestID))
		return serviceerror.NewUnavailablef("current workflow condition failed for RunID %s (request ID: %s)", cwcfe.RunID, requestID)
	}
	if _, ok := errors.AsType[*persistence.ConditionFailedError](err); ok {
		e.logger.Error("chasm ConditionFailedError", tag.Error(err), tag.RequestID(requestID))
		return serviceerror.NewUnavailablef("condition failed (request ID: %s)", requestID)
	}
	if _, ok := errors.AsType[*persistence.TransactionSizeLimitError](err); ok {
		e.logger.Error("chasm TransactionSizeLimitError", tag.Error(err), tag.RequestID(requestID))
		return serviceerror.NewInvalidArgumentf("transaction size limit exceeded (request ID: %s)", requestID)
	}
	if _, ok := errors.AsType[*persistence.TimeoutError](err); ok {
		e.logger.Error("chasm TimeoutError", tag.Error(err), tag.RequestID(requestID))
		return serviceerror.NewDeadlineExceededf("persistence operation timed out (request ID: %s)", requestID)
	}

	if _, ok := errors.AsType[*serviceerror.NotFound](err); !ok {
		return err
	}

	return e.convertNotFoundError(err, ref)
}

func (e *ChasmEngine) convertNotFoundError(err error, ref chasm.ComponentRef) error {
	archID, archErr := ref.ArchetypeID(e.registry)
	if archErr != nil {
		return err
	}

	if archID != chasm.UnspecifiedArchetypeID && ref.BusinessID != "" {
		displayName, ok := e.registry.ArchetypeDisplayName(archID)
		if !ok {
			displayName = "execution"
		}
		return serviceerror.NewNotFoundf("%s not found for ID: %s", displayName, ref.BusinessID)
	}
	return err
}
