package syncreplication

import (
	"context"
	"errors"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
)

func executionOf(key definition.WorkflowKey) *commonpb.WorkflowExecution {
	return &commonpb.WorkflowExecution{WorkflowId: key.WorkflowID, RunId: key.RunID}
}

// ReplicateFn applies a pulled artifact (historyEngine.ReplicateVersionedTransition).
type ReplicateFn func(ctx context.Context, archetypeID chasm.ArchetypeID, artifact *replicationspb.VersionedTransitionArtifact, sourceCluster string) error

type localRun struct {
	exists     bool
	zombie     bool
	history    []*persistencespb.VersionedTransition
	vt         *persistencespb.VersionedTransition
	versionHis *historyspb.VersionHistories
}

func readRun(ctx context.Context, wcc api.WorkflowConsistencyChecker, key definition.WorkflowKey) (localRun, error) {
	lease, err := wcc.GetWorkflowLease(ctx, nil, key, locks.PriorityLow)
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			return localRun{}, nil
		}
		return localRun{}, err
	}
	defer lease.GetReleaseFn()(nil)
	ms := lease.GetMutableState()
	info := ms.GetExecutionInfo()
	return localRun{
		exists:     true,
		zombie:     ms.GetExecutionState().GetState() == enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
		history:    append([]*persistencespb.VersionedTransition(nil), info.GetTransitionHistory()...),
		vt:         ms.CurrentVersionedTransition(),
		versionHis: versionhistory.CopyVersionHistories(info.GetVersionHistories()),
	}, nil
}

// currentRunID returns the local current run of the workflow id ("" when none).
func currentRunID(ctx context.Context, wcc api.WorkflowConsistencyChecker, nsID, workflowID string) (string, error) {
	runID, err := wcc.GetCurrentWorkflowRunID(ctx, nsID, workflowID, locks.PriorityLow)
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			return "", nil
		}
		return "", err
	}
	return runID, nil
}

// HandleEnsureReplicated runs on the passive cluster. It answers OK only if the requested
// transition is present locally on a run that is the current, non-zombie run of its workflow id.
// When behind it pulls from the requester -- the requested run and the requester's current run
// (G15) -- and re-checks. Rules:
//   - G5: a cluster that is active for the namespace answers from local state only, never pulls.
//   - G1: a NotFound from the source is an ERROR; the local copy is never deleted.
//   - G2: a run that is not current (zombie or superseded) is ZOMBIE, never OK.
func HandleEnsureReplicated(
	ctx context.Context,
	req *historyservice.EnsureReplicatedRequest,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	replicate ReplicateFn,
	logger log.Logger,
) (*historyservice.EnsureReplicatedResponse, error) {
	nsEntry, err := shard.GetNamespaceRegistry().GetNamespaceByID(namespace.ID(req.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	currentCluster := shard.GetClusterMetadata().GetCurrentClusterName()
	key := definition.NewWorkflowKey(req.GetNamespaceId(), req.GetExecution().GetWorkflowId(), req.GetExecution().GetRunId())
	archetypeID := req.GetArchetypeId()
	if archetypeID == chasm.UnspecifiedArchetypeID {
		archetypeID = chasm.WorkflowArchetypeID
	}

	evaluate := func() (enumsspb.EnsureReplicatedResult, localRun, error) {
		run, err := readRun(ctx, wcc, key)
		if err != nil {
			return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, run, err
		}
		if !run.exists || !HasTransition(run.history, req.GetVersionedTransition()) {
			return enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED, run, nil // behind
		}
		if run.zombie {
			return enumsspb.ENSURE_REPLICATED_RESULT_ZOMBIE, run, nil
		}
		cur, err := currentRunID(ctx, wcc, key.NamespaceID, key.WorkflowID)
		if err != nil {
			return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, run, err
		}
		if cur != key.RunID {
			return enumsspb.ENSURE_REPLICATED_RESULT_ZOMBIE, run, nil
		}
		return enumsspb.ENSURE_REPLICATED_RESULT_OK, run, nil
	}
	respond := func(r enumsspb.EnsureReplicatedResult, run localRun, msg string) *historyservice.EnsureReplicatedResponse {
		return &historyservice.EnsureReplicatedResponse{Result: r, LocalVersionedTransition: run.vt, Message: msg}
	}

	result, run, err := evaluate()
	if err != nil {
		return respond(enumsspb.ENSURE_REPLICATED_RESULT_ERROR, run, err.Error()), nil
	}
	if result != enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED {
		return respond(result, run, ""), nil
	}

	// G5: never pull while active here.
	if nsEntry.ActiveClusterName(namespace.RoutingKey{ID: key.WorkflowID}) == currentCluster {
		return respond(enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, run, "receiver is active for the namespace"), nil
	}

	source := req.GetRequesterCluster()
	remote, err := shard.GetRemoteAdminClient(source)
	if err != nil {
		return respond(enumsspb.ENSURE_REPLICATED_RESULT_ERROR, run, err.Error()), nil
	}
	targetClusterID := int32(shard.GetClusterMetadata().GetAllClusterInfo()[currentCluster].InitialFailoverVersion)

	// G15: sync the requester's current run first (if different), then the requested run.
	runsToPull := []string{}
	if cur := req.GetRequesterCurrentRunId(); cur != "" && cur != key.RunID {
		runsToPull = append(runsToPull, cur)
	}
	runsToPull = append(runsToPull, key.RunID)
	for _, runID := range runsToPull {
		r, msg := pull(ctx, wcc, remote, replicate, definition.NewWorkflowKey(key.NamespaceID, key.WorkflowID, runID),
			archetypeID, source, targetClusterID, logger)
		if r != enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED && runID == key.RunID {
			return respond(r, run, msg), nil
		}
	}

	result, run, err = evaluate()
	if err != nil {
		return respond(enumsspb.ENSURE_REPLICATED_RESULT_ERROR, run, err.Error()), nil
	}
	if result == enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED {
		return respond(enumsspb.ENSURE_REPLICATED_RESULT_ERROR, run, "transition still missing after pull"), nil
	}
	return respond(result, run, ""), nil
}

// pull fetches one run's state from the source and applies it. It returns UNSPECIFIED on success.
func pull(
	ctx context.Context,
	wcc api.WorkflowConsistencyChecker,
	remote adminservice.AdminServiceClient,
	replicate ReplicateFn,
	key definition.WorkflowKey,
	archetypeID chasm.ArchetypeID,
	source string,
	targetClusterID int32,
	logger log.Logger,
) (enumsspb.EnsureReplicatedResult, string) {
	run, err := readRun(ctx, wcc, key)
	if err != nil {
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, err.Error()
	}
	syncReq := &adminservice.SyncWorkflowStateRequest{
		NamespaceId:     key.NamespaceID,
		Execution:       executionOf(key),
		ArchetypeId:     archetypeID,
		TargetClusterId: targetClusterID,
	}
	if run.exists {
		syncReq.VersionedTransition = run.vt
		vh := run.versionHis
		for _, h := range vh.GetHistories() {
			h.BranchToken = nil
		}
		syncReq.VersionHistories = vh
	}
	resp, err := remote.SyncWorkflowState(ctx, syncReq)
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.WorkflowNotReady](err); ok {
			return enumsspb.ENSURE_REPLICATED_RESULT_NOT_READY, err.Error()
		}
		// G1: NotFound (or anything else) is an error; never delete local state here.
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, err.Error()
	}
	if err := replicate(ctx, archetypeID, resp.GetVersionedTransitionArtifact(), source); err != nil && !errors.Is(err, consts.ErrDuplicate) {
		logger.Info("sync replication pull apply failed",
			tag.WorkflowNamespaceID(key.NamespaceID), tag.WorkflowID(key.WorkflowID), tag.WorkflowRunID(key.RunID), tag.Error(err))
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, err.Error()
	}
	return enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED, ""
}
