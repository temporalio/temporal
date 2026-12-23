package syncreplication

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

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
	"go.temporal.io/server/common/persistence/transitionhistory"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"golang.org/x/sync/singleflight"
)

func executionOf(key definition.WorkflowKey) *commonpb.WorkflowExecution {
	return &commonpb.WorkflowExecution{WorkflowId: key.WorkflowID, RunId: key.RunID}
}

// ReplicateFn applies a pulled artifact (historyEngine.ReplicateVersionedTransition).
type ReplicateFn func(ctx context.Context, archetypeID chasm.ArchetypeID, artifact *replicationspb.VersionedTransitionArtifact, sourceCluster string) error

// DeleteFn deletes a local run. Only the planted bug PlantedDeleteOnNotFound uses it.
type DeleteFn func(ctx context.Context, key definition.WorkflowKey) error

type localRun struct {
	exists     bool
	zombie     bool
	closed     bool                                // state COMPLETED (closed, not a zombie)
	closeVT    *persistencespb.VersionedTransition // this copy's close barrier transition (G20), if any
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
		closed:     ms.GetExecutionState().GetState() == enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		history:    append([]*persistencespb.VersionedTransition(nil), info.GetTransitionHistory()...),
		vt:         ms.CurrentVersionedTransition(),
		versionHis: versionhistory.CopyVersionHistories(info.GetVersionHistories()),
		closeVT:    info.GetReplicationBarriers()[KeyClose].GetVersionedTransition(),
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
// When behind it pulls from the requester -- first ITS OWN current run of the workflow id, then the
// requested run (G15, TLA "pullPassiveCurFirst": a previous run's completion can never be overtaken
// by the new run and zombify the previous run here) -- and re-checks. Rules:
//   - G5: a cluster that is active for the namespace answers from local state only, never pulls.
//   - G1: a NotFound from the source is an ERROR; the local copy is never deleted.
//   - G2: a run that is not current (zombie or superseded) is ZOMBIE, never OK.
func HandleEnsureReplicated(
	ctx context.Context,
	req *historyservice.EnsureReplicatedRequest,
	shard historyi.ShardContext,
	wcc api.WorkflowConsistencyChecker,
	replicate ReplicateFn,
	deleteRun DeleteFn,
	logger log.Logger,
) (*historyservice.EnsureReplicatedResponse, error) {
	if req.GetRemark() {
		// A re-mark HINT from a non-active member (never a barrier request; never answered OK).
		return HandleRemark(ctx, req, shard, wcc)
	}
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
		if planted(currentCluster, PlantedSkipZombieCheck, key.NamespaceID) {
			return enumsspb.ENSURE_REPLICATED_RESULT_OK, run, nil // PLANTED BUG (G2)
		}
		if run.zombie {
			return enumsspb.ENSURE_REPLICATED_RESULT_ZOMBIE, run, nil
		}
		cur, err := currentRunID(ctx, wcc, key.NamespaceID, key.WorkflowID)
		if err != nil {
			return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, run, err
		}
		if cur != key.RunID {
			// G20 closeOfSuperseded: the close of a run that was superseded by its own successor (CAN,
			// cron, retry) is confirmed: the run is closed (not a zombie) and the requested transition is
			// its last one, i.e. the close itself. Any other transition of a non-current run is ZOMBIE
			// (G2): e.g. the start of a run that lost a conflict is never confirmed.
			// A closed run's later transitions are only bookkeeping (durable marks, SRV-11), so the close is
			// either its last transition or the transition its own close barrier names.
			if run.closed && (transitionhistory.Compare(transitionhistory.LastVersionedTransition(run.history), req.GetVersionedTransition()) == 0 ||
				(run.closeVT != nil && transitionhistory.Compare(run.closeVT, req.GetVersionedTransition()) == 0 && HasTransition(run.history, run.closeVT))) {
				return enumsspb.ENSURE_REPLICATED_RESULT_OK, run, nil
			}
			return enumsspb.ENSURE_REPLICATED_RESULT_ZOMBIE, run, nil
		}
		return enumsspb.ENSURE_REPLICATED_RESULT_OK, run, nil
	}
	handlerStart := time.Now()
	var pulled []string
	respond := func(r enumsspb.EnsureReplicatedResult, run localRun, msg string) *historyservice.EnsureReplicatedResponse {
		outcome := r.String()
		if r == enumsspb.ENSURE_REPLICATED_RESULT_OK && len(pulled) == 0 {
			outcome = "LOCAL_OK"
		}
		detail := msg
		if len(pulled) > 0 {
			detail = strings.TrimSpace("pulled=" + strings.Join(pulled, ",") + " " + msg)
		}
		logDecision(logger, decision{event: "passive.ensure", key: key, vt: req.GetVersionedTransition(),
			origin: req.GetRequesterCluster(), latency: time.Since(handlerStart), result: outcome, detail: detail})
		return &historyservice.EnsureReplicatedResponse{Result: r, LocalVersionedTransition: run.vt, Message: msg}
	}

	// requesterActiveCheck (TLA+ SIM_everything_3c): serve a barrier only for the requester this cluster
	// itself believes is the active owner of the workflow, checked before any local answer or pull.
	// Order: am-I-active -> requester-is-active (per MY view) -> memberOnlyOK -> local check -> pull.
	// Trace it prevents: a deposed active A (stale view, still "active") writes at its old version and
	// asks the current passive B; B pulls/applies A's stale lineage extension and OKs; A dispatches; the
	// real active C never has it and A's branch later loses -> orphan side effect.
	viewActive := nsEntry.ActiveClusterName(namespace.RoutingKey{ID: key.WorkflowID})
	if viewActive == currentCluster && !planted(currentCluster, PlantedPullWhenActive, key.NamespaceID) {
		return respond(enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, localRun{},
			"receiver is active for the namespace (G5): never confirms on another cluster's behalf"), nil
	}
	if viewActive != req.GetRequesterCluster() && !planted(currentCluster, PlantedSkipRequesterActiveCheck, key.NamespaceID) {
		return respond(enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, localRun{},
			fmt.Sprintf("requester %s is not the active cluster in this cluster's view (active: %s)", req.GetRequesterCluster(), viewActive)), nil
	}

	// G19 memberOnlyOK: confirm only as a member of the confirming set per THIS cluster's current view,
	// checked BEFORE the local fast path. A cluster removed from the namespace's replica set (e.g. after
	// a handover elsewhere) must never confirm on a stale requester's behalf, even if it still has the
	// transition locally.
	if !slices.Contains(nsEntry.ClusterNames(key.WorkflowID), currentCluster) {
		return respond(enumsspb.ENSURE_REPLICATED_RESULT_ERROR, localRun{},
			"not a member of the namespace's replica set for this workflow"), nil
	}

	result, run, err := evaluate()
	if err != nil {
		return respond(enumsspb.ENSURE_REPLICATED_RESULT_ERROR, run, err.Error()), nil
	}
	if result != enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED {
		return respond(result, run, ""), nil
	}

	source := req.GetRequesterCluster()
	remote, err := shard.GetRemoteAdminClient(source)
	if err != nil {
		return respond(enumsspb.ENSURE_REPLICATED_RESULT_ERROR, run, err.Error()), nil
	}
	targetClusterID := int32(shard.GetClusterMetadata().GetAllClusterInfo()[currentCluster].InitialFailoverVersion)

	pc := pullCtx{wcc: wcc, remote: remote, replicate: replicate, deleteRun: deleteRun, archetypeID: archetypeID,
		source: source, targetClusterID: targetClusterID, cluster: currentCluster, logger: logger, pulled: &pulled,
		shardID: shard.GetShardID()}
	// doPulls brings this cluster up to the requester's state for the run (UNSPECIFIED = done).
	doPulls := func(ctx context.Context, pc pullCtx) pullOutcome {
		if planted(currentCluster, PlantedNarrowPull, key.NamespaceID) {
			// PLANTED BUG (old G15): the requester's current run, then the requested run.
			if cur := req.GetRequesterCurrentRunId(); cur != "" && cur != key.RunID {
				_, _ = pc.pull(ctx, definition.NewWorkflowKey(key.NamespaceID, key.WorkflowID, cur))
			}
		} else {
			// G15 (pullPassiveCurFirst): first bring this cluster's own current run of the workflow id up
			// to the requester's state, so applying the requested run cannot overtake (and zombify or
			// terminate) a previous run whose completion is still in flight. A run the requester doesn't
			// have is skipped; any other failure of this pre-step stops here (never continue silently).
			passiveCur, err := currentRunID(ctx, wcc, key.NamespaceID, key.WorkflowID)
			if err != nil {
				return pullOutcome{enumsspb.ENSURE_REPLICATED_RESULT_ERROR, err.Error()}
			}
			if passiveCur != "" && passiveCur != key.RunID {
				if r, msg := pc.pull(ctx, definition.NewWorkflowKey(key.NamespaceID, key.WorkflowID, passiveCur)); r != enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED && !pullSkippable(msg) {
					return pullOutcome{r, "pulling this cluster's current run " + passiveCur + ": " + msg}
				}
			}
		}
		r, msg := pc.pull(ctx, key)
		return pullOutcome{r, msg}
	}
	// PERF-4: concurrent barriers for the same run from the same requester share ONE pull (the pull
	// brings the whole run up to the source's current state). Each caller then re-evaluates its OWN
	// transition on local state (evaluate below): an OK is never derived from another caller's request.
	// The shared pull runs detached from the first caller's cancellation, bounded by its deadline.
	flightKey := source + "|" + key.NamespaceID + "|" + key.WorkflowID + "|" + key.RunID
	ch := pullFlight.DoChan(flightKey, func() (any, error) {
		budget := maxPullBudget
		if d, ok := ctx.Deadline(); ok {
			budget = min(max(time.Until(d), minPullBudget), maxPullBudget)
		}
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), budget)
		defer cancel()
		return doPulls(fctx, pc), nil
	})
	var po pullOutcome
	select {
	case res := <-ch:
		po, _ = res.Val.(pullOutcome)
		if res.Shared {
			pulled = append(pulled, "shared-pull")
		}
	case <-ctx.Done():
		return respond(enumsspb.ENSURE_REPLICATED_RESULT_ERROR, run, ctx.Err().Error()), nil
	}
	if po.result != enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED {
		return respond(po.result, run, po.msg), nil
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

type pullOutcome struct {
	result enumsspb.EnsureReplicatedResult
	msg    string
}

const (
	minPullBudget = 500 * time.Millisecond
	maxPullBudget = 10 * time.Second
)

// pullFlight coalesces passive pulls per (requester, run) (PERF-4).
var pullFlight singleflight.Group

type pullCtx struct {
	wcc             api.WorkflowConsistencyChecker
	remote          adminservice.AdminServiceClient
	replicate       ReplicateFn
	deleteRun       DeleteFn
	archetypeID     chasm.ArchetypeID
	source          string
	targetClusterID int32
	cluster         string
	logger          log.Logger
	pulled          *[]string // runs pulled by this handler, for the decision log
	shardID         int32
}

// RT-1: finish applying a pulled artifact even if the requester's deadline expires meanwhile. The artifact
// is committed source state, exactly what the replication stream would apply, so applying it late is safe
// (PassiveNeverAhead; a parked-then-applied pull is the fp-p3 interleaving). Bound by the requester's
// deadline instead, a pull whose round trip exceeds the per-attempt RPC timeout (2 x RTT + apply > the
// attempt cap; RTT >= ~900ms with the 2s default) is thrown away on every attempt and confirmation then
// waits for the stream alone (observed: tens of seconds at 1s RTT).
//
// The detached work is bounded: at most one detached apply per run (concurrent handlers for the same run
// join it), at most maxDetachedAppliesPerShard per shard (beyond that the apply stays bound to the
// requester's context, the pre-RT-1 behaviour), and each is bounded by pullApplyTimeout.
const (
	pullApplyTimeout           = 10 * time.Second
	maxDetachedAppliesPerShard = 32
)

var (
	applyFlight     singleflight.Group
	detachedMu      sync.Mutex
	detachedApplies = map[int32]int{}
)

func acquireDetached(shardID int32) bool {
	detachedMu.Lock()
	defer detachedMu.Unlock()
	if detachedApplies[shardID] >= maxDetachedAppliesPerShard {
		return false
	}
	detachedApplies[shardID]++
	return true
}

func releaseDetached(shardID int32) {
	detachedMu.Lock()
	defer detachedMu.Unlock()
	detachedApplies[shardID]--
}

// detachedAppliesInFlight reports the detached applies currently running on a shard (tests, gauges).
func detachedAppliesInFlight(shardID int32) int {
	detachedMu.Lock()
	defer detachedMu.Unlock()
	return detachedApplies[shardID]
}

// apply applies a pulled artifact (see RT-1 above). The caller waits for the apply or for its own
// context, whichever comes first; a detached apply keeps running after the caller gives up.
func (p pullCtx) apply(ctx context.Context, key definition.WorkflowKey, art *replicationspb.VersionedTransitionArtifact) error {
	// Keyed by requester too: pulls from different requesters are never coalesced (TLA: never coalesce
	// across requesters).
	flightKey := fmt.Sprintf("%s|%s|%s|%s|%s", p.cluster, p.source, key.NamespaceID, key.WorkflowID, key.RunID)
	ch := applyFlight.DoChan(flightKey, func() (any, error) {
		actx := ctx
		if acquireDetached(p.shardID) {
			defer releaseDetached(p.shardID)
			var cancel context.CancelFunc
			actx, cancel = context.WithTimeout(context.WithoutCancel(ctx), pullApplyTimeout)
			defer cancel()
		}
		return nil, p.replicate(actx, p.archetypeID, art, p.source)
	})
	select {
	case r := <-ch:
		if r.Shared {
			// Joined an apply of an artifact pulled by an earlier handler: apply this handler's own (possibly
			// newer) artifact too, bound to its own context, instead of answering "still missing" and making
			// the requester retry. Re-applying an already-applied state is ErrDuplicate (ignored by the caller).
			return p.replicate(ctx, p.archetypeID, art, p.source)
		}
		return r.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// notFoundOnSource marks a pull whose source does not have the run.
const notFoundOnSource = "not found on source"

func pullSkippable(msg string) bool { return msg == notFoundOnSource }

// pull fetches one run's state from the source and applies it. It returns UNSPECIFIED on success.
func (p pullCtx) pull(ctx context.Context, key definition.WorkflowKey) (result enumsspb.EnsureReplicatedResult, msg string) {
	if p.pulled != nil {
		defer func() {
			outcome := "applied"
			if result != enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED {
				outcome = result.String()
			}
			*p.pulled = append(*p.pulled, key.RunID+":"+outcome)
		}()
	}
	run, err := readRun(ctx, p.wcc, key)
	if err != nil {
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, err.Error()
	}
	syncReq := &adminservice.SyncWorkflowStateRequest{
		NamespaceId:     key.NamespaceID,
		Execution:       executionOf(key),
		ArchetypeId:     p.archetypeID,
		TargetClusterId: p.targetClusterID,
	}
	if run.exists {
		syncReq.VersionedTransition = run.vt
		vh := run.versionHis
		for _, h := range vh.GetHistories() {
			h.BranchToken = nil
		}
		syncReq.VersionHistories = vh
	}
	resp, err := p.remote.SyncWorkflowState(ctx, syncReq)
	if err == nil {
		// An error injected here is handled exactly like a pull error (e.g. notfound drives G1).
		err = fault(ctx, p.cluster, PassiveBetweenPullAndApply, key.NamespaceID, key)
	}
	if err != nil {
		return p.pullError(ctx, key, run.exists, err)
	}
	if err := p.apply(ctx, key, resp.GetVersionedTransitionArtifact()); err != nil && !errors.Is(err, consts.ErrDuplicate) {
		p.logger.Info("sync replication pull apply failed",
			tag.WorkflowNamespaceID(key.NamespaceID), tag.WorkflowID(key.WorkflowID), tag.WorkflowRunID(key.RunID), tag.Error(err))
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, err.Error()
	}
	return enumsspb.ENSURE_REPLICATED_RESULT_UNSPECIFIED, ""
}

// pullError classifies a failed pull (or an error injected between pull and apply).
func (p pullCtx) pullError(ctx context.Context, key definition.WorkflowKey, existsLocally bool, err error) (enumsspb.EnsureReplicatedResult, string) {
	if _, ok := errors.AsType[*serviceerror.WorkflowNotReady](err); ok {
		return enumsspb.ENSURE_REPLICATED_RESULT_NOT_READY, err.Error()
	}
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		if existsLocally && planted(p.cluster, PlantedDeleteOnNotFound, key.NamespaceID) && p.deleteRun != nil {
			_ = p.deleteRun(ctx, key) // PLANTED BUG (G1)
		}
		// G1: never delete the local copy.
		return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, notFoundOnSource
	}
	return enumsspb.ENSURE_REPLICATED_RESULT_ERROR, err.Error()
}
