package syncreplication

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"

	enumspb "go.temporal.io/api/enums/v1"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/adminservicemock/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/api"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.uber.org/mock/gomock"
)

// passiveWorld is an in-memory passive cluster "B" for HandleEnsureReplicated: runs keyed by run id,
// a current run pointer, and a requester "A" whose SyncWorkflowState / apply are scripted.
type passiveWorld struct {
	runs     map[string]*runState
	current  string
	activeIn string
	// what the source returns for each run (nil = NotFound)
	source      map[string]*runState
	sourceErr   error
	sourceErrOn map[string]error // per-run source error
	pulled      []string
	clusters    []string // namespace replica set (default A, B)
	// syncEntered/syncGate, when set, make the source's SyncWorkflowState signal entry and block until
	// the gate is closed (to make concurrent barriers join one pull).
	syncEntered chan struct{}
	syncGate    chan struct{}
}

type runState struct {
	history []*persistencespb.VersionedTransition
	zombie  bool
	closed  bool
}

func vt(v, c int64) *persistencespb.VersionedTransition {
	return &persistencespb.VersionedTransition{NamespaceFailoverVersion: v, TransitionCount: c}
}

func (w *passiveWorld) setup(t *testing.T) (historyi.ShardContext, api.WorkflowConsistencyChecker, ReplicateFn) {
	ctrl := gomock.NewController(t)
	shard := historyi.NewMockShardContext(ctrl)
	registry := namespace.NewMockRegistry(ctrl)
	meta := cluster.NewMockMetadata(ctrl)
	remote := adminservicemock.NewMockAdminServiceClient(ctrl)
	wcc := api.NewMockWorkflowConsistencyChecker(ctrl)

	clusters := w.clusters
	if clusters == nil {
		clusters = []string{"A", "B"}
	}
	rc := &persistencespb.NamespaceReplicationConfig{ActiveClusterName: w.activeIn, Clusters: clusters}
	ns := namespace.NewGlobalNamespaceForTest(&persistencespb.NamespaceInfo{Id: "ns-id", Name: "ns"}, nil, rc, 1)
	shard.EXPECT().GetNamespaceRegistry().Return(registry).AnyTimes()
	shard.EXPECT().GetShardID().Return(int32(1)).AnyTimes()
	registry.EXPECT().GetNamespaceByID(namespace.ID("ns-id")).Return(ns, nil).AnyTimes()
	shard.EXPECT().GetClusterMetadata().Return(meta).AnyTimes()
	meta.EXPECT().GetCurrentClusterName().Return("B").AnyTimes()
	meta.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{"A": {InitialFailoverVersion: 1}, "B": {InitialFailoverVersion: 2}}).AnyTimes()
	shard.EXPECT().GetRemoteAdminClient("A").Return(remote, nil).AnyTimes()

	wcc.EXPECT().GetWorkflowLease(gomock.Any(), gomock.Any(), gomock.Any(), locks.PriorityLow).DoAndReturn(
		func(_ context.Context, _ any, key definition.WorkflowKey, _ locks.Priority) (api.WorkflowLease, error) {
			r, ok := w.runs[key.RunID]
			if !ok {
				return nil, serviceerror.NewNotFound("no run")
			}
			ms := historyi.NewMockMutableState(ctrl)
			ms.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
				TransitionHistory: r.history, VersionHistories: &historyspb.VersionHistories{},
			}).AnyTimes()
			state := enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING
			if r.zombie {
				state = enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE
			}
			if r.closed {
				state = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
			}
			ms.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{State: state}).AnyTimes()
			ms.EXPECT().CurrentVersionedTransition().Return(r.history[len(r.history)-1]).AnyTimes()
			return api.NewWorkflowLease(nil, func(error) {}, ms), nil
		}).AnyTimes()
	wcc.EXPECT().GetCurrentWorkflowRunID(gomock.Any(), "ns-id", "wf", locks.PriorityLow).DoAndReturn(
		func(context.Context, string, string, locks.Priority) (string, error) {
			if w.current == "" {
				return "", serviceerror.NewNotFound("none")
			}
			return w.current, nil
		}).AnyTimes()
	remote.EXPECT().SyncWorkflowState(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *adminservice.SyncWorkflowStateRequest, _ ...any) (*adminservice.SyncWorkflowStateResponse, error) {
			run := req.GetExecution().GetRunId()
			if w.syncEntered != nil {
				w.syncEntered <- struct{}{}
				<-w.syncGate
			}
			w.pulled = append(w.pulled, run)
			if w.sourceErr != nil {
				return nil, w.sourceErr
			}
			if err := w.sourceErrOn[run]; err != nil {
				return nil, err
			}
			src, ok := w.source[run]
			if !ok {
				return nil, serviceerror.NewNotFound("source has no such run")
			}
			return &adminservice.SyncWorkflowStateResponse{VersionedTransitionArtifact: &replicationspb.VersionedTransitionArtifact{
				StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateSnapshotAttributes{
					SyncWorkflowStateSnapshotAttributes: &replicationspb.SyncWorkflowStateSnapshotAttributes{
						State: &persistencespb.WorkflowMutableState{
							ExecutionInfo:  &persistencespb.WorkflowExecutionInfo{TransitionHistory: src.history},
							ExecutionState: &persistencespb.WorkflowExecutionState{RunId: run, Status: runStatus(src.closed)},
						},
					},
				},
			}}, nil
		}).AnyTimes()

	// Apply with the zombie rule: the newest run (highest version) becomes current, an older
	// incoming run becomes a zombie.
	replicate := func(_ context.Context, _ chasm.ArchetypeID, art *replicationspb.VersionedTransitionArtifact, source string) error {
		require.Equal(t, "A", source)
		st := art.GetSyncWorkflowStateSnapshotAttributes().GetState()
		run := st.GetExecutionState().GetRunId()
		h := st.GetExecutionInfo().GetTransitionHistory()
		closed := st.GetExecutionState().GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
		if existing, ok := w.runs[run]; ok {
			existing.history = h
			existing.closed = closed
			return nil
		}
		newRun := &runState{history: h, closed: closed}
		if w.current != "" {
			cur := w.runs[w.current]
			if !cur.closed && cur.history[len(cur.history)-1].NamespaceFailoverVersion >= h[len(h)-1].NamespaceFailoverVersion {
				newRun.zombie = true
				w.runs[run] = newRun
				return nil
			}
		}
		w.runs[run] = newRun
		w.current = run
		return nil
	}
	return shard, wcc, replicate
}

func ensureReq(run string, target *persistencespb.VersionedTransition, requesterCurrent string) *historyservice.EnsureReplicatedRequest {
	return &historyservice.EnsureReplicatedRequest{
		NamespaceId:           "ns-id",
		Execution:             &commonpb.WorkflowExecution{WorkflowId: "wf", RunId: run},
		VersionedTransition:   target,
		RequesterCluster:      "A",
		RequesterCurrentRunId: requesterCurrent,
	}
}

func handle(t *testing.T, w *passiveWorld, req *historyservice.EnsureReplicatedRequest) enumsspb.EnsureReplicatedResult {
	shard, wcc, rep := w.setup(t)
	resp, err := HandleEnsureReplicated(context.Background(), req, shard, wcc, rep,
		func(_ context.Context, key definition.WorkflowKey) error { delete(w.runs, key.RunID); return nil },
		log.NewNoopLogger())
	require.NoError(t, err)
	return resp.GetResult()
}

func TestPassiveFastPathOK(t *testing.T) {
	w := &passiveWorld{activeIn: "A", current: "x", runs: map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 3)}}}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, handle(t, w, ensureReq("x", vt(1, 2), "")))
	require.Empty(t, w.pulled, "has it: no pull")
}

func TestPassivePullsWhenBehind(t *testing.T) {
	w := &passiveWorld{activeIn: "A", runs: map[string]*runState{},
		source: map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 1)}}}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, handle(t, w, ensureReq("x", vt(1, 1), "")))
	require.Equal(t, []string{"x"}, w.pulled)
}

func TestPassiveNeverPullsWhenActiveG5(t *testing.T) {
	w := &passiveWorld{activeIn: "B", runs: map[string]*runState{}, source: map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 1)}}}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, handle(t, w, ensureReq("x", vt(1, 1), "")))
	require.Empty(t, w.pulled, "G5: a cluster active for the namespace never pulls")

	w.runs["x"] = &runState{history: []*persistencespb.VersionedTransition{vt(1, 1)}}
	w.current = "x"
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, handle(t, w, ensureReq("x", vt(1, 1), "")),
		"requesterActiveCheck: an active cluster never confirms on another cluster's behalf, even from local state")
	require.Empty(t, w.pulled)
}

func TestPassiveNotFoundNeverDeletesG1(t *testing.T) {
	w := &passiveWorld{activeIn: "A", current: "x", runs: map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 1)}}},
		source: map[string]*runState{}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ERROR, handle(t, w, ensureReq("x", vt(1, 5), "")))
	require.Contains(t, w.runs, "x", "G1: the local copy survives a NotFound pull")
}

func TestPassiveZombieIsNeverOKG2(t *testing.T) {
	// y (v2) is current on B; x (v1) arrives older -> zombie -> never OK.
	w := &passiveWorld{activeIn: "A", current: "y",
		runs:   map[string]*runState{"y": {history: []*persistencespb.VersionedTransition{vt(2, 1)}}},
		source: map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 1)}}}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ZOMBIE, handle(t, w, ensureReq("x", vt(1, 1), "")))
}

func TestPassiveNotCurrentIsNeverOK(t *testing.T) {
	// x exists and is not a zombie, but y is current (e.g. x completed, y started): not OK.
	w := &passiveWorld{activeIn: "A", current: "y", runs: map[string]*runState{
		"x": {history: []*persistencespb.VersionedTransition{vt(1, 4)}},
		"y": {history: []*persistencespb.VersionedTransition{vt(1, 6)}},
	}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ZOMBIE, handle(t, w, ensureReq("x", vt(1, 4), "")))
}

// G15 / TLA "pullPassiveCurFirst": the previous run x completed on the requester, but this passive
// still has x current and open. Applying y first would zombify x here; the passive must first bring
// its own current run x up to date (completed), then apply y.
func TestPassivePullsOwnCurrentRunFirstG15(t *testing.T) {
	w := &passiveWorld{activeIn: "A", current: "x",
		runs: map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 2)}}},
		source: map[string]*runState{
			"x": {history: []*persistencespb.VersionedTransition{vt(1, 4)}, closed: true},
			"y": {history: []*persistencespb.VersionedTransition{vt(1, 1)}},
		}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, handle(t, w, ensureReq("y", vt(1, 1), "y")))
	require.Equal(t, []string{"x", "y"}, w.pulled, "own current run first, then the requested run")
	require.False(t, w.runs["x"].zombie, "x is never zombified")
	require.True(t, w.runs["x"].closed, "x's completion is applied before y")
	require.Equal(t, "y", w.current)
}

func TestPassivePreStepNotFoundIsSkipped(t *testing.T) {
	// The passive's current run is not on the requester (e.g. it lost a failover): skip it.
	w := &passiveWorld{activeIn: "A", current: "z",
		runs:   map[string]*runState{"z": {history: []*persistencespb.VersionedTransition{vt(1, 1)}, closed: true}},
		source: map[string]*runState{"y": {history: []*persistencespb.VersionedTransition{vt(1, 1)}}}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, handle(t, w, ensureReq("y", vt(1, 1), "")))
	require.Equal(t, []string{"z", "y"}, w.pulled)
	require.Contains(t, w.runs, "z", "G1 still holds for the pre-step")
}

func TestPassivePreStepErrorStops(t *testing.T) {
	w := &passiveWorld{activeIn: "A", current: "x",
		runs:        map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 2)}}},
		source:      map[string]*runState{"y": {history: []*persistencespb.VersionedTransition{vt(1, 1)}}},
		sourceErrOn: map[string]error{"x": errors.New("transport")}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ERROR, handle(t, w, ensureReq("y", vt(1, 1), "")))
	require.Equal(t, []string{"x"}, w.pulled, "a failed pre-step never silently continues to the requested run")
	require.NotContains(t, w.runs, "y")
}

func TestPassivePreStepNotReadyStops(t *testing.T) {
	w := &passiveWorld{activeIn: "A", current: "x",
		runs:        map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 2)}}},
		source:      map[string]*runState{"y": {history: []*persistencespb.VersionedTransition{vt(1, 1)}}},
		sourceErrOn: map[string]error{"x": serviceerror.NewWorkflowNotReady("buffered")}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_NOT_READY, handle(t, w, ensureReq("y", vt(1, 1), "")))
}

func runStatus(closed bool) enumspb.WorkflowExecutionStatus {
	if closed {
		return enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	}
	return enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
}

func TestPassiveNotReadyOnBufferedEvents(t *testing.T) {
	w := &passiveWorld{activeIn: "A", runs: map[string]*runState{}, sourceErr: serviceerror.NewWorkflowNotReady("buffered events")}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_NOT_READY, handle(t, w, ensureReq("x", vt(1, 1), "")))
}

func TestPassiveSourceErrorIsError(t *testing.T) {
	w := &passiveWorld{activeIn: "A", current: "x", runs: map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 1)}}},
		sourceErr: errors.New("boom")}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ERROR, handle(t, w, ensureReq("x", vt(1, 3), "")))
	require.Contains(t, w.runs, "x")
}

// An error injected at betweenPullAndApply is handled exactly like a pull error: a NotFound goes
// through the G1 path (copy kept), and only the planted deleteOnNotFound switch deletes.
func TestInjectedNotFoundBetweenPullAndApplyUsesG1Path(t *testing.T) {
	reg := failpoint.NewRegistry()
	SetFailpointRegistry("B", reg)
	t.Cleanup(func() { SetFailpointRegistry("B", nil) })
	failpointtest.Inject(t, reg, PassiveBetweenPullAndApply).Return(serviceerror.NewNotFound("injected"))

	w := &passiveWorld{activeIn: "A", current: "x",
		runs:   map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 1)}}},
		source: map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 3)}}}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ERROR, handle(t, w, ensureReq("x", vt(1, 3), "")))
	require.Contains(t, w.runs, "x", "G1: copy kept")

	failpointtest.Inject(t, reg, PlantedDeleteOnNotFound).On()
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ERROR, handle(t, w, ensureReq("x", vt(1, 3), "")))
	require.NotContains(t, w.runs, "x", "planted G1 bug deletes on the injected NotFound too")
}

// G19 memberOnlyOK: a cluster that its own view says is not in the replica set never confirms, even
// when it has the transition locally (checked before the fast path), and never pulls.
func TestPassiveMemberOnlyOKG19(t *testing.T) {
	w := &passiveWorld{activeIn: "A", clusters: []string{"A", "C"}, current: "x",
		runs:   map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 3)}}},
		source: map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 3)}}}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ERROR, handle(t, w, ensureReq("x", vt(1, 2), "")))
	require.Empty(t, w.pulled)
}

func TestPassiveCloseOfSupersededRunIsOK(t *testing.T) {
	// G20: x was continued-as-new into y. The close of x (its last transition) is confirmed although y
	// is current; any other transition of x is still never OK (G2).
	w := &passiveWorld{activeIn: "A", current: "y", runs: map[string]*runState{
		"x": {history: []*persistencespb.VersionedTransition{vt(1, 4)}, closed: true},
		"y": {history: []*persistencespb.VersionedTransition{vt(1, 4)}},
	}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, handle(t, w, ensureReq("x", vt(1, 4), "")))
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ZOMBIE, handle(t, w, ensureReq("x", vt(1, 2), "")), "an earlier transition of a superseded run")
}

// requesterActiveCheck (TLA+ SIM_everything_3c): a member passive B serves only the requester that B
// itself believes is active. A deposed active A (stale view) gets NOT_ACTIVE, before any local answer
// or pull, even though B has the transition / could pull it.
func TestPassiveRequesterActiveCheck(t *testing.T) {
	w := &passiveWorld{activeIn: "C", clusters: []string{"A", "B", "C"}, current: "x",
		runs:   map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 3)}}},
		source: map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 5)}}}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, handle(t, w, ensureReq("x", vt(1, 2), "")), "has it locally: still refused")
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, handle(t, w, ensureReq("x", vt(1, 5), "")), "behind: refused, no pull")
	require.Empty(t, w.pulled, "never pulls the stale requester's lineage")

	w.activeIn = "A" // B's view: A is the active owner -> served
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, handle(t, w, ensureReq("x", vt(1, 2), "")))
}

// RT-1: an artifact that was pulled is applied even if the requester's deadline has already expired, so
// the work carries over to the requester's next attempt (which then takes the fast path) instead of being
// thrown away on every attempt when 2 x RTT + apply exceeds the per-attempt RPC timeout.
func TestPassiveAppliesPulledArtifactPastRequesterDeadline(t *testing.T) {
	w := &passiveWorld{activeIn: "A", runs: map[string]*runState{},
		source: map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 1)}}}}
	shard, wcc, rep := w.setup(t)
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	wrapped := func(actx context.Context, a chasm.ArchetypeID, art *replicationspb.VersionedTransitionArtifact, src string) error {
		cancel() // the requester gives up while the apply is running
		time.Sleep(20 * time.Millisecond)
		err := actx.Err()
		if err == nil {
			err = rep(actx, a, art, src)
		}
		done <- err
		return err
	}
	_, err := HandleEnsureReplicated(ctx, ensureReq("x", vt(1, 1), ""), shard, wcc, wrapped,
		func(context.Context, definition.WorkflowKey) error { return nil }, log.NewNoopLogger())
	require.NoError(t, err)
	select {
	case err := <-done:
		require.NoError(t, err, "apply must not inherit the requester's cancellation")
	case <-time.After(5 * time.Second):
		t.Fatal("detached apply never finished")
	}
	require.Contains(t, w.runs, "x", "pulled state applied: the next attempt answers from the fast path")
	require.Eventually(t, func() bool { return detachedAppliesInFlight(1) == 0 }, time.Second, 5*time.Millisecond)
}

// RT-1 bound: concurrent handlers for the same run share ONE detached apply (retries during a long
// partition or slow apply never pile up goroutines/applies per run).
func TestPassiveDetachedApplySingleflightPerRun(t *testing.T) {
	var calls atomic.Int32
	release := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		// one world per requester (no shared test state); the apply flight key is per (cluster, run)
		w := &passiveWorld{activeIn: "A", runs: map[string]*runState{},
			source: map[string]*runState{"x": {history: []*persistencespb.VersionedTransition{vt(1, 1)}}}}
		shard, wcc, _ := w.setup(t)
		slow := func(context.Context, chasm.ArchetypeID, *replicationspb.VersionedTransitionArtifact, string) error {
			calls.Add(1)
			<-release
			return nil
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			_, _ = HandleEnsureReplicated(ctx, ensureReq("x", vt(1, 1), ""), shard, wcc, slow,
				func(context.Context, definition.WorkflowKey) error { return nil }, log.NewNoopLogger())
		}()
	}
	wg.Wait() // every requester gave up (50ms) while the single apply is still blocked
	require.Equal(t, int32(1), calls.Load(), "one detached apply per (requester, run)")
	require.Equal(t, 1, detachedAppliesInFlight(1))
	close(release)
	require.Eventually(t, func() bool { return detachedAppliesInFlight(1) == 0 }, 2*time.Second, 5*time.Millisecond)
}

// RT-1 bound: at most maxDetachedAppliesPerShard detached applies per shard; beyond the cap the apply
// stays bound to the requester's context (pre-RT-1 behaviour).
func TestPassiveDetachedApplyPerShardCap(t *testing.T) {
	for i := 0; i < maxDetachedAppliesPerShard; i++ {
		require.True(t, acquireDetached(7))
	}
	require.False(t, acquireDetached(7), "cap reached")
	require.True(t, acquireDetached(8), "per shard")
	releaseDetached(8)
	for i := 0; i < maxDetachedAppliesPerShard; i++ {
		releaseDetached(7)
	}
	require.Equal(t, 0, detachedAppliesInFlight(7))
}

// RT-1 adaptive attempt cap: never below the configured value, raised to 3 x EWMA(RTT) + 250ms.
func TestAttemptTimeoutAdaptsToObservedRoundTrip(t *testing.T) {
	roundTrips.reset()
	defer roundTrips.reset()
	rc := &persistencespb.NamespaceReplicationConfig{ActiveClusterName: "A", Clusters: []string{"A", "B"}}
	ns := namespace.NewGlobalNamespaceForTest(&persistencespb.NamespaceInfo{Id: "ns-id", Name: "ns"}, nil, rc, 1)
	require.Equal(t, 2*time.Second, AttemptCap(2*time.Second, ns, "wf", "A"), "no sample: configured")
	roundTrips.observe("B", 50*time.Millisecond)
	require.Equal(t, 2*time.Second, AttemptCap(2*time.Second, ns, "wf", "A"), "fast link: configured")
	roundTrips.reset()
	roundTrips.observe("B", time.Second)
	require.Equal(t, 3250*time.Millisecond, AttemptCap(2*time.Second, ns, "wf", "A"), "1s RTT: room for a pull")
	require.Equal(t, 1500*time.Millisecond, AttemptTimeout(1500*time.Millisecond, 2*time.Second, ns, "wf", "A"), "never past the caller's budget")
	require.Equal(t, 100*time.Millisecond, AttemptTimeout(0, 2*time.Second, ns, "wf", "A"))
	roundTrips.observe("B", time.Hour)
	require.Equal(t, maxAttemptFloor, AttemptCap(2*time.Second, ns, "wf", "A"), "bounded")
}
