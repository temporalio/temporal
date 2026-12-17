package syncreplication

import (
	"context"
	"errors"
	"testing"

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
	pulled      []string
	deletedRuns []string
}

type runState struct {
	history []*persistencespb.VersionedTransition
	zombie  bool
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

	rc := &persistencespb.NamespaceReplicationConfig{ActiveClusterName: w.activeIn, Clusters: []string{"A", "B"}}
	ns := namespace.NewGlobalNamespaceForTest(&persistencespb.NamespaceInfo{Id: "ns-id", Name: "ns"}, nil, rc, 1)
	shard.EXPECT().GetNamespaceRegistry().Return(registry).AnyTimes()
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
			w.pulled = append(w.pulled, run)
			if w.sourceErr != nil {
				return nil, w.sourceErr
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
							ExecutionState: &persistencespb.WorkflowExecutionState{RunId: run},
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
		if existing, ok := w.runs[run]; ok {
			existing.history = h
			return nil
		}
		newRun := &runState{history: h}
		if w.current != "" {
			cur := w.runs[w.current]
			if cur.history[len(cur.history)-1].NamespaceFailoverVersion >= h[len(h)-1].NamespaceFailoverVersion {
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
	resp, err := HandleEnsureReplicated(context.Background(), req, shard, wcc, rep, log.NewNoopLogger())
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
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, handle(t, w, ensureReq("x", vt(1, 1), "")), "but answers from local state")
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

func TestPassiveSyncsRequesterCurrentRunFirstG15(t *testing.T) {
	// The requester's current run is y (newer); x was requested. B must learn y too, so it never
	// answers OK for x while y is current on the requester.
	w := &passiveWorld{activeIn: "A", runs: map[string]*runState{},
		source: map[string]*runState{
			"y": {history: []*persistencespb.VersionedTransition{vt(1, 1), vt(3, 2)}},
			"x": {history: []*persistencespb.VersionedTransition{vt(1, 1)}},
		}}
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_ZOMBIE, handle(t, w, ensureReq("x", vt(1, 1), "y")))
	require.Equal(t, []string{"y", "x"}, w.pulled, "requester's current run is synced first")
	require.Equal(t, "y", w.current)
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
