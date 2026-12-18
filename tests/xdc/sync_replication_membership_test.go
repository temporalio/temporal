package xdc

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/service/history/syncreplication"
	"go.temporal.io/testx/failpoint/failpointtest"
	"google.golang.org/protobuf/types/known/durationpb"
)

// SyncReplicationMembershipSuite runs the sync replication protocol on THREE clusters (A=0, B=1, C=2)
// to cover replica-set changes (migration, passive migration) and the receiving-side rule with more
// than two members (SRV-MEMBER / F-HO-1, F-HO-2).
type SyncReplicationMembershipSuite struct {
	SyncReplicationTestSuite
}

func TestSyncReplicationMembershipSuite(t *testing.T) {
	t.Parallel()
	s := &SyncReplicationMembershipSuite{}
	s.clusterNames = []string{"active", "standby", "third"}
	s.enableTransitionHistory = true
	s.dynamicConfigOverrides = map[dynamicconfig.Key]any{
		dynamicconfig.EnableSyncReplication.Key():           true,
		dynamicconfig.SyncReplicationEnsureRPCTimeout.Key(): 2 * time.Second,
	}
	suite.Run(t, s)
}

func (s *SyncReplicationMembershipSuite) SetupSuite() { s.setupSuite() }

// SetupTest skips the embedded two-cluster tests (they run in TestSyncReplicationTestSuite).
func (s *SyncReplicationMembershipSuite) SetupTest() {
	if !strings.Contains(s.T().Name(), "/TestMember_") {
		s.T().Skip("runs in TestSyncReplicationTestSuite")
	}
	s.setupTest()
}

func (s *SyncReplicationMembershipSuite) nsID(ctx context.Context, ns string) string {
	resp, err := s.clusters[0].FrontendClient().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns})
	s.Require().NoError(err)
	return resp.GetNamespaceInfo().GetId()
}

func (s *SyncReplicationMembershipSuite) pendingActivities(ctx context.Context, clusterIdx int, ns, wfID, runID string) int {
	resp, err := s.clusters[clusterIdx].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}, ArchetypeId: chasm.WorkflowArchetypeID,
	})
	if err != nil {
		return -1
	}
	return len(resp.GetDatabaseMutableState().GetActivityInfos())
}

// F-HO-2: a confirmation collected while the replica set was {A,B} must not answer CONFIRMED after C
// joins. A dedupe retry after the membership change re-barriers against C (which, with its stream
// blocked, can only get the run through the barrier's pull).
func (s *SyncReplicationMembershipSuite) TestMember_ConfirmationAfterMemberJoins() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createNamespace(true, s.clusters[:2]) // {A, B}, active A
	nsID := s.nsID(ctx, ns)
	tq := s.newTQ()
	wfID := "member-join-" + uuid.NewString()
	requestID := uuid.NewString()
	s.blockReplicationForWorkflow(2, wfID) // C never receives this workflow through the stream

	r := s.syncStart(ctx, 0, ns, wfID, requestID, tq, "fail", 5000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status)

	s.updateNamespaceClusters(ns, 0, s.clusters) // C joins: {A, B, C}
	exists, _, _ := s.runOnCluster(ctx, 2, nsID, wfID, r.runID)
	s.False(exists, "precondition: C does not have the run (stream blocked)")

	retry := s.syncStart(ctx, 0, ns, wfID, requestID, tq, "fail", 10000)
	s.Require().NoError(retry.err)
	s.Equal(r.runID, retry.runID, "dedupe")
	s.Equal(commonsr.StatusConfirmed, retry.status)
	exists, _, _ = s.runOnCluster(ctx, 2, nsID, wfID, r.runID)
	s.True(exists, "CONFIRMED after C joined means C has the run: the retry must re-barrier against C, not answer from {A,B}'s confirmation")
}

// F-HO-1 (G17 with three members): after a failover A->B, B holds a replicated activity authored by A
// (B has it) until C confirms it too; the author counts as one member, C still must confirm.
func (s *SyncReplicationMembershipSuite) TestMember_ReceiverSideNeedsThirdMember() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createGlobalNamespace() // {A, B, C}, active A
	nsID := s.nsID(ctx, ns)
	tq := s.newTQ()
	wfID := "member-g17-" + uuid.NewString()
	s.blockReplicationForWorkflow(2, wfID)
	cUp := s.passiveDown(2, nsID, false) // C cannot confirm anything

	start, err := s.clusters[0].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: wfID, WorkflowType: &commonpb.WorkflowType{Name: "sync-replication-xdc"},
		TaskQueue: tq, RequestId: uuid.NewString(), WorkflowRunTimeout: durationpb.New(10 * time.Minute),
		WorkflowTaskTimeout: durationpb.New(time.Minute), Identity: "sync-replication-test",
	})
	s.Require().NoError(err)
	wft := s.pollWFTEventually(ctx, 0, ns, tq, 30*time.Second)
	_, err = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: wft.GetTaskToken(), Identity: "sync-replication-test",
		Commands: []*commandpb.Command{syncActivityCommand("act", tq, "fail", 120000)},
	})
	s.Require().NoError(err)
	s.EventuallyWithT(func(t *assert.CollectT) {
		require.Equal(t, 1, s.pendingActivities(ctx, 1, ns, wfID, start.GetRunId()))
	}, 30*time.Second, 200*time.Millisecond, "B has the activity's scheduling (authored by A)")
	s.Nil(s.pollAT(ctx, 0, ns, tq, 3*time.Second), "held on A: C has not confirmed")

	// Fail over to B.
	_, err = s.clusters[0].FrontendClient().UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{
		Namespace: ns, ReplicationConfig: &replicationpb.NamespaceReplicationConfig{ActiveClusterName: s.clusters[1].ClusterName()},
	})
	s.Require().NoError(err)
	s.EventuallyWithT(func(t *assert.CollectT) {
		for _, c := range s.clusters[:2] {
			resp := s.describeNamespace(t, c, ns, true)
			require.Equal(t, s.clusters[1].ClusterName(), resp.GetReplicationConfig().GetActiveClusterName())
		}
	}, replicationWaitTime, replicationCheckInterval)
	s.waitForNamespaceCacheRefresh()

	s.Nil(s.pollAT(ctx, 1, ns, tq, 10*time.Second),
		"B (new active) must not release A's activity on the receiving side while C has not confirmed it")
	s.Equal(-1, s.pendingActivities(ctx, 2, ns, wfID, start.GetRunId()), "C still does not have the run")

	// C comes back: B's barrier asks C (not A: the author counts as confirmed), C pulls from B, release.
	cUp()
	s.NotNil(s.pollATEventually(ctx, 1, ns, tq, 2*time.Minute), "released once C confirmed")
	s.Equal(1, s.pendingActivities(ctx, 2, ns, wfID, start.GetRunId()), "C has the activity's scheduling")
}

func (s *SyncReplicationMembershipSuite) closeBarrier(ctx context.Context, clusterIdx int, ns, wfID, runID string) *persistencespb.ReplicationBarrier {
	resp, err := s.clusters[clusterIdx].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}, ArchetypeId: chasm.WorkflowArchetypeID,
	})
	if err != nil {
		return nil
	}
	return resp.GetDatabaseMutableState().GetExecutionInfo().GetReplicationBarriers()[commonsr.KeyClose]
}

// TLA L_cmark_reconfig_3c (liveness re-mark): a closed sync run's close was confirmed (durable mark)
// under {A,B}; C joins; a passive-local reader on B (a long-poll for the close) is blocked because the
// mark no longer covers B's view. B hints the active (the first hints are DROPPED), the active asks only
// C, rewrites the mark, and B's reader sees the close within a bounded time. A hint is never answered OK.
func (s *SyncReplicationMembershipSuite) TestMember_RemarkExtendsCloseMarkAfterMemberJoins() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	for _, c := range s.clusters {
		c.OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationPassiveReleaseFromMark, true)
	}
	ns := s.createNamespace(true, s.clusters[:2]) // {A, B}, active A
	nsID := s.nsID(ctx, ns)
	tq := s.newTQ()
	wfID := "member-remark-" + uuid.NewString()

	r := s.syncStart(ctx, 0, ns, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status)
	wft := s.pollWFTEventually(ctx, 0, ns, tq, 30*time.Second)
	_, err := s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: wft.GetTaskToken(), Identity: "sync-replication-test", Commands: []*commandpb.Command{completeWorkflowCommand()},
	})
	s.Require().NoError(err)
	ab := []string{s.clusters[0].ClusterName(), s.clusters[1].ClusterName()}
	slices.Sort(ab)
	var closeVT *persistencespb.VersionedTransition
	s.EventuallyWithT(func(t *assert.CollectT) {
		b := s.closeBarrier(ctx, 0, ns, wfID, r.runID)
		require.NotNil(t, b)
		require.Equal(t, ab, b.GetConfirmedClusters(), "the active recorded the close's durable mark under {A,B}")
		closeVT = b.GetVersionedTransition()
	}, time.Minute, 200*time.Millisecond)

	// Drop the first 3 re-mark hints the active receives.
	var hints atomic.Int32
	fp := injectFP(&s.SyncReplicationTestSuite, 0, nsID, syncreplication.PassiveEnsure.Before(), failpointtest.MayNotFire())
	fp.Call(func(context.Context) error {
		if hints.Add(1) <= 3 {
			return serviceerror.NewFailedPrecondition("failpoint: re-mark hint dropped (not retried by the RPC client)")
		}
		return nil
	})

	s.updateNamespaceClusters(ns, 0, s.clusters) // C joins: {A, B, C}
	started := time.Now()
	var closed bool
	for !closed && time.Since(started) < 2*time.Minute {
		pctx, pcancel := context.WithTimeout(ctx, 10*time.Second)
		resp, err := s.clusters[1].FrontendClient().GetWorkflowExecutionHistory(pctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID},
			WaitNewEvent: true, HistoryEventFilterType: enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT,
		})
		pcancel()
		if err == nil && len(resp.GetHistory().GetEvents()) > 0 {
			closed = true
		}
	}
	if !closed {
		for i := range 3 {
			b := s.closeBarrier(ctx, i, ns, wfID, r.runID)
			s.T().Logf("DEBUG cluster %d close barrier: %v", i, b)
			resp, err := s.clusters[i].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
				Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID}, ArchetypeId: chasm.WorkflowArchetypeID,
			})
			if err == nil {
				s.T().Logf("DEBUG cluster %d db transitions %v cache transitions %v", i,
					resp.GetDatabaseMutableState().GetExecutionInfo().GetTransitionHistory(),
					resp.GetCacheMutableState().GetExecutionInfo().GetTransitionHistory())
				s.T().Logf("DEBUG cluster %d cache barrier %v", i, resp.GetCacheMutableState().GetExecutionInfo().GetReplicationBarriers()[commonsr.KeyClose])
			}
		}
	}
	s.True(closed, "B's reader sees the close once the active extended the mark")
	s.Less(time.Since(started), 2*time.Minute)
	s.GreaterOrEqual(hints.Load(), int32(4), "dropped hints were retried")
	abc := []string{s.clusters[0].ClusterName(), s.clusters[1].ClusterName(), s.clusters[2].ClusterName()}
	slices.Sort(abc)
	s.Equal(abc, s.closeBarrier(ctx, 0, ns, wfID, r.runID).GetConfirmedClusters(), "mark extended with C (members from the active's own view)")
	exists, _, _ := s.runOnCluster(ctx, 2, nsID, wfID, r.runID)
	s.True(exists, "C confirmed the close (pulled it) before the mark was extended")
	s.EventuallyWithT(func(t *assert.CollectT) {
		for i := 1; i < 3; i++ {
			require.Equal(t, abc, s.closeBarrier(ctx, i, ns, wfID, r.runID).GetConfirmedClusters(), "cluster %d", i)
		}
	}, time.Minute, 200*time.Millisecond, "the passives' confirmed_clusters converge to the active's (the mark is a replicated transition)")

	// A hint is never answered OK.
	resp, err := s.clusters[0].AdminClient().EnsureReplicated(ctx, &adminservice.EnsureReplicatedRequest{
		NamespaceId: nsID, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID},
		ArchetypeId: uint32(chasm.WorkflowArchetypeID), VersionedTransition: closeVT,
		RequesterCluster: s.clusters[1].ClusterName(), Remark: true,
	})
	s.Require().NoError(err)
	s.NotEqual(enumsspb.ENSURE_REPLICATED_RESULT_OK, resp.GetResult())
	s.Contains(resp.GetMessage(), "remark:")
}

// TestMember_MacroLatency is the in-process macro benchmark of docs/perf-report.md (opt-in:
// SYNCREPL_MACRO=1). Closed loop, 16 concurrent clients, sync starts (FAIL, 5s) vs plain starts, on a
// 2-member and a 3-member namespace. Logs "MACRO <label> n p50 p95 p99 throughput".
func (s *SyncReplicationMembershipSuite) TestMember_MacroLatency() {
	if os.Getenv("SYNCREPL_MACRO") == "" {
		s.T().Skip("opt-in: SYNCREPL_MACRO=1")
	}
	ctx, cancel := context.WithTimeout(s.T().Context(), 10*time.Minute)
	defer cancel()
	const conc, perClient = 16, 25
	run := func(label, ns, mode string) {
		tq := s.newTQ()
		var mu sync.Mutex
		var lat []time.Duration
		var failures int
		start := time.Now()
		var wg sync.WaitGroup
		for c := range conc {
			wg.Go(func() {
				for i := range perClient {
					id := fmt.Sprintf("macro-%s-%d-%d-%s", label, c, i, uuid.NewString()[:8])
					t0 := time.Now()
					var err error
					if mode == "none" {
						_, err = s.clusters[0].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
							Namespace: ns, WorkflowId: id, WorkflowType: &commonpb.WorkflowType{Name: "macro"}, TaskQueue: tq,
							RequestId: uuid.NewString(), WorkflowRunTimeout: durationpb.New(time.Hour), Identity: "macro",
						})
					} else {
						r := s.syncStart(ctx, 0, ns, id, uuid.NewString(), tq, mode, 5000)
						err = r.err
						if err == nil && r.status != commonsr.StatusConfirmed {
							err = fmt.Errorf("status %q", r.status)
						}
					}
					d := time.Since(t0)
					mu.Lock()
					if err != nil {
						failures++
					} else {
						lat = append(lat, d)
					}
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		elapsed := time.Since(start)
		slices.Sort(lat)
		pct := func(p float64) time.Duration {
			if len(lat) == 0 {
				return 0
			}
			return lat[min(len(lat)-1, int(float64(len(lat))*p))]
		}
		s.T().Logf("MACRO %s n=%d fail=%d p50=%v p95=%v p99=%v thr=%.1f/s", label, len(lat), failures,
			pct(0.50).Round(100*time.Microsecond), pct(0.95).Round(100*time.Microsecond), pct(0.99).Round(100*time.Microsecond),
			float64(len(lat))/elapsed.Seconds())
	}
	ns2 := s.createNamespace(true, s.clusters[:2])
	ns3 := s.createGlobalNamespace()
	run("warmup", ns2, "fail")
	for range 2 {
		run("2m-async", ns2, "none")
		run("2m-sync", ns2, "fail")
		run("3m-async", ns3, "none")
		run("3m-sync", ns3, "fail")
	}
}

// F-HO-6: a replicated run's close is held under {A,B} (B down); B is then REMOVED, leaving a single
// member. Within a bound every reader must see the close: the close long-poll returns, Describe works,
// and visibility shows Closed (the sole member's verdict releases; nothing stays masked).
func (s *SyncReplicationMembershipSuite) TestMember_SoleMemberReleasesHeldClose() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createNamespace(true, s.clusters[:2]) // {A, B}, active A
	nsID := s.nsID(ctx, ns)
	tq := s.newTQ()
	wfID := "member-sole-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status)

	upB := s.passiveDown(1, nsID, false)
	defer upB()
	s.blockReplicationForWorkflow(1, wfID)
	wft := s.pollWFTEventually(ctx, 0, ns, tq, 30*time.Second)
	_, err := s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: wft.GetTaskToken(), Identity: "sync-replication-test", Commands: []*commandpb.Command{completeWorkflowCommand()},
	})
	s.Require().NoError(err)
	closeEvent := func(wait time.Duration) bool {
		pctx, pcancel := context.WithTimeout(ctx, wait)
		defer pcancel()
		resp, err := s.clusters[0].FrontendClient().GetWorkflowExecutionHistory(pctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID},
			WaitNewEvent: true, HistoryEventFilterType: enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT,
		})
		return err == nil && len(resp.GetHistory().GetEvents()) > 0
	}
	s.False(closeEvent(3*time.Second), "precondition: the close is held (B cannot confirm)")

	s.updateNamespaceClusters(ns, 0, s.clusters[:1]) // B removed: {A}
	started := time.Now()
	s.EventuallyWithT(func(t *assert.CollectT) {
		require.True(t, closeEvent(5*time.Second), "the close long-poll returns")
	}, 2*time.Minute, time.Second)
	s.EventuallyWithT(func(t *assert.CollectT) {
		d, err := s.clusters[0].FrontendClient().DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID},
		})
		require.NoError(t, err, "Describe works")
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, d.GetWorkflowExecutionInfo().GetStatus())
		l, err := s.clusters[0].FrontendClient().ListWorkflowExecutions(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Namespace: ns, Query: "WorkflowId = '" + wfID + "' AND ExecutionStatus = 'Completed'",
		})
		require.NoError(t, err)
		require.Len(t, l.GetExecutions(), 1, "visibility shows Closed")
	}, 3*time.Minute, time.Second)
	s.T().Logf("sole-member release: every reader saw the close %v after the member list shrank", time.Since(started))
}

// PERF-Q4a: a replicated FAIL activity with FailDispatchAfter is failed with ReplicationUnavailable
// within ~1s of the deadline while the passive is partitioned (workflow started before the partition),
// not one queue backoff later (the held task is rescheduled at its own deadline).
func (s *SyncReplicationMembershipSuite) TestMember_FailDispatchAfterFiresOnTime() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createNamespace(true, s.clusters[:2]) // {A, B}
	nsID := s.nsID(ctx, ns)
	tq := s.newTQ()
	wfID := "member-faildispatch-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status)
	wft := s.pollWFTEventually(ctx, 0, ns, tq, 30*time.Second)

	// Partition the passive, then schedule the activity (FailDispatchAfter 16s: the ErrTaskRetry backoff
	// alone would retry at ~14s and ~24s, i.e. fail ~8s late).
	upB := s.passiveDown(1, nsID, false)
	defer upB()
	s.blockReplicationForWorkflow(1, wfID)
	const failAfter = 16 * time.Second
	s.respondWFT(ctx, 0, wft, syncActivityCommandFailAfter("act-fda", tq, 2000, failAfter.Milliseconds()))

	exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID}
	var scheduled, failed time.Time
	s.EventuallyWithT(func(t *assert.CollectT) {
		scheduled, failed = time.Time{}, time.Time{}
		for _, e := range s.getWorkflowHistory(ctx, t, 0, ns, exec) {
			switch e.GetEventType() {
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
				scheduled = e.GetEventTime().AsTime()
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
				failed = e.GetEventTime().AsTime()
				require.Equal(t, commonsr.ActivityUnavailableFailureType,
					e.GetActivityTaskFailedEventAttributes().GetFailure().GetApplicationFailureInfo().GetType())
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
				require.FailNow(t, "a FAIL activity must never be dispatched unconfirmed")
			}
		}
		require.False(t, failed.IsZero(), "the activity is failed at its FailDispatchAfter deadline")
	}, time.Minute, 250*time.Millisecond)
	late := failed.Sub(scheduled) - failAfter
	s.T().Logf("FailDispatchAfter=%v: failed %v after scheduling (%v late)", failAfter, failed.Sub(scheduled), late)
	s.GreaterOrEqual(late, time.Duration(0), "never before the deadline")
	s.Less(late, 1500*time.Millisecond, "within ~1s of the deadline")
	s.Nil(s.pollAT(ctx, 0, ns, tq, time.Second), "never dispatched")
}
