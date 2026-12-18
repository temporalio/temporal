package xdc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	commonsr "go.temporal.io/server/common/syncreplication"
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
