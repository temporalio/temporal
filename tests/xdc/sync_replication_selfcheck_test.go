package xdc

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/service/history/syncreplication"
	"google.golang.org/protobuf/types/known/durationpb"
)

// TLA selfCheck: the passive's OK alone is not enough to reply CONFIRMED. Between the passive's OK and
// the reply (failpoint after OK), the requester A loses its own run X: X is terminated and a new run Z
// of the same workflow id becomes current on A. A must reply ReplicationUnconfirmed, not CONFIRMED.
func (s *SyncReplicationTestSuite) TestSelfCheckRequesterLostItsRunBeforeReply() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "selfcheck-" + uuid.NewString()
	fp := injectFP(s, 0, ns.ID, syncreplication.ActiveAfterOKBeforeCache)
	blocked := fp.Block()

	var res syncStartResult
	var wg sync.WaitGroup
	wg.Go(func() { res = s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 60_000) })
	s.Require().NoError(blocked(ctx), "the passive confirmed X; A is between the OK and its reply")
	x := s.currentRun(ctx, 0, ns.Name, wfID)
	s.Require().NotEmpty(x)

	_, err := s.clusters[0].FrontendClient().TerminateWorkflowExecution(ctx, &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace: ns.Name, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: x}, Reason: "replaced",
	})
	s.Require().NoError(err)
	z, err := s.clusters[0].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns.Name, WorkflowId: wfID, WorkflowType: &commonpb.WorkflowType{Name: "sync-replication-xdc"},
		TaskQueue: tq, RequestId: uuid.NewString(), WorkflowRunTimeout: durationpb.New(5 * time.Minute),
	})
	s.Require().NoError(err)
	s.Require().NotEqual(x, z.GetRunId())

	fp.Disable()
	wg.Wait()
	s.Require().Error(res.err, "A's own state no longer holds X as its current run: never CONFIRMED")
	s.True(commonsr.IsUnconfirmedError(res.err), "%v", res.err)
	s.Contains(res.err.Error(), "no longer current")
}
