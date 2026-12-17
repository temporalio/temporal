package xdc

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/testing/await"
	"google.golang.org/protobuf/types/known/durationpb"
)

// TestHandoverWatermarkCoversInFlightWrite reproduces (or refutes) the "wmAfterInflight" race:
//
//  1. a write (signal) passes the handover check and gets its task IDs under the shard lock, then
//     pauses after the lock is released and BEFORE persistence (failpoint);
//  2. handover is registered: the shard records MaxReplicationTaskID = exclusive reader high
//     watermark - 1, which is min(in-flight task key, next task key) - 1;
//  3. the write is released and persists.
//
// It reports whether the recorded watermark covers the write's replication task, and whether the
// target has the write at the point of no return (remote ack >= recorded watermark).
func (s *SyncReplicationTestSuite) TestHandoverWatermarkCoversInFlightWrite() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "handover-wm-" + uuid.NewString()
	start, err := s.clusters[0].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns.Name, WorkflowId: wfID, WorkflowType: &commonpb.WorkflowType{Name: "handover-wm"},
		TaskQueue: tq, RequestId: uuid.NewString(), WorkflowRunTimeout: durationpb.New(5 * time.Minute),
	})
	s.Require().NoError(err)
	exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: start.GetRunId()}
	await.Require(ctx, s.T(), func(t *await.T) {
		exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, start.GetRunId())
		require.True(t, exists, "baseline replicated")
	}, replicationAwait)

	// 1. Pause the signal's write after its task keys are assigned and the shard lock is released.
	fp := injectFP(s, 0, ns.ID, faultinjection.FailpointWrapper(config.ExecutionStoreName, "UpdateWorkflowExecution").Before())
	blocked := fp.Block()
	var signalErr error
	var wg sync.WaitGroup
	wg.Go(func() {
		_, signalErr = s.clusters[0].FrontendClient().SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
			Namespace: ns.Name, WorkflowExecution: exec, SignalName: "in-flight", RequestId: uuid.NewString(),
		})
	})
	s.Require().NoError(blocked(ctx), "the signal's write is in flight (keys assigned, not persisted)")
	maxBefore := s.maxReplicationTaskID(ctx)

	// From now on the target cannot receive this workflow's replication through the stream: the
	// PONR check below must not be satisfied "by luck" of a fast stream.
	s.blockReplicationForWorkflow(1, wfID)

	// 2. Register handover on the source.
	_, err = s.clusters[0].FrontendClient().UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{
		Namespace:         ns.Name,
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{State: enumspb.REPLICATION_STATE_HANDOVER},
	})
	s.Require().NoError(err)
	var watermark int64
	await.Require(ctx, s.T(), func(t *await.T) {
		w, ok := s.handoverWatermark(ctx, ns.Name, ns.ID)
		require.True(t, ok, "handover registered on the source shard")
		watermark = w
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(200*time.Millisecond)))

	// 3. Release the write.
	fp.Disable()
	wg.Wait()
	s.Require().NoError(signalErr, "the in-flight write completes (it passed the handover check before registration)")
	maxAfter := s.maxReplicationTaskID(ctx)

	covered := watermark >= maxAfter
	s.T().Logf("HANDOVER WATERMARK REPRO: in-flight write's replication task in (%d, %d]; recorded handover watermark=%d; covered=%v",
		maxBefore, maxAfter, watermark, covered)

	// PONR: the failover flow completes once the target acked >= the recorded watermark.
	ponrReached := false
	await.Require(ctx, s.T(), func(t *await.T) {
		ponrReached = s.remoteAckedAtLeast(ctx, s.clusters[1].ClusterName(), watermark)
		require.True(t, ponrReached || covered, "PONR (ack >= watermark) without the write")
	}, await.Options(await.Timeout(30*time.Second), await.PollFixed(500*time.Millisecond)))
	targetHasWrite := false
	for _, e := range s.getWorkflowHistory(ctx, s.T(), 1, ns.Name, exec) {
		if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
			targetHasWrite = true
		}
	}
	s.T().Logf("HANDOVER WATERMARK REPRO: PONR reached=%v while target has the in-flight write=%v", ponrReached, targetHasWrite)

	// The safety property: PONR must imply the target has every write acknowledged to a client.
	s.True(covered, "the recorded handover watermark must cover a write that was in flight at registration")
	s.False(ponrReached && !targetHasWrite, "PONR reached while the target lacks an acknowledged write")
}

func (s *SyncReplicationTestSuite) maxReplicationTaskID(ctx context.Context) int64 {
	resp, err := s.clusters[0].HistoryClient().GetReplicationStatus(ctx, &historyservice.GetReplicationStatusRequest{})
	s.Require().NoError(err)
	var m int64
	for _, sh := range resp.GetShards() {
		m = max(m, sh.GetMaxReplicationTaskId())
	}
	return m
}

func (s *SyncReplicationTestSuite) handoverWatermark(ctx context.Context, nsName, nsID string) (int64, bool) {
	resp, err := s.clusters[0].HistoryClient().GetReplicationStatus(ctx, &historyservice.GetReplicationStatusRequest{})
	s.Require().NoError(err)
	for _, sh := range resp.GetShards() {
		for name, info := range sh.GetHandoverNamespaces() {
			if name == nsID || name == nsName {
				return info.GetHandoverReplicationTaskId(), true
			}
		}
	}
	return 0, false
}

func (s *SyncReplicationTestSuite) remoteAckedAtLeast(ctx context.Context, remote string, id int64) bool {
	resp, err := s.clusters[0].HistoryClient().GetReplicationStatus(ctx, &historyservice.GetReplicationStatusRequest{
		RemoteClusters: []string{remote},
	})
	s.Require().NoError(err)
	for _, sh := range resp.GetShards() {
		if sh.GetRemoteClusters()[remote].GetAckedTaskId() < id {
			return false
		}
	}
	return true
}
