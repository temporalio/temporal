package xdc

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/testhooks"
	"google.golang.org/protobuf/types/known/durationpb"
)

// TestRedeliveredFirstSyncTaskDoesNotReapplySignals: a first SyncVersionedTransition task (which carries
// the run's history from event 1) is applied, its ack is lost, and it is delivered again after the
// receiving cluster became active and reset the run. The run already exists there as a non-current
// run, and the current (reset) run shares its prefix. Applying the task again must not reapply the old
// run's signal onto the current run.
func (s *FunctionalClustersTestSuite) TestRedeliveredFirstSyncTaskDoesNotReapplySignals() {
	if !s.enableTransitionHistory {
		s.T().Skip("requires state-based replication")
	}
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	queue := &taskqueuepb.TaskQueue{Name: "redelivered-first-sync-" + uuid.NewString()}
	workflowID := queue.Name

	// On the passive cluster, apply the run's first-sync task, then hold it (as if its ack were lost)
	// until the test redelivers it.
	redeliver := make(chan struct{})
	redelivered := make(chan error, 1)
	var once sync.Once
	s.clusters[1].InjectHook(s.T(), testhooks.NewHook(testhooks.HistoryReplicationTaskInterceptor,
		func(task *replicationspb.ReplicationTask, execute func() error) error {
			if workflowIDFromReplicationTask(task) != workflowID ||
				!task.GetSyncVersionedTransitionTaskAttributes().GetVersionedTransitionArtifact().GetIsFirstSync() {
				return execute()
			}
			first := false
			once.Do(func() { first = true })
			if !first {
				return execute()
			}
			if err := execute(); err != nil {
				return err
			}
			select {
			case <-redeliver:
			case <-ctx.Done():
				return ctx.Err()
			}
			err := execute()
			redelivered <- err
			return err
		}), testhooks.GlobalScope)

	// The signal is in the run's first batch, so the first-sync task carries it.
	start, err := s.clusters[0].FrontendClient().SignalWithStartWorkflowExecution(ctx, &workflowservice.SignalWithStartWorkflowExecutionRequest{
		Namespace:           ns.Name,
		WorkflowId:          workflowID,
		WorkflowType:        &commonpb.WorkflowType{Name: "redelivered-first-sync"},
		TaskQueue:           queue,
		WorkflowRunTimeout:  durationpb.New(time.Minute),
		WorkflowTaskTimeout: durationpb.New(time.Minute),
		SignalName:          "signal",
		RequestId:           uuid.NewString(),
	})
	s.Require().NoError(err)
	original := &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: start.GetRunId()}
	await.Require(ctx, s.T(), func(t *await.T) {
		history := s.getWorkflowHistory(t.Context(), t.AssertionT(), 1, ns.Name, original)
		require.Equal(t, 1, countSignals(history, "signal"))
	}, replicationAwait)

	// The passive cluster becomes active and resets the run. The reset run is current and carries the
	// signal once, in the prefix it shares with the original run.
	s.failoverToNewActiveCluster(ctx, ns.Name)
	task := s.pollBufferedEventsWorkflowTask(ctx, 1, ns.Name, queue)
	s.Require().Equal(original.RunId, task.GetWorkflowExecution().GetRunId())
	_, err = s.clusters[1].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: task.TaskToken,
		Identity:  "redelivered-first-sync-test",
	})
	s.Require().NoError(err)
	resetResponse, err := s.clusters[1].FrontendClient().ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace:                 ns.Name,
		WorkflowExecution:         original,
		Reason:                    "redelivered-first-sync-test",
		WorkflowTaskFinishEventId: task.GetStartedEventId() + 1,
		RequestId:                 uuid.NewString(),
	})
	s.Require().NoError(err)
	reset := &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: resetResponse.GetRunId()}
	s.Require().Equal(1, countSignals(s.getWorkflowHistory(ctx, s.T(), 1, ns.Name, reset), "signal"))

	// The original run's first-sync task is delivered again.
	close(redeliver)
	select {
	case err = <-redelivered:
	case <-ctx.Done():
		s.FailNow("timed out waiting for the redelivered task")
	}
	var alreadyExists *serviceerror.AlreadyExists
	s.True(err == nil || errors.As(err, &alreadyExists), "redelivered task: %v", err)

	s.Equal(1, countSignals(s.getWorkflowHistory(ctx, s.T(), 1, ns.Name, reset), "signal"),
		"the signal is delivered once to the current run")
	describe, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: ns.Name,
		Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID},
	})
	s.Require().NoError(err)
	s.Equal(reset.RunId, describe.GetWorkflowExecutionInfo().GetExecution().GetRunId(), "the reset run stays current")
}

func countSignals(history []*historypb.HistoryEvent, signalName string) int {
	count := 0
	for _, event := range history {
		if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED &&
			event.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() == signalName {
			count++
		}
	}
	return count
}
