package xdc

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/server/api/adminservice/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/worker/migration"
	"google.golang.org/protobuf/types/known/durationpb"
)

// TestGracefulHandover_NoWriteOnOldActive checks that a workflow task started on the old active cluster
// before a graceful handover does not make the old active write after the handover. Today the first
// mutable state load on the old active runs startTransactionHandleWorkflowTaskFailover case 1
// ("active -> passive"), which fails the started task, schedules a new one at the old failover version,
// and persists it as active. The new active resolves the conflict, leaving the write on a losing branch.
func (s *FunctionalClustersTestSuite) TestGracefulHandover_NoWriteOnOldActive() {
	for _, tc := range []struct {
		name      string
		transient bool
	}{
		{name: "StartedWorkflowTask"},
		{name: "TransientWorkflowTask", transient: true},
	} {
		s.Run(tc.name, func() { s.gracefulHandoverNoWriteOnOldActive(tc.transient) })
	}
}

func (s *FunctionalClustersTestSuite) gracefulHandoverNoWriteOnOldActive(transient bool) {
	const wftTimeout = 5 * time.Second
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()

	ns := s.createGlobalNamespace()
	oldActive, newActive := s.clusters[0], s.clusters[1]
	oldVersion := s.namespaceFailoverVersion(ctx, 0, ns)

	queue := &taskqueuepb.TaskQueue{Name: "handover-stray-" + uuid.NewString(), Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	start, err := oldActive.FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           ns,
		WorkflowId:          queue.Name,
		WorkflowType:        &commonpb.WorkflowType{Name: "handover-stray-type"},
		TaskQueue:           queue,
		WorkflowRunTimeout:  durationpb.New(5 * time.Minute),
		WorkflowTaskTimeout: durationpb.New(wftTimeout),
		Identity:            "worker",
	})
	s.NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: queue.Name, RunId: start.RunId}

	poll := func() *workflowservice.PollWorkflowTaskQueueResponse {
		resp, err := oldActive.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: ns, TaskQueue: queue, Identity: "worker",
		})
		s.NoError(err)
		s.NotEmpty(resp.GetTaskToken())
		return resp
	}
	task := poll()
	if transient {
		// Fail once so the next attempt is a transient task, like a continuously failing workflow.
		_, err = oldActive.FrontendClient().RespondWorkflowTaskFailed(ctx, &workflowservice.RespondWorkflowTaskFailedRequest{
			Namespace: ns, TaskToken: task.TaskToken, Identity: "worker",
			Cause: enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
		})
		s.NoError(err)
		task = poll()
		s.Equal(int32(2), task.GetAttempt())
	}
	// Hold the task: it stays started on the old active across the handover, as when a worker is
	// mid-task or a failing attempt is waiting out its timeout.
	preHandoverLastEventID := s.lastEventID(ctx, 0, ns, execution)

	s.gracefulHandover(ctx, ns, newActive.ClusterName())

	// Do not touch the old active. The worker moves to the new active, which writes at its own version;
	// replicating that write is what loads the workflow on the old active (a timer firing would too).
	// The new active reschedules the held task once it loads the workflow, at the latest when the task times out.
	await.Require(ctx, s.T(), func(t *await.T) {
		newTask, err := newActive.FrontendClient().PollWorkflowTaskQueue(t.Context(), &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: ns, TaskQueue: queue, Identity: "worker",
		})
		require.NoError(t, err)
		require.NotEmpty(t, newTask.GetTaskToken())
	}, await.Timeout(time.Minute))
	newVersion := s.namespaceFailoverVersion(ctx, 1, ns)
	await.Require(ctx, s.T(), func(t *await.T) {
		resp, err := newActive.FrontendClient().GetWorkflowExecutionHistory(t.Context(), &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: ns, Execution: execution,
		})
		require.NoError(t, err)
		events := resp.GetHistory().GetEvents()
		last := events[len(events)-1]
		require.Greater(t, last.GetEventId(), preHandoverLastEventID)
		require.Equal(t, newVersion, last.GetVersion())
	}, replicationAwait)

	// Let the clusters converge before inspecting both sides.
	s.waitForClusterSynced()
	for i := range s.clusters {
		histories := s.versionHistories(ctx, i, ns, execution)
		var stray []string
		for idx, h := range histories.GetHistories() {
			prevEventID := int64(0)
			for _, item := range h.GetItems() {
				if item.GetVersion() == oldVersion && item.GetEventId() > preHandoverLastEventID {
					stray = append(stray, fmt.Sprintf("history[%d] (current=%v) events %d..%d@%d",
						idx, int32(idx) == histories.GetCurrentVersionHistoryIndex(),
						max(prevEventID+1, preHandoverLastEventID+1), item.GetEventId(), item.GetVersion()))
				}
				prevEventID = item.GetEventId()
			}
		}
		s.Emptyf(stray, "cluster %s: old active wrote events at version %d after graceful handover "+
			"(last event before handover %d); version histories: %v",
			s.clusters[i].ClusterName(), oldVersion, preHandoverLastEventID, formatVersionHistories(histories))
		s.Lenf(histories.GetHistories(), 1, "cluster %s: unexpected extra branches: %v",
			s.clusters[i].ClusterName(), formatVersionHistories(histories))
	}
}

// gracefulHandover runs the namespace-handover system workflow, the same path Cloud uses.
func (s *FunctionalClustersTestSuite) gracefulHandover(ctx context.Context, ns, targetCluster string) {
	s.waitForClusterSynced()
	sysClient, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[0].Host().FrontendGRPCAddress(),
		Namespace: primitives.SystemLocalNamespace,
	})
	s.NoError(err)
	defer sysClient.Close()
	run, err := sysClient.ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
		ID:                 "namespace-handover-" + uuid.NewString(),
		TaskQueue:          primitives.DefaultWorkerTaskQueue,
		WorkflowRunTimeout: 60 * time.Second,
	}, "namespace-handover", migration.NamespaceHandoverParams{
		Namespace:              ns,
		RemoteCluster:          targetCluster,
		AllowedLaggingSeconds:  10,
		HandoverTimeoutSeconds: 10,
	})
	s.NoError(err)
	s.NoError(run.Get(ctx, nil))
	await.Require(ctx, s.T(), func(t *await.T) {
		for _, c := range s.clusters {
			resp := s.describeNamespace(t, c, ns, true)
			require.Equal(t, targetCluster, resp.GetReplicationConfig().GetActiveClusterName())
		}
	}, replicationAwait)
}

func (s *FunctionalClustersTestSuite) namespaceFailoverVersion(ctx context.Context, cluster int, ns string) int64 {
	resp, err := s.clusters[cluster].FrontendClient().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns})
	s.NoError(err)
	return resp.GetFailoverVersion()
}

func (s *FunctionalClustersTestSuite) describeDBMutableState(
	ctx context.Context, cluster int, ns string, execution *commonpb.WorkflowExecution,
) *adminservice.DescribeMutableStateResponse {
	resp, err := s.clusters[cluster].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns, Execution: execution, Archetype: chasm.WorkflowArchetype,
	})
	s.NoError(err)
	return resp
}

func (s *FunctionalClustersTestSuite) lastEventID(ctx context.Context, cluster int, ns string, execution *commonpb.WorkflowExecution) int64 {
	return s.describeDBMutableState(ctx, cluster, ns, execution).GetDatabaseMutableState().GetNextEventId() - 1
}

func (s *FunctionalClustersTestSuite) versionHistories(
	ctx context.Context, cluster int, ns string, execution *commonpb.WorkflowExecution,
) *historyspb.VersionHistories {
	return s.describeDBMutableState(ctx, cluster, ns, execution).GetDatabaseMutableState().GetExecutionInfo().GetVersionHistories()
}

func formatVersionHistories(histories *historyspb.VersionHistories) string {
	if histories == nil {
		return "<nil>"
	}
	var b strings.Builder
	for idx, h := range histories.GetHistories() {
		if idx > 0 {
			b.WriteString(" | ")
		}
		if int32(idx) == histories.GetCurrentVersionHistoryIndex() {
			b.WriteString("*")
		}
		for i, item := range h.GetItems() {
			if i > 0 {
				b.WriteString(",")
			}
			fmt.Fprintf(&b, "{%d@%d}", item.GetEventId(), item.GetVersion())
		}
	}
	return b.String()
}
