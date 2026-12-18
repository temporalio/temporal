package history

import (
	"context"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/syncreplication"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/workflow"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
)

// dispatchVersionCheck (TLA): a replicated child's start-child task whose barrier the gate releases
// must not start the child on a cluster whose namespace view is behind the parent's last write
// (stale ex-active holding the new active's transition). The parent here was last written at a
// failover version above this cluster's view; the barrier is released (async) so only the version
// check can stop the effect: no StartWorkflowExecution, an expected retry instead.
func (s *transferQueueActiveTaskExecutorSuite) TestProcessStartChildExecution_SyncReplicatedStaleVersionNotStarted() {
	s.mockShard.GetConfig().EnableSyncReplication = func(string) bool { return true }
	execution := &commonpb.WorkflowExecution{WorkflowId: "sync-parent", RunId: uuid.NewString()}
	newerVersion := s.version + 10 // written by the cluster that is now really active
	// (Only used to build the fixture as an active write; the check under test reads the namespace view.)
	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, newerVersion).Return(cluster.TestCurrentClusterName).AnyTimes()
	mutableState := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, newerVersion, execution.GetWorkflowId(), execution.GetRunId())
	_, err := mutableState.AddWorkflowExecutionStartedEvent(execution, &historyservice.StartWorkflowExecutionRequest{
		Attempt: 1, NamespaceId: s.namespaceID.String(),
		StartRequest: &workflowservice.StartWorkflowExecutionRequest{
			WorkflowId: execution.WorkflowId, WorkflowType: &commonpb.WorkflowType{Name: "t"},
			TaskQueue:                &taskqueuepb.TaskQueue{Name: "tq"},
			WorkflowExecutionTimeout: durationpb.New(2 * time.Second), WorkflowTaskTimeout: durationpb.New(time.Second),
		},
	})
	s.NoError(err)
	wt := addWorkflowTaskScheduledEvent(mutableState)
	event := addWorkflowTaskStartedEvent(mutableState, wt.ScheduledEventID, "tq", uuid.NewString())
	wt.StartedEventID = event.GetEventId()
	event = addWorkflowTaskCompletedEvent(&s.Suite, mutableState, wt.ScheduledEventID, wt.StartedEventID, "id")
	event, _ = addStartChildWorkflowExecutionInitiatedEvent(mutableState, event.GetEventId(), s.childNamespace, s.childNamespaceID,
		"sync-child", "child-type", "child-tq", nil, time.Second, time.Second, time.Second, enumspb.PARENT_CLOSE_POLICY_TERMINATE)
	b := syncreplication.AddBarrier(mutableState, syncreplication.ChildDispatchKey(event.GetEventId()), syncreplication.Spec{Timeout: time.Second, OriginCluster: "other"}, time.Now())
	b.AsyncReleased = true // the gate itself releases: only dispatchVersionCheck can hold the effect

	transferTask := &tasks.StartChildExecutionTask{
		WorkflowKey:      definition.NewWorkflowKey(s.namespaceID.String(), execution.GetWorkflowId(), execution.GetRunId()),
		Version:          newerVersion,
		TaskID:           s.mustGenerateTaskID(),
		InitiatedEventID: event.GetEventId(),
	}
	persistenceMutableState := s.createPersistenceMutableState(mutableState, event.GetEventId(), event.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: persistenceMutableState}, nil)
	s.mockHistoryClient.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).Times(0)
	s.mockHistoryClient.EXPECT().ScheduleWorkflowTask(gomock.Any(), gomock.Any()).Times(0)

	resp := s.transferQueueActiveTaskExecutor.Execute(context.Background(), s.newTaskExecutable(transferTask))
	s.ErrorIs(resp.ExecutionErr, consts.ErrTaskRetry, "stale view: the child is not started here")
}
