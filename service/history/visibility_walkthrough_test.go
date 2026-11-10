package history

// Visibility walkthrough (history half): meant to be stepped through in a debugger.
//
//   UpsertWorkflowSearchAttributes command (already unaliased to "Keyword07")
//     -> MutableStateImpl.AddUpsertWorkflowSearchAttributesEvent      (history event + executionInfo.SearchAttributes)
//     -> TaskGeneratorImpl.GenerateUpsertVisibilityTask                (UpsertExecutionVisibilityTask in the visibility queue)
//     -> visibilityQueueTaskExecutor.Execute -> processUpsertExecution (reloads mutable state, builds the request)
//     -> VisibilityManager.UpsertWorkflowExecution                     (captured here; the ES half is in
//                                                                       saas-temporal/visibility/elasticsearch/walkthrough_test.go)
//
// Run:  go test ./service/history/ -run TestVisibilityQueueTaskExecutorSuite/TestWalkthrough -v
//
// Under a debugger, build with -tags TEMPORAL_DEBUG. processUpsertExecution gives the task a 3s context
// (taskTimeout * debug.TimeoutMultiplier); if you pause past it before the workflow lock is taken,
// cache.lockWorkflowExecution fails with RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW. The tag makes it 300s.

import (
	"context"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/workflow"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
)

func (s *visibilityQueueTaskExecutorSuite) TestWalkthrough_UpsertCommandToVisibilityRequest() {
	execution := &commonpb.WorkflowExecution{WorkflowId: "order-12345", RunId: uuid.NewString()}
	taskQueueName := "orders-tq"

	// --- Workflow is running: started + one workflow task completed --------------------------------
	ms := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := ms.AddWorkflowExecutionStartedEvent(execution, &historyservice.StartWorkflowExecutionRequest{
		Attempt:     1,
		NamespaceId: s.namespaceID.String(),
		StartRequest: &workflowservice.StartWorkflowExecutionRequest{
			WorkflowType:        &commonpb.WorkflowType{Name: "OrderWorkflow"},
			TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueueName},
			WorkflowRunTimeout:  durationpb.New(time.Hour),
			WorkflowTaskTimeout: durationpb.New(10 * time.Second),
			SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
				"Keyword01": sadefs.MustEncodeValue("us-east", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
			}},
		},
	})
	s.NoError(err)
	wt := addWorkflowTaskScheduledEvent(ms)
	started := addWorkflowTaskStartedEvent(ms, wt.ScheduledEventID, taskQueueName, "worker")
	completed := addWorkflowTaskCompletedEvent(&s.Suite, ms, wt.ScheduledEventID, started.GetEventId(), "worker")
	ms.PopTasks() // discard start-time tasks so only the upsert's tasks remain

	// --- 1. The command, as handleCommandUpsertWorkflowSearchAttributes passes it on after UnaliasFields ---
	cmd := &commandpb.UpsertWorkflowSearchAttributesCommandAttributes{
		SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
			"Keyword07": sadefs.MustEncodeValue("gold", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
			"Int03":     sadefs.MustEncodeValue(int64(42), enumspb.INDEXED_VALUE_TYPE_INT),
		}},
	}

	// --- 2. Mutable state: history event + merged search attributes + visibility task ---------------
	event, err := ms.AddUpsertWorkflowSearchAttributesEvent(completed.GetEventId(), cmd)
	s.NoError(err)
	s.Equal(enumspb.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES, event.GetEventType())

	merged := ms.GetExecutionInfo().GetSearchAttributes()
	s.Contains(merged, "Keyword01", "upsert merges into existing SAs (start-time value kept)")
	s.Contains(merged, "Keyword07")
	s.Contains(merged, "Int03")

	generated := ms.PopTasks()[tasks.CategoryVisibility]
	s.Len(generated, 1)
	visTask, ok := generated[0].(*tasks.UpsertExecutionVisibilityTask)
	s.True(ok, "got %T", generated[0])
	// TaskID is normally assigned by the shard when the transaction is persisted.
	visTask.TaskID = 4242

	// --- 3. Visibility queue executes the task --------------------------------------------------------
	persisted := s.createPersistenceMutableState(ms, event.GetEventId(), event.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: persisted}, nil)

	var captured *manager.UpsertWorkflowExecutionRequest
	s.mockVisibilityMgr.EXPECT().UpsertWorkflowExecution(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, req *manager.UpsertWorkflowExecutionRequest) error {
			captured = req // <- breakpoint: this is what goes to VisibilityManager -> store -> ES/SQL
			return nil
		})

	resp := s.visibilityQueueTaskExecutor.Execute(context.Background(), s.newTaskExecutable(visTask))
	s.NoError(resp.ExecutionErr)

	// --- 4. The request the store turns into a document -----------------------------------------------
	s.NotNil(captured)
	s.Equal(execution.GetWorkflowId(), captured.Execution.GetWorkflowId())
	s.Equal(execution.GetRunId(), captured.Execution.GetRunId())
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, captured.Status)
	s.Equal(int64(4242), captured.TaskID, "becomes the ES external version and VisibilityTaskKey")
	s.Equal(taskQueueName, captured.TaskQueue)
	fields := captured.SearchAttributes.GetIndexedFields()
	s.Len(fields, 4, "the WHOLE current SA set is sent, not just the delta")
	// Built-in system SA maintained by the server on workflow task completion (worker versioning).
	s.Contains(fields, sadefs.BuildIds)
	s.Contains(fields, "Keyword01")
	s.Contains(fields, "Keyword07")
	s.Contains(fields, "Int03")
}

// Removing a value: the SDK upserts an empty payload; mutable state drops the key and the next
// visibility document simply omits the field.
func (s *visibilityQueueTaskExecutorSuite) TestWalkthrough_UpsertUnsetsValue() {
	execution := &commonpb.WorkflowExecution{WorkflowId: "order-unset", RunId: uuid.NewString()}
	ms := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.GetWorkflowId(), execution.GetRunId())
	_, err := ms.AddWorkflowExecutionStartedEvent(execution, &historyservice.StartWorkflowExecutionRequest{
		Attempt:     1,
		NamespaceId: s.namespaceID.String(),
		StartRequest: &workflowservice.StartWorkflowExecutionRequest{
			WorkflowType:        &commonpb.WorkflowType{Name: "OrderWorkflow"},
			TaskQueue:           &taskqueuepb.TaskQueue{Name: "orders-tq"},
			WorkflowTaskTimeout: durationpb.New(10 * time.Second),
			SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
				"Keyword07": sadefs.MustEncodeValue("gold", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
			}},
		},
	})
	s.NoError(err)
	wt := addWorkflowTaskScheduledEvent(ms)
	started := addWorkflowTaskStartedEvent(ms, wt.ScheduledEventID, "orders-tq", "worker")
	completed := addWorkflowTaskCompletedEvent(&s.Suite, ms, wt.ScheduledEventID, started.GetEventId(), "worker")

	nilPayload, err := sadefs.EncodeValue(nil, enumspb.INDEXED_VALUE_TYPE_KEYWORD)
	s.NoError(err)
	_, err = ms.AddUpsertWorkflowSearchAttributesEvent(completed.GetEventId(), &commandpb.UpsertWorkflowSearchAttributesCommandAttributes{
		SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{"Keyword07": nilPayload}},
	})
	s.NoError(err)
	s.NotContains(ms.GetExecutionInfo().GetSearchAttributes(), "Keyword07")
}
