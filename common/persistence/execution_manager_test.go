package persistence_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	p "go.temporal.io/server/common/persistence"
	mockp "go.temporal.io/server/common/persistence/mock"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/server/service/history/tasks"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestGetHistoryTasksDeserializationErrors(t *testing.T) {
	t.Parallel()

	for _, category := range []tasks.Category{tasks.CategoryTimer, tasks.CategoryTransfer} {
		for _, tc := range []struct {
			name      string
			blob      *commonpb.DataBlob
			skippable bool
		}{
			{
				name:      "invalid protobuf",
				blob:      &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{0xff}},
				skippable: true,
			},
			{
				name:      "unknown encoding",
				blob:      &commonpb.DataBlob{EncodingType: enumspb.EncodingType(123), Data: []byte{0x80, 0xff}},
				skippable: true,
			},
			{
				name:      "nil blob",
				skippable: true,
			},
			{
				name: "unknown task type",
				blob: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3},
			},
		} {
			for _, allCorrupted := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/allCorrupted=%t", category.Name(), tc.name, allCorrupted), func(t *testing.T) {
					t.Parallel()
					store := mockp.NewMockExecutionStore(gomock.NewController(t))
					serializer := serialization.NewSerializer()
					core, logs := observer.New(zap.ErrorLevel)
					dcClient := dynamicconfig.NewMemoryClient()
					dc := dynamicconfig.NewCollection(dcClient, log.NewNoopLogger())
					manager := p.NewExecutionManager(store, serializer, nil, log.NewZapLogger(zap.New(core)),
						dynamicconfig.GetIntPropertyFn(1024*1024), dynamicconfig.GetBoolPropertyFn(false),
						dynamicconfig.SkipHistoryTaskDeserializationErrors.Get(dc))

					fireTime := time.Unix(100, 0).UTC()
					request := &p.GetHistoryTasksRequest{
						ShardID: 1, TaskCategory: category, BatchSize: 5,
						InclusiveMinTaskKey: tasks.NewKey(fireTime, 0),
						ExclusiveMaxTaskKey: tasks.NewKey(fireTime.Add(time.Hour), 0),
					}
					if category.Type() == tasks.CategoryTypeImmediate {
						request.InclusiveMinTaskKey = tasks.NewImmediateKey(1)
						request.ExclusiveMaxTaskKey = tasks.NewImmediateKey(10)
					}
					badTask := p.InternalHistoryTask{Key: tasks.NewKey(fireTime.Add(time.Minute), 5), Blob: tc.blob}
					if category.Type() == tasks.CategoryTypeImmediate {
						badTask.Key = tasks.NewImmediateKey(5)
					}
					internalTasks := []p.InternalHistoryTask{badTask}
					validTasks := make([]tasks.Task, 0, 2)
					if !allCorrupted {
						// Put valid tasks on either side of the corrupted task.
						for _, id := range []int64{1, 3} {
							var task tasks.Task = &tasks.UserTimerTask{VisibilityTimestamp: fireTime, TaskID: id, EventID: id}
							if category.Type() == tasks.CategoryTypeImmediate {
								task = &tasks.ActivityTask{VisibilityTimestamp: fireTime, TaskID: id, ScheduledEventID: id}
							}
							blob, err := serializer.SerializeTask(task)
							require.NoError(t, err)
							// The row key overrides the task ID and visibility time in the blob.
							task.SetTaskID(id + 3)
							if category.Type() == tasks.CategoryTypeScheduled {
								task.SetVisibilityTime(fireTime.Add(time.Minute))
							}
							validTasks = append(validTasks, task)
							internalTasks = append(internalTasks, p.InternalHistoryTask{Key: task.GetKey(), Blob: blob})
						}
						internalTasks[0], internalTasks[1] = internalTasks[1], internalTasks[0]
					}
					pageToken := []byte("next-page")
					store.EXPECT().GetHistoryTasks(gomock.Any(), request).Return(&p.InternalGetHistoryTasksResponse{
						Tasks: internalTasks, NextPageToken: pageToken,
					}, nil).Times(2)
					_, expectedErr := serializer.DeserializeTask(category, tc.blob)
					require.Error(t, expectedErr)

					// The default logs the blob and preserves the error. The same manager observes config changes.
					for _, skip := range []bool{false, true} {
						if skip {
							dcClient.OverrideSetting(dynamicconfig.SkipHistoryTaskDeserializationErrors, true)
						}
						response, err := manager.GetHistoryTasks(t.Context(), request)
						if skip && tc.skippable {
							require.NoError(t, err)
							require.Equal(t, &p.GetHistoryTasksResponse{Tasks: validTasks, NextPageToken: pageToken}, response)
						} else {
							require.Equal(t, expectedErr, err)
							require.Nil(t, response)
						}
						entries := logs.TakeAll()
						if !tc.skippable {
							require.Empty(t, entries)
							continue
						}
						require.Len(t, entries, 1)
						require.Equal(t, "Failed to deserialize history task", entries[0].Message)
						require.Subset(t, entries[0].ContextMap(), map[string]any{
							"error": expectedErr.Error(), "shard-id": int32(1), "queue-task-category-id": int64(category.ID()),
							"queue-task-key": badTask.Key, "encoding-type": tc.blob.GetEncodingType().String(),
							"task-blob": tc.blob.GetData(), "skip-task": skip,
						})
					}
				})
			}
		}
	}
}

func newTestUpdateRequest(keys []tasks.Key) *p.UpdateWorkflowExecutionRequest {
	toDelete := map[tasks.Category][]tasks.Key{
		tasks.CategoryTimer: keys,
	}
	return &p.UpdateWorkflowExecutionRequest{
		ShardID:     1,
		RangeID:     1,
		Mode:        p.UpdateWorkflowModeUpdateCurrent,
		ArchetypeID: chasm.WorkflowArchetypeID,
		UpdateWorkflowMutation: p.WorkflowMutation{
			ExecutionInfo:         &persistencespb.WorkflowExecutionInfo{NamespaceId: "ns", WorkflowId: "wid", ExecutionStats: &persistencespb.ExecutionStats{}},
			ExecutionState:        &persistencespb.WorkflowExecutionState{RunId: "rid", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
			NextEventID:           2,
			BestEffortDeleteTasks: toDelete,
		},
	}
}

func TestExecutionManager_DeletesTasksWhenEnabled(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	store := mockp.NewMockExecutionStore(ctrl)
	store.EXPECT().GetName().AnyTimes().Return("mock-store")
	// Expect the main update call
	store.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil)

	// Expect CompleteHistoryTask for each key
	// Use gomock.Any for ctx and request pointer type
	expectedKeys := []tasks.Key{
		tasks.NewKey(time.Now().UTC(), 123),
		tasks.NewKey(time.Now().UTC().Add(time.Second), 456),
	}
	// Allow any order
	store.EXPECT().CompleteHistoryTask(gomock.Any(), gomock.Any()).Times(len(expectedKeys)).DoAndReturn(
		func(_ context.Context, req *p.CompleteHistoryTaskRequest) error {
			if req.ShardID != 1 || req.TaskCategory != tasks.CategoryTimer {
				t.Fatalf("unexpected CompleteHistoryTask request: %#v", req)
			}
			return nil
		},
	)

	serializer := serialization.NewSerializer()
	em := p.NewExecutionManager(
		store,
		serializer,
		nil,
		log.NewNoopLogger(),
		dynamicconfig.GetIntPropertyFn(1024*1024),
		dynamicconfig.GetBoolPropertyFn(true),
		dynamicconfig.GetBoolPropertyFn(false),
	)

	_, err := em.UpdateWorkflowExecution(context.Background(), newTestUpdateRequest(expectedKeys))
	if err != nil {
		t.Fatalf("UpdateWorkflowExecution returned error: %v", err)
	}
}

func TestExecutionManager_DoesNotDeleteTasksWhenDisabled(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	store := mockp.NewMockExecutionStore(ctrl)
	store.EXPECT().GetName().AnyTimes().Return("mock-store")
	store.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil)
	// No CompleteHistoryTask expected

	serializer := serialization.NewSerializer()
	em := p.NewExecutionManager(
		store,
		serializer,
		nil,
		log.NewNoopLogger(),
		dynamicconfig.GetIntPropertyFn(1024*1024),
		dynamicconfig.GetBoolPropertyFn(false),
		dynamicconfig.GetBoolPropertyFn(false),
	)

	keys := []tasks.Key{tasks.NewKey(time.Now().UTC(), 789)}
	_, err := em.UpdateWorkflowExecution(context.Background(), newTestUpdateRequest(keys))
	if err != nil {
		t.Fatalf("UpdateWorkflowExecution returned error: %v", err)
	}
}

func TestExecutionManager_DeleteTasksError_DoesNotFailUpdate(t *testing.T) {
	// Test that errors in CompleteHistoryTask don't cause the UpdateWorkflowExecution to fail.
	// Task deletion is best-effort and should only be logged.
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	store := mockp.NewMockExecutionStore(ctrl)
	store.EXPECT().GetName().AnyTimes().Return("mock-store")
	// Expect the main update call to succeed
	store.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil)

	// Expect CompleteHistoryTask to fail
	expectedKeys := []tasks.Key{
		tasks.NewKey(time.Now().UTC(), 123),
	}
	store.EXPECT().CompleteHistoryTask(gomock.Any(), gomock.Any()).Times(len(expectedKeys)).Return(
		serviceerror.NewInternal("simulated deletion error"),
	)

	serializer := serialization.NewSerializer()
	em := p.NewExecutionManager(
		store,
		serializer,
		nil,
		log.NewNoopLogger(),
		dynamicconfig.GetIntPropertyFn(1024*1024),
		dynamicconfig.GetBoolPropertyFn(true),
		dynamicconfig.GetBoolPropertyFn(false),
	)

	// UpdateWorkflowExecution should succeed even though CompleteHistoryTask failed
	_, err := em.UpdateWorkflowExecution(context.Background(), newTestUpdateRequest(expectedKeys))
	if err != nil {
		t.Fatalf("UpdateWorkflowExecution should succeed even if task deletion fails, got error: %v", err)
	}
}

func TestExecutionManager_TrimHistoryBranchSkipped_NonWorkflow(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	store := mockp.NewMockExecutionStore(ctrl)
	store.EXPECT().GetName().AnyTimes().Return("mock-store")
	store.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(&p.ConditionFailedError{Msg: "conflict"})
	// trimHistoryNode logic skipped for non-workflow archetype and should be no call to GetWorkflowExecution.
	store.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Times(0)

	serializer := serialization.NewSerializer()
	em := p.NewExecutionManager(
		store,
		serializer,
		nil,
		// TrimHistoryBranch logic is best effort and only emits error log if failed.
		// Capture error logs to verify no unexpected errors.
		testlogger.NewTestLogger(t, testlogger.FailOnAnyUnexpectedError),
		dynamicconfig.GetIntPropertyFn(1024*1024),
		dynamicconfig.GetBoolPropertyFn(false),
		dynamicconfig.GetBoolPropertyFn(false),
	)

	req := newTestUpdateRequest(nil)
	req.ArchetypeID = chasm.WorkflowArchetypeID + 1 // Non-workflow archetype
	_, err := em.UpdateWorkflowExecution(context.Background(), req)
	if err == nil {
		t.Fatal("expected UpdateWorkflowExecution to return error")
	}
	if _, ok := err.(*p.ConditionFailedError); !ok {
		t.Fatalf("expected ConditionFailedError, got %T", err)
	}
}

func TestExecutionManager_TrimHistoryBranchSkipped_EmptyBranchToken(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	store := mockp.NewMockExecutionStore(ctrl)
	store.EXPECT().GetName().AnyTimes().Return("mock-store")
	store.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(&p.ConditionFailedError{Msg: "conflict"})
	store.EXPECT().GetHistoryBranchUtil().Times(0)

	serializer := serialization.NewSerializer()
	versionHistories := versionhistory.NewVersionHistories(&historyspb.VersionHistory{}) // Empty branch token
	executionInfo := &persistencespb.WorkflowExecutionInfo{
		NamespaceId:      "ns",
		WorkflowId:       "wid",
		ExecutionStats:   &persistencespb.ExecutionStats{},
		VersionHistories: versionHistories,
	}
	executionState := &persistencespb.WorkflowExecutionState{
		RunId:  "rid",
		State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	executionInfoBlob, err := serializer.WorkflowExecutionInfoToBlob(executionInfo)
	if err != nil {
		t.Fatalf("WorkflowExecutionInfoToBlob error: %v", err)
	}
	executionStateBlob, err := serializer.WorkflowExecutionStateToBlob(executionState)
	if err != nil {
		t.Fatalf("WorkflowExecutionStateToBlob error: %v", err)
	}

	store.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		&p.InternalGetWorkflowExecutionResponse{
			State: &p.InternalWorkflowMutableState{
				ExecutionInfo:  executionInfoBlob,
				ExecutionState: executionStateBlob,
			},
		},
		nil,
	)

	em := p.NewExecutionManager(
		store,
		serializer,
		nil,
		// TrimHistoryBranch logic is best effort and only emits error log if failed.
		// Capture error logs to verify no unexpected errors.
		testlogger.NewTestLogger(t, testlogger.FailOnAnyUnexpectedError),
		dynamicconfig.GetIntPropertyFn(1024*1024),
		dynamicconfig.GetBoolPropertyFn(false),
		dynamicconfig.GetBoolPropertyFn(false),
	)

	_, err = em.UpdateWorkflowExecution(context.Background(), newTestUpdateRequest(nil))
	if err == nil {
		t.Fatal("expected UpdateWorkflowExecution to return error")
	}
	if _, ok := err.(*p.ConditionFailedError); !ok {
		t.Fatalf("expected ConditionFailedError, got %T", err)
	}
}

// runAlreadyExistsCheckingStore is an ExecutionStore that checks CheckRunAlreadyExists itself.
type runAlreadyExistsCheckingStore struct {
	*mockp.MockExecutionStore
}

func (runAlreadyExistsCheckingStore) SupportsCheckRunAlreadyExists() bool {
	return true
}

func newCheckRunAlreadyExistsCreateRequest() *p.CreateWorkflowExecutionRequest {
	return &p.CreateWorkflowExecutionRequest{
		ShardID:               1,
		RangeID:               1,
		Mode:                  p.CreateWorkflowModeBrandNew,
		ArchetypeID:           chasm.WorkflowArchetypeID,
		CheckRunAlreadyExists: true,
		NewWorkflowSnapshot: p.WorkflowSnapshot{
			ExecutionInfo:  &persistencespb.WorkflowExecutionInfo{NamespaceId: "ns", WorkflowId: "wid", ExecutionStats: &persistencespb.ExecutionStats{}},
			ExecutionState: &persistencespb.WorkflowExecutionState{RunId: "rid", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
			NextEventID:    2,
		},
	}
}

func newCheckRunAlreadyExistsStore(t *testing.T) *mockp.MockExecutionStore {
	store := mockp.NewMockExecutionStore(gomock.NewController(t))
	store.EXPECT().GetName().Return("mock-store").AnyTimes()
	return store
}

func newCheckRunAlreadyExistsManager(store p.ExecutionStore) p.ExecutionManager {
	return p.NewExecutionManager(
		store,
		serialization.NewSerializer(),
		nil,
		log.NewNoopLogger(),
		dynamicconfig.GetIntPropertyFn(1024*1024),
		dynamicconfig.GetBoolPropertyFn(false),
		dynamicconfig.GetBoolPropertyFn(false),
	)
}

func expectExistingRun(t *testing.T, store *mockp.MockExecutionStore, status enumspb.WorkflowExecutionStatus) {
	stateBlob, err := serialization.NewSerializer().WorkflowExecutionStateToBlob(
		&persistencespb.WorkflowExecutionState{RunId: "rid", State: enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, Status: status},
	)
	require.NoError(t, err)
	store.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *p.GetWorkflowExecutionRequest) (*p.InternalGetWorkflowExecutionResponse, error) {
			require.Equal(t, "ns", req.NamespaceID)
			require.Equal(t, "wid", req.WorkflowID)
			require.Equal(t, "rid", req.RunID)
			return &p.InternalGetWorkflowExecutionResponse{
				State: &p.InternalWorkflowMutableState{ExecutionState: stateBlob},
			}, nil
		})
}

func TestExecutionManager_CheckRunAlreadyExists_Create_RunExists(t *testing.T) {
	store := newCheckRunAlreadyExistsStore(t)
	expectExistingRun(t, store, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED)

	_, err := newCheckRunAlreadyExistsManager(store).CreateWorkflowExecution(context.Background(), newCheckRunAlreadyExistsCreateRequest())

	var existsErr *p.WorkflowRunAlreadyExistsError
	require.ErrorAs(t, err, &existsErr)
	require.Equal(t, "rid", existsErr.RunID)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, existsErr.Status)
}

func TestExecutionManager_CheckRunAlreadyExists_Create_RunNotFound(t *testing.T) {
	store := newCheckRunAlreadyExistsStore(t)
	store.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound("not found"))
	store.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *p.InternalCreateWorkflowExecutionRequest) (*p.InternalCreateWorkflowExecutionResponse, error) {
			require.False(t, req.CheckRunAlreadyExists)
			return &p.InternalCreateWorkflowExecutionResponse{}, nil
		})

	_, err := newCheckRunAlreadyExistsManager(store).CreateWorkflowExecution(context.Background(), newCheckRunAlreadyExistsCreateRequest())
	require.NoError(t, err)
}

func TestExecutionManager_CheckRunAlreadyExists_Create_StoreChecks(t *testing.T) {
	store := newCheckRunAlreadyExistsStore(t)
	store.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *p.InternalCreateWorkflowExecutionRequest) (*p.InternalCreateWorkflowExecutionResponse, error) {
			require.True(t, req.CheckRunAlreadyExists)
			return &p.InternalCreateWorkflowExecutionResponse{}, nil
		})

	_, err := newCheckRunAlreadyExistsManager(runAlreadyExistsCheckingStore{store}).CreateWorkflowExecution(
		context.Background(), newCheckRunAlreadyExistsCreateRequest())
	require.NoError(t, err)
}

func TestExecutionManager_CheckRunAlreadyExists_UpdateWithNew_RunExists(t *testing.T) {
	store := newCheckRunAlreadyExistsStore(t)
	expectExistingRun(t, store, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED)

	request := newTestUpdateRequest(nil)
	request.CheckRunAlreadyExists = true
	newSnapshot := newCheckRunAlreadyExistsCreateRequest().NewWorkflowSnapshot
	request.NewWorkflowSnapshot = &newSnapshot

	_, err := newCheckRunAlreadyExistsManager(store).UpdateWorkflowExecution(context.Background(), request)

	var existsErr *p.WorkflowRunAlreadyExistsError
	require.ErrorAs(t, err, &existsErr)
	require.Equal(t, "rid", existsErr.RunID)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, existsErr.Status)
}
