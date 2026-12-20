package persistence_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/client"
	"go.temporal.io/server/common/persistence/mock"
	"go.uber.org/mock/gomock"
)

// Tests retries on data loss errors from the persistence layer. It configures the clients with
// client.IsPersistenceTransientError and asserts that the underlying persistence
// API is invoked exactly testMaxAttempts times on serviceerror.DataLoss errors.
func TestPersistence_RetryDataLossErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataLossErr := serviceerror.NewDataLoss("test")
	ctrl := gomock.NewController(t)
	testMaxAttempts := 2
	retryPolicy := backoff.NewConstantDelayRetryPolicy(time.Millisecond).WithMaximumAttempts(testMaxAttempts)

	t.Run("NewShardPersistenceRetryableClient", func(t *testing.T) {
		mockMgr := persistence.NewMockShardManager(ctrl)
		mockMgr.EXPECT().GetOrCreateShard(gomock.Any(), gomock.Any()).Times(testMaxAttempts).Return(nil, dataLossErr)

		retryablePersistenceClient := persistence.NewShardPersistenceRetryableClient(mockMgr, retryPolicy, client.IsPersistenceTransientError)
		resp, err := retryablePersistenceClient.GetOrCreateShard(ctx, nil)
		require.ErrorIs(t, err, dataLossErr)
		require.Nil(t, resp)
	})

	t.Run("NewExecutionPersistenceRetryableClient", func(t *testing.T) {
		mockMgr := persistence.NewMockExecutionManager(ctrl)
		mockMgr.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Times(testMaxAttempts).Return(nil, dataLossErr)

		retryablePersistenceClient := persistence.NewExecutionPersistenceRetryableClient(mockMgr, retryPolicy, client.IsPersistenceTransientError)
		resp, err := retryablePersistenceClient.CreateWorkflowExecution(ctx, nil)
		require.ErrorIs(t, err, dataLossErr)
		require.Nil(t, resp)
	})

	t.Run("NewTaskPersistenceRetryableClient", func(t *testing.T) {
		mockMgr := persistence.NewMockTaskManager(ctrl)
		mockMgr.EXPECT().CreateTasks(gomock.Any(), gomock.Any()).Times(testMaxAttempts).Return(nil, dataLossErr)

		retryablePersistenceClient := persistence.NewTaskPersistenceRetryableClient(mockMgr, retryPolicy, client.IsPersistenceTransientError)
		resp, err := retryablePersistenceClient.CreateTasks(ctx, nil)
		require.ErrorIs(t, err, dataLossErr)
		require.Nil(t, resp)
	})
	t.Run("NewMetadataPersistenceRetryableClient", func(t *testing.T) {
		mockMgr := persistence.NewMockMetadataManager(ctrl)
		mockMgr.EXPECT().CreateNamespace(gomock.Any(), gomock.Any()).Times(testMaxAttempts).Return(nil, dataLossErr)

		retryablePersistenceClient := persistence.NewMetadataPersistenceRetryableClient(mockMgr, retryPolicy, client.IsPersistenceTransientError)
		resp, err := retryablePersistenceClient.CreateNamespace(ctx, nil)
		require.ErrorIs(t, err, dataLossErr)
		require.Nil(t, resp)
	})
	t.Run("NewClusterMetadataPersistenceRetryableClient", func(t *testing.T) {
		mockMgr := persistence.NewMockClusterMetadataManager(ctrl)
		mockMgr.EXPECT().GetClusterMembers(gomock.Any(), gomock.Any()).Times(testMaxAttempts).Return(nil, dataLossErr)

		retryablePersistenceClient := persistence.NewClusterMetadataPersistenceRetryableClient(mockMgr, retryPolicy, client.IsPersistenceTransientError)
		resp, err := retryablePersistenceClient.GetClusterMembers(ctx, nil)
		require.ErrorIs(t, err, dataLossErr)
		require.Nil(t, resp)
	})
	t.Run("NewQueuePersistenceRetryableClient(", func(t *testing.T) {
		mockQueue := mock.NewMockQueue(ctrl)
		mockQueue.EXPECT().EnqueueMessage(gomock.Any(), gomock.Any()).Times(testMaxAttempts).Return(dataLossErr)

		retryablePersistenceClient := persistence.NewQueuePersistenceRetryableClient(mockQueue, retryPolicy, client.IsPersistenceTransientError)
		err := retryablePersistenceClient.EnqueueMessage(ctx, nil)
		require.ErrorIs(t, err, dataLossErr)
	})
	t.Run("NewNexusEndpointPersistenceRetryableClient(", func(t *testing.T) {
		mockMgr := persistence.NewMockNexusEndpointManager(ctrl)
		mockMgr.EXPECT().GetNexusEndpoint(gomock.Any(), gomock.Any()).Times(testMaxAttempts).Return(nil, dataLossErr)

		retryablePersistenceClient := persistence.NewNexusEndpointPersistenceRetryableClient(mockMgr, retryPolicy, client.IsPersistenceTransientError)
		resp, err := retryablePersistenceClient.GetNexusEndpoint(ctx, nil)
		require.ErrorIs(t, err, dataLossErr)
		require.Nil(t, resp)
	})

}

// Tests that a retried write that can add history tasks tells its caller both whether any attempt may have committed
// and how the last attempt failed.
func TestExecutionRetryableClientTaskWriteError(t *testing.T) {
	t.Parallel()

	inDoubtErr := serviceerror.NewUnavailable("connection lost during commit")
	otherInDoubtErr := serviceerror.NewUnavailable("connection refused")
	dataLossErr := serviceerror.NewDataLoss("corrupted")
	rateLimitedErr := persistence.ErrPersistenceSystemLimitExceeded
	appendTimeoutErr := &persistence.AppendHistoryTimeoutError{Msg: "context deadline exceeded"}
	sizeLimitErr := &persistence.TransactionSizeLimitError{Msg: "transaction too large"}
	invalidRequestErr := &persistence.InvalidPersistenceRequestError{Msg: "invalid request"}
	canceledErr := fmt.Errorf("operation failed: %w", context.Canceled)
	currentConditionErr := &persistence.CurrentWorkflowConditionFailedError{Msg: "condition failed"}
	workflowConditionErr := &persistence.WorkflowConditionFailedError{Msg: "condition failed"}
	runExistsErr := &persistence.WorkflowRunAlreadyExistsError{Msg: "run exists"}
	conditionErr := &persistence.ConditionFailedError{Msg: "condition failed"}
	ownershipErr := &persistence.ShardOwnershipLostError{Msg: "range ID changed"}

	outcomes := []struct {
		name              string
		attempts          []error
		possiblySucceeded bool
	}{
		{"InDoubtThenRateLimited", []error{inDoubtErr, rateLimitedErr}, true},
		{"InDoubtThenAppendHistoryTimeout", []error{inDoubtErr, appendTimeoutErr}, true},
		{"InDoubtThenSizeLimitExceeded", []error{inDoubtErr, sizeLimitErr}, true},
		{"InDoubtThenInvalidRequest", []error{inDoubtErr, invalidRequestErr}, true},
		{"DataLossThenRateLimited", []error{dataLossErr, rateLimitedErr}, true},
		{"InDoubtThenCanceled", []error{inDoubtErr, canceledErr}, true},
		{"InDoubtEveryTime", []error{inDoubtErr, inDoubtErr, otherInDoubtErr}, true},
		{"InDoubtThenSuccess", []error{inDoubtErr, nil}, true},
		{"InDoubtThenCurrentConditionFailed", []error{inDoubtErr, currentConditionErr}, true},
		{"InDoubtThenWorkflowConditionFailed", []error{inDoubtErr, workflowConditionErr}, true},
		{"InDoubtThenRunAlreadyExists", []error{inDoubtErr, runExistsErr}, true},
		{"InDoubtThenConditionFailed", []error{inDoubtErr, conditionErr}, true},
		{"InDoubtThenOwnershipLost", []error{inDoubtErr, ownershipErr}, false},
		{"DefiniteFailureEveryTime", []error{conditionErr, rateLimitedErr}, false},
		{"RateLimited", []error{rateLimitedErr}, false},
		{"ConditionFailed", []error{conditionErr}, false},
	}
	writes := []struct {
		name string
		call func(context.Context, persistence.ExecutionManager) error
		// expect sets up one attempt that returns err.
		expect func(*persistence.MockExecutionManagerMockRecorder, error) *gomock.Call
	}{
		{
			"CreateWorkflowExecution",
			func(ctx context.Context, m persistence.ExecutionManager) error {
				_, err := m.CreateWorkflowExecution(ctx, nil)
				return err
			},
			func(r *persistence.MockExecutionManagerMockRecorder, err error) *gomock.Call {
				return r.CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, err)
			},
		},
		{
			"UpdateWorkflowExecution",
			func(ctx context.Context, m persistence.ExecutionManager) error {
				_, err := m.UpdateWorkflowExecution(ctx, nil)
				return err
			},
			func(r *persistence.MockExecutionManagerMockRecorder, err error) *gomock.Call {
				return r.UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, err)
			},
		},
		{
			"ConflictResolveWorkflowExecution",
			func(ctx context.Context, m persistence.ExecutionManager) error {
				_, err := m.ConflictResolveWorkflowExecution(ctx, nil)
				return err
			},
			func(r *persistence.MockExecutionManagerMockRecorder, err error) *gomock.Call {
				return r.ConflictResolveWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, err)
			},
		},
		{
			"SetWorkflowExecution",
			func(ctx context.Context, m persistence.ExecutionManager) error {
				_, err := m.SetWorkflowExecution(ctx, nil)
				return err
			},
			func(r *persistence.MockExecutionManagerMockRecorder, err error) *gomock.Call {
				return r.SetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, err)
			},
		},
		{
			"AddHistoryTasks",
			func(ctx context.Context, m persistence.ExecutionManager) error {
				return m.AddHistoryTasks(ctx, nil)
			},
			func(r *persistence.MockExecutionManagerMockRecorder, err error) *gomock.Call {
				return r.AddHistoryTasks(gomock.Any(), gomock.Any()).Return(err)
			},
		},
	}
	for _, write := range writes {
		for _, outcome := range outcomes {
			t.Run(write.name+"/"+outcome.name, func(t *testing.T) {
				t.Parallel()
				mockMgr := persistence.NewMockExecutionManager(gomock.NewController(t))
				var calls []any
				for _, err := range outcome.attempts {
					calls = append(calls, write.expect(mockMgr.EXPECT(), err))
				}
				gomock.InOrder(calls...)

				retryPolicy := backoff.NewConstantDelayRetryPolicy(time.Millisecond).WithMaximumAttempts(len(outcome.attempts))
				retryEveryError := func(error) bool { return true }
				executionManager := persistence.NewExecutionPersistenceRetryableClient(mockMgr, retryPolicy, retryEveryError)
				err := write.call(context.Background(), executionManager)
				require.Equal(t, outcome.possiblySucceeded, persistence.OperationPossiblySucceeded(err))
				require.Equal(t, outcome.attempts[len(outcome.attempts)-1], persistence.LastAttemptError(err))
			})
		}
	}
}

// Tests that cancellation during the retry backoff keeps the outcome of the first attempt.
func TestExecutionRetryableClientTaskWriteCanceledDuringBackoff(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	inDoubtErr := serviceerror.NewUnavailable("connection lost during commit")
	mockMgr := persistence.NewMockExecutionManager(gomock.NewController(t))
	mockMgr.EXPECT().AddHistoryTasks(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *persistence.AddHistoryTasksRequest) error {
			cancel()
			return inDoubtErr
		})

	executionManager := persistence.NewExecutionPersistenceRetryableClient(
		mockMgr,
		backoff.NewConstantDelayRetryPolicy(time.Hour).WithMaximumAttempts(2),
		client.IsPersistenceTransientError,
	)
	err := executionManager.AddHistoryTasks(ctx, nil)
	require.Equal(t, inDoubtErr, err)
	require.True(t, persistence.OperationPossiblySucceeded(err))
}
