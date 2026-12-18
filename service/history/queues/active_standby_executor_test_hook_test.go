//go:build test_dep

package queues

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/service/history/consts"
	historytasks "go.temporal.io/server/service/history/tasks"
	"go.temporal.io/testx/failpoint/failpointtest"
	testonlyfailpoint "go.temporal.io/testx/failpoint/testonlyfailpoint"
	"go.uber.org/mock/gomock"
)

type activeStandbyPassiveReplicationTestHook struct{}

func (activeStandbyPassiveReplicationTestHook) InterceptUpdate(
	_ context.Context,
	_ any,
	next func() error,
) error {
	return next()
}

func (activeStandbyPassiveReplicationTestHook) UseTransientWorkflowContextForReplication(context.Context) bool {
	return false
}

func (activeStandbyPassiveReplicationTestHook) ShouldExecuteTaskAsPassive(historytasks.Task) bool {
	return true
}

func TestActiveStandbyExecutor_ForcedStandbyRetryExecutesActiveThenStandby(t *testing.T) {
	ctrl := gomock.NewController(t)
	registry := namespace.NewMockRegistry(ctrl)
	activeExecutor := NewMockExecutor(ctrl)
	standbyExecutor := NewMockExecutor(ctrl)
	failpointRegistry := failpointtest.NewRegistry(t)
	hook := testonlyfailpoint.New(HistoryPassiveReplicationTest)
	hook.Return(activeStandbyPassiveReplicationTestHook{})
	failpointRegistry.Set(hook, failpointscope.NamespaceID.Matches(namespace.ID("namespace_id")))
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	t.Cleanup(func() { metricsHandler.StopCapture(capture) })
	executor := NewActiveStandbyExecutor(
		currentCluster,
		registry,
		activeExecutor,
		standbyExecutor,
		log.NewNoopLogger(),
		metricsHandler,
		failpointRegistry,
	)

	task := historytasks.NewFakeTask(
		definition.NewWorkflowKey("namespace_id", "workflow_id", "run_id"),
		historytasks.CategoryTransfer,
		time.Time{},
	)
	executable := NewMockExecutable(ctrl)
	executable.EXPECT().GetNamespaceID().Return("namespace_id")
	executable.EXPECT().GetTask().Return(task)
	gomock.InOrder(
		standbyExecutor.EXPECT().Execute(gomock.Any(), executable).Return(ExecuteResponse{
			ExecutedAsActive: false,
			ExecutionErr:     consts.ErrTaskRetry,
		}),
		activeExecutor.EXPECT().Execute(gomock.Any(), executable).Return(ExecuteResponse{
			ExecutedAsActive: true,
		}),
		standbyExecutor.EXPECT().Execute(gomock.Any(), executable).Return(ExecuteResponse{
			ExecutedAsActive: false,
		}),
	)

	response := executor.Execute(context.Background(), executable)
	require.False(t, response.ExecutedAsActive)
	require.NoError(t, response.ExecutionErr)
	recordings := capture.Snapshot()[metrics.HistoryPassiveReplicationTestHookCounter.Name()]
	require.Len(t, recordings, 1)
	require.Equal(t, "ActiveStandbyExecutor", recordings[0].Tags[metrics.OperationTagName])
}

func TestActiveStandbyExecutor_ActiveFailureSkipsSecondStandby(t *testing.T) {
	ctrl := gomock.NewController(t)
	registry := namespace.NewMockRegistry(ctrl)
	activeExecutor := NewMockExecutor(ctrl)
	standbyExecutor := NewMockExecutor(ctrl)
	failpointRegistry := failpointtest.NewRegistry(t)
	hook := testonlyfailpoint.New(HistoryPassiveReplicationTest)
	hook.Return(activeStandbyPassiveReplicationTestHook{})
	failpointRegistry.Set(hook, failpointscope.NamespaceID.Matches(namespace.ID("namespace_id")))
	executor := NewActiveStandbyExecutor(
		currentCluster,
		registry,
		activeExecutor,
		standbyExecutor,
		log.NewNoopLogger(),
		metrics.NoopMetricsHandler,
		failpointRegistry,
	)

	task := historytasks.NewFakeTask(
		definition.NewWorkflowKey("namespace_id", "workflow_id", "run_id"),
		historytasks.CategoryTransfer,
		time.Time{},
	)
	executable := NewMockExecutable(ctrl)
	executable.EXPECT().GetNamespaceID().Return("namespace_id")
	executable.EXPECT().GetTask().Return(task)
	activeErr := errors.New("active execution failed")
	gomock.InOrder(
		standbyExecutor.EXPECT().Execute(gomock.Any(), executable).Return(ExecuteResponse{
			ExecutedAsActive: false,
			ExecutionErr:     consts.ErrTaskRetry,
		}),
		activeExecutor.EXPECT().Execute(gomock.Any(), executable).Return(ExecuteResponse{
			ExecutedAsActive: true,
			ExecutionErr:     activeErr,
		}),
	)

	response := executor.Execute(context.Background(), executable)
	require.True(t, response.ExecutedAsActive)
	require.ErrorIs(t, response.ExecutionErr, activeErr)
}

func TestActiveStandbyExecutorLegacyHookRouting(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	registry := namespace.NewMockRegistry(ctrl)
	activeExecutor := NewMockExecutor(ctrl)
	standbyExecutor := NewMockExecutor(ctrl)
	failpointRegistry := failpointtest.NewRegistry(t)
	const hookedNamespace = namespace.ID("namespace_id")
	removeHook := testhooks.Set[testhooks.HistoryPassiveReplicationTestHook](
		testhooks.NewTestHooksOn(failpointRegistry),
		testhooks.HistoryPassiveReplicationTest,
		activeStandbyPassiveReplicationTestHook{},
		hookedNamespace,
	)
	t.Cleanup(removeHook)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	t.Cleanup(func() { metricsHandler.StopCapture(capture) })
	executor := NewActiveStandbyExecutor(
		currentCluster,
		registry,
		activeExecutor,
		standbyExecutor,
		log.NewNoopLogger(),
		metricsHandler,
		failpointRegistry,
	)

	task := historytasks.NewFakeTask(
		definition.NewWorkflowKey(hookedNamespace.String(), "workflow_id", "run_id"),
		historytasks.CategoryTransfer,
		time.Time{},
	)
	executable := NewMockExecutable(ctrl)
	executable.EXPECT().GetNamespaceID().Return(hookedNamespace.String())
	executable.EXPECT().GetTask().Return(task)
	standbyExecutor.EXPECT().Execute(gomock.Any(), executable).Return(ExecuteResponse{
		ExecutedAsActive: false,
	})

	require.Equal(t, ExecuteResponse{}, executor.Execute(t.Context(), executable))

	activeNamespace := namespace.NewGlobalNamespaceForTest(nil, nil, &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: currentCluster,
		Clusters:          []string{currentCluster},
	}, 1)
	requireActiveRouting := func(namespaceID namespace.ID) {
		t.Helper()
		executable := NewMockExecutable(ctrl)
		executable.EXPECT().GetNamespaceID().Return(namespaceID.String())
		executable.EXPECT().GetWorkflowID().Return("workflow_id")
		executable.EXPECT().GetTask().Return(nil)
		registry.EXPECT().GetNamespaceByID(namespaceID).Return(activeNamespace, nil)
		expected := ExecuteResponse{ExecutedAsActive: true}
		activeExecutor.EXPECT().Execute(gomock.Any(), executable).Return(expected)
		require.Equal(t, expected, executor.Execute(t.Context(), executable))
	}

	requireActiveRouting(namespace.ID("other_namespace_id"))
	removeHook()
	requireActiveRouting(hookedNamespace)

	recordings := capture.Snapshot()[metrics.HistoryPassiveReplicationTestHookCounter.Name()]
	require.Len(t, recordings, 1)
	require.Equal(t, "ActiveStandbyExecutor", recordings[0].Tags[metrics.OperationTagName])
}
