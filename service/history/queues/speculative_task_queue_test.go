package queues

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/circuitbreaker"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/common/telemetry"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
)

func TestSpeculativeTaskQueue_RoutesTasksToTheirSchedulers(t *testing.T) {
	ctrl := gomock.NewController(t)
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(time.Now().UTC())

	clusterMetadata := cluster.NewMockMetadata(ctrl)
	clusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	namespaceRegistry := namespace.NewMockRegistry(ctrl)
	namespaceRegistry.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.LocalNamespaceEntry, nil).AnyTimes()

	newScheduler := func(submitted chan<- ctasks.Task) *ctasks.MockScheduler[ctasks.Task] {
		scheduler := ctasks.NewMockScheduler[ctasks.Task](ctrl)
		scheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(task ctasks.Task) bool {
			submitted <- task
			return true
		}).Times(1)
		return scheduler
	}
	workflowTaskTimeoutSubmitted := make(chan ctasks.Task, 1)
	chasmTimerSubmitted := make(chan ctasks.Task, 1)
	chasmSideEffectSubmitted := make(chan ctasks.Task, 1)

	queue := NewSpeculativeTaskQueue(
		newScheduler(workflowTaskTimeoutSubmitted),
		newScheduler(chasmTimerSubmitted),
		newScheduler(chasmSideEffectSubmitted),
		func() int { return 0 },
		func(tasks.TaskGroupNamespaceIDAndDestination) circuitbreaker.TwoStepCircuitBreaker {
			require.FailNow(t, "a task without a destination doesn't use the outbound circuit breaker")
			return nil
		},
		NewNoopPriorityAssigner(),
		nil,
		namespaceRegistry,
		clusterMetadata,
		timeSource,
		chasm.NewRegistry(log.NewTestLogger()),
		metrics.NoopMetricsHandler,
		telemetry.NoopTracer,
		log.NewTestLogger(),
	)
	queue.Start()
	defer queue.Stop()

	workflowTaskTimeout := &tasks.WorkflowTaskTimeoutTask{
		WorkflowKey:         tests.WorkflowKey,
		VisibilityTimestamp: timeSource.Now(),
		InMemory:            true,
	}
	wakeup := &tasks.ChasmMemoryTimerTask{
		WorkflowKey:         tests.WorkflowKey,
		VisibilityTimestamp: timeSource.Now(),
	}
	sideEffect := &tasks.ChasmTask{
		WorkflowKey:         tests.WorkflowKey,
		VisibilityTimestamp: timeSource.Now(),
		Category:            tasks.CategoryMemoryTimer,
		Info:                &persistencespb.ChasmTaskInfo{},
		Speculative:         &tasks.SpeculativeChasmTask{Epoch: 1},
	}
	// Only speculative CHASM side-effect tasks run from memory.
	durableSideEffect := &tasks.ChasmTask{WorkflowKey: tests.WorkflowKey, VisibilityTimestamp: timeSource.Now()}
	queue.NotifyNewTasks([]tasks.Task{workflowTaskTimeout, wakeup, sideEffect, durableSideEffect})

	select {
	case task := <-workflowTaskTimeoutSubmitted:
		executable, ok := task.(*speculativeWorkflowTaskTimeoutExecutable)
		require.True(t, ok)
		require.Same(t, workflowTaskTimeout, executable.GetTask())
	case <-time.After(5 * time.Second):
		require.FailNow(t, "workflow task timeout was not submitted")
	}

	select {
	case task := <-chasmTimerSubmitted:
		executable, ok := task.(*chasmMemoryTimerExecutable)
		require.True(t, ok)
		require.Same(t, wakeup, executable.GetTask())

		wakeup.Cancel()
		require.Equal(t, ctasks.TaskStateCancelled, executable.State())
	case <-time.After(5 * time.Second):
		require.FailNow(t, "wakeup task was not submitted")
	}

	select {
	case task := <-chasmSideEffectSubmitted:
		executable, ok := task.(*chasmSpeculativeSideEffectExecutable)
		require.True(t, ok)
		require.Same(t, sideEffect, executable.GetTask())
	case <-time.After(5 * time.Second):
		require.FailNow(t, "speculative side-effect task was not submitted")
	}
}
