package unbindsession

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.uber.org/mock/gomock"
)

func TestUnbindSession(t *testing.T) {
	const drainedQueue = "drained-worker-queue"

	t.Run("workflow completed", func(t *testing.T) {
		ms := historyi.NewMockMutableState(gomock.NewController(t))
		ms.EXPECT().IsWorkflowExecutionRunning().Return(false)

		_, err := unbindSession(ms, drainedQueue, false)
		var notFound *serviceerror.NotFound
		require.ErrorAs(t, err, &notFound)
	})

	for _, tc := range []struct {
		name       string
		boundQueue string
	}{
		{name: "bound to another worker", boundQueue: "other-worker-queue"},
		{name: "not bound", boundQueue: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ms := historyi.NewMockMutableState(gomock.NewController(t))
			ms.EXPECT().IsWorkflowExecutionRunning().Return(true)
			ms.EXPECT().SessionWorkerQueue().Return(tc.boundQueue)

			action, err := unbindSession(ms, drainedQueue, false)
			require.NoError(t, err)
			require.True(t, action.Noop)
		})
	}

	for _, tc := range []struct {
		name                   string
		pendingSessionActivity bool
	}{
		{name: "bound to the drained worker"},
		{name: "bound to the drained worker with session activities waiting", pendingSessionActivity: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ms := historyi.NewMockMutableState(gomock.NewController(t))
			ms.EXPECT().IsWorkflowExecutionRunning().Return(true)
			ms.EXPECT().SessionWorkerQueue().Return(drainedQueue)
			ms.EXPECT().HasExclusiveBinding().Return(false)
			ms.EXPECT().UpdateNonExclusiveWorkerBinding(nil, "").Return(true, nil)
			ms.EXPECT().HasPendingSessionActivities().Return(tc.pendingSessionActivity)

			action, err := unbindSession(ms, drainedQueue, false)
			require.NoError(t, err)
			require.False(t, action.Noop)
			// A workflow task lets a session worker bind the workflow and pick up its waiting activities.
			require.Equal(t, tc.pendingSessionActivity, action.CreateWorkflowTask)
		})
	}

	t.Run("scheduling a workflow task", func(t *testing.T) {
		ms := historyi.NewMockMutableState(gomock.NewController(t))
		ms.EXPECT().IsWorkflowExecutionRunning().Return(true)
		ms.EXPECT().SessionWorkerQueue().Return(drainedQueue)
		ms.EXPECT().HasExclusiveBinding().Return(false)
		ms.EXPECT().HasStartedWorkflowTask().Return(false)
		ms.EXPECT().UpdateNonExclusiveWorkerBinding(nil, "").Return(true, nil)

		action, err := unbindSession(ms, drainedQueue, true)
		require.NoError(t, err)
		require.False(t, action.Noop)
		// Without session activities waiting, the workflow task still lets a worker on the normal queue pick it up.
		require.True(t, action.CreateWorkflowTask)
	})

	t.Run("scheduling a workflow task while one is started", func(t *testing.T) {
		ms := historyi.NewMockMutableState(gomock.NewController(t))
		ms.EXPECT().IsWorkflowExecutionRunning().Return(true)
		ms.EXPECT().SessionWorkerQueue().Return(drainedQueue)
		ms.EXPECT().HasExclusiveBinding().Return(false)
		ms.EXPECT().HasStartedWorkflowTask().Return(true)

		action, err := unbindSession(ms, drainedQueue, true)
		require.NoError(t, err)
		// The worker that started the task may be alive, so the workflow stays bound to it.
		require.True(t, action.Noop)
	})

	t.Run("bound to a single-session worker", func(t *testing.T) {
		ms := historyi.NewMockMutableState(gomock.NewController(t))
		ms.EXPECT().IsWorkflowExecutionRunning().Return(true)
		ms.EXPECT().SessionWorkerQueue().Return(drainedQueue)
		ms.EXPECT().HasExclusiveBinding().Return(true)

		_, err := unbindSession(ms, drainedQueue, false)
		var failedPrecondition *serviceerror.FailedPrecondition
		require.ErrorAs(t, err, &failedPrecondition)
	})

	t.Run("unbind fails", func(t *testing.T) {
		ms := historyi.NewMockMutableState(gomock.NewController(t))
		ms.EXPECT().IsWorkflowExecutionRunning().Return(true)
		ms.EXPECT().SessionWorkerQueue().Return(drainedQueue)
		ms.EXPECT().HasExclusiveBinding().Return(false)
		ms.EXPECT().UpdateNonExclusiveWorkerBinding(nil, "").Return(false, errors.New("reschedule failed"))

		_, err := unbindSession(ms, drainedQueue, false)
		require.EqualError(t, err, "reschedule failed")
	})
}
