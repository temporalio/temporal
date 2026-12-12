package tests

import (
	"strings"
	"time"

	"github.com/stretchr/testify/require"
	activitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	activitystatepb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/chasm/lib/activity/model"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/tests/testcore"
)

// TestWorkflowUnpauseKeepsOneScheduleToStartTimer inspects persisted CHASM logical tasks.
// Physical History timers can group multiple logical tasks and cannot establish this property.
func (s *activityParityTestSuite) TestWorkflowUnpauseKeepsOneScheduleToStartTimer() {
	t := s.T()
	env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.WorkflowPauseEnabled, true))
	a := newWFADriver(t, env, activityConfig{
		MaxAttempts: 1, ScheduleToStart: 2 * time.Minute, StartToClose: time.Minute,
		HandoffOptions: &activitypb.HandoffOptions{},
	}).driveTrace(t, []model.Event{})

	registry := chasm.NewRegistry(log.NewNoopLogger())
	require.NoError(t, registry.Register(activity.NewNilLibrary()))
	timerTypeID, ok := registry.TaskIDFor(&activitystatepb.ScheduleToStartTimeoutTask{})
	require.True(t, ok)
	type logicalTimer struct {
		path                        string
		version, transition, offset int64
		stamp                       int32
		attemptStamp                int32
		deadline                    time.Time
	}
	loadTimers := func() []logicalTimer {
		t.Helper()
		state, err := env.AdminClient().DescribeMutableState(t.Context(), &adminservice.DescribeMutableStateRequest{
			Namespace: env.Namespace().String(),
			Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID},
		})
		require.NoError(t, err)
		var result []logicalTimer
		for path, node := range state.GetDatabaseMutableState().GetChasmNodes() {
			for _, task := range node.GetMetadata().GetComponentAttributes().GetPureTasks() {
				if task.GetTypeId() != timerTypeID {
					continue
				}
				require.True(t, strings.HasPrefix(path, "Activities#"), "timer must belong to a Workflow Activity")
				activityState := &activitystatepb.ActivityState{}
				require.NoError(t, serialization.Decode(node.GetData(), activityState))
				require.Equal(t, activitystatepb.ACTIVITY_EXECUTION_STATUS_SCHEDULED, activityState.GetStatus())
				attemptPath := strings.Replace(path, "#", "$", 1) + "$LastAttempt"
				attemptNode := state.GetDatabaseMutableState().GetChasmNodes()[attemptPath]
				require.NotNil(t, attemptNode, "activity attempt must be persisted")
				attempt := &activitystatepb.ActivityAttemptState{}
				require.NoError(t, serialization.Decode(attemptNode.GetData(), attempt))
				payload := &activitystatepb.ScheduleToStartTimeoutTask{}
				require.NoError(t, serialization.Decode(task.GetData(), payload))
				result = append(result, logicalTimer{
					path: path, version: task.GetVersionedTransition().GetNamespaceFailoverVersion(),
					transition: task.GetVersionedTransition().GetTransitionCount(), offset: task.GetVersionedTransitionOffset(),
					stamp: payload.GetStamp(), attemptStamp: attempt.GetStamp(), deadline: task.GetScheduledTime().AsTime(),
				})
			}
		}
		return result
	}
	currentTimers := func(timers []logicalTimer) []logicalTimer {
		t.Helper()
		require.NotEmpty(t, timers, "the scheduled activity must have a Schedule-to-Start timer")
		var current []logicalTimer
		for _, timer := range timers {
			if timer.stamp == timer.attemptStamp {
				current = append(current, timer)
			}
		}
		return current
	}
	initial := currentTimers(loadTimers())
	require.Len(t, initial, 1)
	previous := initial[0]
	client := env.FrontendClient()
	for _, requestID := range []string{"first", "second"} {
		_, err := client.PauseWorkflowExecution(t.Context(), &workflowservice.PauseWorkflowExecutionRequest{
			Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: "pause-" + requestID,
		})
		require.NoError(t, err)
		paused := currentTimers(loadTimers())
		require.Len(t, paused, 1, "pause must leave one timer for the current attempt stamp")
		require.Greater(t, paused[0].stamp, previous.stamp, "pause must invalidate the old dispatch stamp")
		require.Equal(t, initial[0].deadline, paused[0].deadline, "pause must preserve the original deadline")
		_, err = client.UnpauseWorkflowExecution(t.Context(), &workflowservice.UnpauseWorkflowExecutionRequest{
			Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: "unpause-" + requestID,
		})
		require.NoError(t, err)
		resumed := currentTimers(loadTimers())
		require.Len(t, resumed, 1, "unpause must not create a second timer for the current attempt stamp")
		require.Equal(t, paused[0], resumed[0], "unpause must retain the timer created on pause")
		previous = resumed[0]
	}
}
