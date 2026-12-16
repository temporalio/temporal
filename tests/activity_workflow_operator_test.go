package tests

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	activitypb "go.temporal.io/api/activity/v1"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	activitystatepb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/chasm/lib/activity/model"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

type workflowActivityOperatorSuite struct {
	parallelsuite.Suite[*workflowActivityOperatorSuite]
}

func TestWorkflowActivityOperatorSuite(t *testing.T) {
	parallelsuite.Run(t, &workflowActivityOperatorSuite{})
}

func (s *workflowActivityOperatorSuite) TestActivityRequestReplay() {
	s.Run("UnpauseAfterPause", (*workflowActivityOperatorSuite).runChasmWorkflowUnpauseReplay)
	s.Run("PauseAfterUnpause", (*workflowActivityOperatorSuite).runChasmWorkflowPauseReplayAfterUnpause)
	s.Run("UnpauseAfterResponseFailure", (*workflowActivityOperatorSuite).runChasmWorkflowUnpauseReplayAfterResponseFailure)
	s.Run("UnpauseAfterPersistenceFailure", (*workflowActivityOperatorSuite).runChasmWorkflowUnpausePersistenceFailure)
}

func (s *workflowActivityOperatorSuite) TestWorkflowPause() {
	s.Run("BlocksActivityDispatch", (*workflowActivityOperatorSuite).runWorkflowPauseBlocksActivityDispatch)
	s.Run("KeepsOneScheduleToStartTimer", (*workflowActivityOperatorSuite).runWorkflowUnpauseKeepsOneScheduleToStartTimer)
	s.Run("ResumesScheduledDispatch", (*workflowActivityOperatorSuite).runChasmWorkflowPauseResumesDispatch)
	s.Run("RejectsPrePausePickup", (*workflowActivityOperatorSuite).runWorkflowUnpauseRejectsPrePausePickup)
	s.Run("PreservesRetryDeadline", (*workflowActivityOperatorSuite).runWorkflowUnpausePreservesChasmRetryDeadline)
	s.Run("AllowsActivityCompletion", (*workflowActivityOperatorSuite).runChasmActivityCompletionWhileWorkflowPaused)
	s.Run("AllowsActivityTimeouts", (*workflowActivityOperatorSuite).runChasmActivityTimeoutWhileWorkflowPaused)
	s.Run("PreservesStartedTask", (*workflowActivityOperatorSuite).runWorkflowUnpauseDoesNotRedispatchStartedChasmActivity)
	s.Run("PreservesIndividuallyPausedActivity", (*workflowActivityOperatorSuite).runWorkflowUnpauseKeepsIndividuallyPausedChasmActivity)
}

func (s *workflowActivityOperatorSuite) runChasmWorkflowUnpauseReplay() {
	t := s.T()
	env := newActivityParityEnv(t)
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll, model.Pause})
	client := env.FrontendClient()
	capture := env.StartNamespaceMetricCapture()
	unpause := &workflowservice.UnpauseActivityExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID,
		ActivityId: a.activityID, RequestId: "unpause-once", Identity: "test", Reason: "resume",
	}
	_, err := client.UnpauseActivityExecution(a.testContext(), unpause)
	require.NoError(t, err)
	_, err = client.PauseActivityExecution(a.testContext(), &workflowservice.PauseActivityExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID,
		ActivityId: a.activityID, RequestId: "later-pause", Identity: "test",
	})
	require.NoError(t, err)
	_, err = client.UnpauseActivityExecution(a.testContext(), unpause)
	require.NoError(t, err)
	require.Equal(t, enumspb.PENDING_ACTIVITY_STATE_PAUSE_REQUESTED, a.activityInfo(t).RunState)
	require.Len(t, capture.Metric(metrics.ActivityUnpause.Name()), 1, "replay must not record an additional unpause")
	reset := &workflowservice.ResetActivityExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID,
		ActivityId: a.activityID, RequestId: "reset-once", KeepPaused: true, Identity: "test",
	}
	_, err = client.ResetActivityExecution(a.testContext(), reset)
	require.NoError(t, err)
	_, err = client.ResetActivityExecution(a.testContext(), reset)
	require.NoError(t, err, "a replay must not be rejected as a new pending reset")
	require.Len(t, capture.Metric(metrics.ActivityReset.Name()), 1, "replay must not record an additional reset")
	reset.RequestId = "different-reset"
	_, err = client.ResetActivityExecution(a.testContext(), reset)
	require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition), "a distinct reset must not be mistaken for a replay")
}

func (s *workflowActivityOperatorSuite) runChasmWorkflowPauseReplayAfterUnpause() {
	t := s.T()
	env := newActivityParityEnv(t)
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll})
	client := env.FrontendClient()
	pause := &workflowservice.PauseActivityExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID,
		ActivityId: a.activityID, RequestId: "pause-once", Identity: "test", Reason: "inspect replay",
	}
	_, err := client.PauseActivityExecution(a.testContext(), pause)
	require.NoError(t, err)
	paused := a.pendingActivityInfo(t)
	require.True(t, paused.GetPaused())
	require.Equal(t, "test", paused.GetPauseInfo().GetManual().GetIdentity())
	require.Equal(t, "inspect replay", paused.GetPauseInfo().GetManual().GetReason())
	_, err = client.UnpauseActivityExecution(a.testContext(), &workflowservice.UnpauseActivityExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID,
		ActivityId: a.activityID, RequestId: "later-unpause", Identity: "test",
	})
	require.NoError(t, err)
	require.False(t, a.pendingActivityInfo(t).GetPaused())
	_, err = client.PauseActivityExecution(a.testContext(), pause)
	require.NoError(t, err)
	require.False(t, a.pendingActivityInfo(t).GetPaused(), "replaying the original pause must not undo a later unpause")
	require.NoError(t, a.rpc(t, model.Complete), "replay must preserve the active worker token")
}

func (s *workflowActivityOperatorSuite) TestDeferredRestoreAfterHandoffFeatureDisabled() {
	t := s.T()
	env := newActivityParityEnv(t)
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll})
	client := env.FrontendClient()
	_, err := client.UpdateActivityExecutionOptions(a.testContext(), &workflowservice.UpdateActivityExecutionOptionsRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, ActivityId: a.activityID,
		ActivityOptions: &activitypb.ActivityOptions{}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"handoff_options"}},
		RequestId: "remove-before-deferred-restore",
	})
	require.NoError(t, err)
	require.Nil(t, a.handoffInfo(t).options)
	reset := &workflowservice.ResetActivityExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, ActivityId: a.activityID,
		RestoreOriginalOptions: true, RequestId: "accepted-deferred-restore",
	}
	_, err = client.ResetActivityExecution(a.testContext(), reset)
	require.NoError(t, err)
	env.GetTestCluster().OverrideDynamicConfig(t, dynamicconfig.WorkflowActivityHandoffEnabled, []dynamicconfig.ConstrainedValue{{
		Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: false,
	}})
	_, err = client.ResetActivityExecution(a.testContext(), reset)
	require.NoError(t, err, "replaying an accepted deferred restore must not require new admission")
	require.Nil(t, a.handoffInfo(t).options, "the replay must not apply the deferred restore early")
	_, err = client.RespondActivityTaskFailed(a.testContext(), &workflowservice.RespondActivityTaskFailedRequest{
		Namespace: env.Namespace().String(), TaskToken: a.taskResponse().GetTaskToken(),
		Failure: &failurepb.Failure{Message: "yield for reset", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{}}},
	})
	require.NoError(t, err, "the token accepted before disablement must remain valid")
	require.NotNil(t, a.handoffInfo(t).options, "the previously accepted deferred restore must not be readmitted")
	task := a.pollForTask(t, activityDriverTimeout)
	require.NotEmpty(t, task.GetTaskToken())
	_, err = client.RespondActivityTaskCompleted(a.testContext(), &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(),
	})
	require.NoError(t, err)
}

func (s *workflowActivityOperatorSuite) runChasmWorkflowUnpauseReplayAfterResponseFailure() {
	t := s.T()
	env := newActivityParityEnv(t)
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll, model.Pause})
	client := env.FrontendClient()
	request := &workflowservice.UnpauseActivityExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID,
		ActivityId: a.activityID, RequestId: "unpause-response-failure", Identity: "test",
	}
	var injected atomic.Bool
	removeFault := env.InjectResponseFault(func(req, _ any, handlerErr error) error {
		frontendRequest, ok := req.(*workflowservice.UnpauseActivityExecutionRequest)
		if ok && handlerErr == nil && frontendRequest.GetRequestId() == request.GetRequestId() && injected.CompareAndSwap(false, true) {
			return serviceerror.NewInvalidArgument("injected response failure after unpause")
		}
		return nil
	})
	_, err := client.UnpauseActivityExecution(a.testContext(), request)
	require.ErrorContains(t, err, "injected response failure after unpause")
	removeFault()
	require.False(t, a.pendingActivityInfo(t).GetPaused(), "the unpause must have committed before the response failed")
	_, err = client.PauseActivityExecution(a.testContext(), &workflowservice.PauseActivityExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID,
		ActivityId: a.activityID, RequestId: "pause-after-response-failure", Identity: "test",
	})
	require.NoError(t, err)
	_, err = client.UnpauseActivityExecution(a.testContext(), request)
	require.NoError(t, err)
	require.True(t, a.pendingActivityInfo(t).GetPaused(), "replaying the committed request must not undo the later pause")
}

func (s *workflowActivityOperatorSuite) runChasmWorkflowUnpausePersistenceFailure() {
	t := s.T()
	var workflowID atomic.Pointer[string]
	var armed, injected atomic.Bool
	fault := testcore.InjectPersistenceFault(func(target config.FaultInjectionTarget) error {
		request, ok := target.Request.(*persistence.InternalUpdateWorkflowExecutionRequest)
		id := workflowID.Load()
		if ok && id != nil && request.UpdateWorkflowMutation.WorkflowID == *id && armed.CompareAndSwap(true, false) {
			injected.Store(true)
			return serviceerror.NewInvalidArgument("injected failure before workflow persistence")
		}
		return nil
	}, testcore.WithStore(config.ExecutionStoreName), testcore.WithMethod("UpdateWorkflowExecution"))
	env := newActivityParityEnv(t, fault)
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll, model.Pause})
	workflowID.Store(&a.workflowID)
	request := &workflowservice.UnpauseActivityExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID,
		ActivityId: a.activityID, RequestId: "unpause-persistence-failure", Identity: "test",
	}
	armed.Store(true)
	_, err := env.FrontendClient().UnpauseActivityExecution(a.testContext(), request)
	require.Error(t, err)
	require.True(t, injected.Load(), "the targeted workflow persistence failure must fire")
	require.True(t, a.pendingActivityInfo(t).GetPaused(), "a failed persistence write must leave the activity paused")
	_, err = env.FrontendClient().UnpauseActivityExecution(a.testContext(), request)
	require.NoError(t, err, "the same request must be retryable after its write failed")
	require.False(t, a.pendingActivityInfo(t).GetPaused())
	require.NoError(t, a.rpc(t, model.Complete), "the original worker token must remain valid")
}

// TestWorkflowPauseBlocksActivityDispatch checks dispatch to Matching itself, not only pickup.
func (s *workflowActivityOperatorSuite) runWorkflowPauseBlocksActivityDispatch() {
	t := s.T()
	env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.WorkflowPauseEnabled, true))
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{RetryPolicy: &commonpb.RetryPolicy{
		InitialInterval: durationpb.New(5 * time.Second), MaximumInterval: durationpb.New(5 * time.Second),
		BackoffCoefficient: 1, MaximumAttempts: 3,
	}}}
	a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll})

	dispatches := make(chan struct{}, 10)
	unregister := env.GetTestCluster().Host().GetGRPCFaultGenerator().RegisterRequestCallback(
		grpcfaults.Scope{NamespaceID: env.NamespaceID()},
		func(_ context.Context, _ string, req any) *grpcfaults.Outcome {
			if add, ok := req.(*matchingservice.AddActivityTaskRequest); ok && add.GetExecution().GetWorkflowId() == a.workflowID {
				select {
				case dispatches <- struct{}{}:
				default:
				}
			}
			return nil
		})
	defer unregister()

	client := env.FrontendClient()
	_, err := client.PauseWorkflowExecution(a.testContext(), &workflowservice.PauseWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: "pause-before-dispatch",
	})
	require.NoError(t, err)
	a.driveEvent(t, model.FailRetryably)
	deadline := a.pendingActivityInfo(t).GetNextAttemptScheduleTime().AsTime()
	// Keep the workflow paused beyond the retry deadline so the old dispatch task can be processed.
	select {
	case <-dispatches:
		t.Fatal("activity dispatched to Matching while workflow was paused")
	case <-time.After(time.Until(deadline) + 2*time.Second):
	}
	_, err = client.UnpauseWorkflowExecution(a.testContext(), &workflowservice.UnpauseWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: "resume-after-dispatch-deadline",
	})
	require.NoError(t, err)
	select {
	case <-dispatches:
	case <-time.After(20 * time.Second):
		t.Fatal("activity was not dispatched to Matching after workflow unpause")
	}
	a.driveEvent(t, model.BackoffElapses)
	a.driveEvent(t, model.Poll)
	a.driveEvent(t, model.Complete)
}

// TestWorkflowUnpauseKeepsOneScheduleToStartTimer inspects persisted CHASM logical tasks.
// Physical History timers can group multiple logical tasks and cannot establish this property.
func (s *workflowActivityOperatorSuite) runWorkflowUnpauseKeepsOneScheduleToStartTimer() {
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
				timeoutTask := &activitystatepb.ScheduleToStartTimeoutTask{}
				require.NoError(t, serialization.Decode(task.GetData(), timeoutTask))
				result = append(result, logicalTimer{
					path: path, version: task.GetVersionedTransition().GetNamespaceFailoverVersion(),
					transition: task.GetVersionedTransition().GetTransitionCount(), offset: task.GetVersionedTransitionOffset(),
					stamp: timeoutTask.GetStamp(), attemptStamp: attempt.GetStamp(), deadline: task.GetScheduledTime().AsTime(),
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

func (s *workflowActivityOperatorSuite) TestWorkflowActivityOptionsRejectInvalidTaskQueue() {
	for _, tc := range []struct {
		name    string
		handoff *activitypb.HandoffOptions
	}{
		{"MutableState", nil}, {"CHASM", &activitypb.HandoffOptions{}},
	} {
		s.Run(tc.name, func(s *workflowActivityOperatorSuite) {
			t := s.T()
			env := newActivityParityEnv(t)
			a := newWFADriver(t, env, activityConfig{MaxAttempts: 1, HandoffOptions: tc.handoff}).driveTrace(t, []model.Event{})
			validName := "valid-update-queue"
			req := &workflowservice.UpdateActivityOptionsRequest{
				Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID},
				Activity:        &workflowservice.UpdateActivityOptionsRequest_Id{Id: a.activityID},
				ActivityOptions: &activitypb.ActivityOptions{TaskQueue: &taskqueuepb.TaskQueue{Name: validName}},
				UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"task_queue.name"}},
			}
			response, err := env.FrontendClient().UpdateActivityOptions(a.testContext(), req)
			require.NoError(t, err)
			require.Equal(t, validName, response.GetActivityOptions().GetTaskQueue().GetName())
			require.Equal(t, validName, a.pendingActivityInfo(t).GetActivityOptions().GetTaskQueue().GetName())
			for _, invalidName := range []string{"", strings.Repeat("x", 10000), "/_sys/invalid"} {
				req.ActivityOptions.TaskQueue.Name = invalidName
				_, err = env.FrontendClient().UpdateActivityOptions(a.testContext(), req)
				require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
				require.Equal(t, validName, a.pendingActivityInfo(t).GetActivityOptions().GetTaskQueue().GetName())
			}
			req.UpdateMask = &fieldmaskpb.FieldMask{Paths: []string{"heartbeat_timeout"}}
			req.ActivityOptions.HeartbeatTimeout = durationpb.New(time.Minute)
			_, err = env.FrontendClient().UpdateActivityOptions(a.testContext(), req)
			require.NoError(t, err, "unselected task queue must not affect another field update")
			require.Equal(t, validName, a.pendingActivityInfo(t).GetActivityOptions().GetTaskQueue().GetName())
		})
	}
}

func (s *workflowActivityOperatorSuite) runChasmWorkflowPauseResumesDispatch() {
	t := s.T()
	env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.WorkflowPauseEnabled, true))
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).driveTrace(t, nil)
	client := env.FrontendClient()
	_, err := client.PauseWorkflowExecution(a.testContext(), &workflowservice.PauseWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID,
		RequestId: "pause-workflow", Identity: "test",
	})
	require.NoError(t, err)
	pollCtx, cancel := context.WithTimeout(a.testContext(), 3*time.Second)
	defer cancel()
	pausedTask, err := client.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue}, Identity: "test",
	})
	if err != nil {
		require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	}
	require.Empty(t, pausedTask.GetTaskToken(), "workflow pause must block new activity pickup")
	_, err = client.UnpauseWorkflowExecution(a.testContext(), &workflowservice.UnpauseWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID,
		RequestId: "unpause-workflow", Identity: "test",
	})
	require.NoError(t, err)
	a.driveEvent(t, model.Poll)
	a.driveEvent(t, model.Complete)
}

func (s *workflowActivityOperatorSuite) runWorkflowUnpauseRejectsPrePausePickup() {
	t := s.T()
	env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.WorkflowPauseEnabled, true))
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).driveTrace(t, nil)
	captured := make(chan *historyservice.RecordActivityTaskStartedRequest, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	var intercepted atomic.Bool
	remove := env.GetTestCluster().Host().GetGRPCFaultGenerator().RegisterRequestCallback(
		grpcfaults.Scope{NamespaceID: env.NamespaceID()},
		func(ctx context.Context, _ string, req any) *grpcfaults.Outcome {
			start, ok := req.(*historyservice.RecordActivityTaskStartedRequest)
			if !ok || start.GetWorkflowExecution().GetWorkflowId() != a.workflowID || !intercepted.CompareAndSwap(false, true) {
				return nil
			}
			captured <- common.CloneProto(start)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		})
	defer remove()
	type pollResult struct {
		task *workflowservice.PollActivityTaskQueueResponse
		err  error
	}
	result := make(chan pollResult, 1)
	pollCtx, cancel := context.WithTimeout(a.testContext(), 30*time.Second)
	defer cancel()
	go func() {
		task, err := env.FrontendClient().PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
			Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue}, Identity: "test",
		})
		result <- pollResult{task: task, err: err}
	}()
	var stale *historyservice.RecordActivityTaskStartedRequest
	select {
	case stale = <-captured:
	case <-time.After(15 * time.Second):
		t.Fatal("the original pickup did not reach History")
	}
	client := env.FrontendClient()
	_, err := client.PauseWorkflowExecution(a.testContext(), &workflowservice.PauseWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: "pause-before-stale-pickup",
	})
	require.NoError(t, err)
	_, err = client.UnpauseWorkflowExecution(a.testContext(), &workflowservice.UnpauseWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: "unpause-before-stale-pickup",
	})
	require.NoError(t, err)
	_, err = env.GetTestCluster().HistoryClient().RecordActivityTaskStarted(a.testContext(), stale)
	require.ErrorContains(t, err, "activity attempt stamp mismatch")
	releaseOnce.Do(func() { close(release) })
	select {
	case outcome := <-result:
		require.NoError(t, outcome.err)
		require.NotEmpty(t, outcome.task.GetTaskToken(), "the reissued task must be accepted")
		_, err = client.RespondActivityTaskCompleted(a.testContext(), &workflowservice.RespondActivityTaskCompletedRequest{
			Namespace: env.Namespace().String(), TaskToken: outcome.task.GetTaskToken(),
		})
		require.NoError(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("the reissued pickup did not reach the worker")
	}
}

func (s *workflowActivityOperatorSuite) runWorkflowUnpausePreservesChasmRetryDeadline() {
	t := s.T()
	env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.WorkflowPauseEnabled, true))
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{RetryPolicy: &commonpb.RetryPolicy{
		InitialInterval: durationpb.New(time.Hour), MaximumInterval: durationpb.New(time.Hour),
		BackoffCoefficient: 1, MaximumAttempts: 3,
	}}}
	a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll, model.FailRetryably})
	before := a.pendingActivityInfo(t)
	require.NotNil(t, before.GetNextAttemptScheduleTime())
	client := env.FrontendClient()
	_, err := client.PauseWorkflowExecution(a.testContext(), &workflowservice.PauseWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: "pause-retry-parent",
	})
	require.NoError(t, err)
	_, err = client.UnpauseWorkflowExecution(a.testContext(), &workflowservice.UnpauseWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: "unpause-retry-parent",
	})
	require.NoError(t, err)
	after := a.pendingActivityInfo(t)
	protorequire.ProtoEqual(t, before.GetNextAttemptScheduleTime(), after.GetNextAttemptScheduleTime())
	protorequire.ProtoEqual(t, before.GetCurrentRetryInterval(), after.GetCurrentRetryInterval())
}

func (s *workflowActivityOperatorSuite) runChasmActivityCompletionWhileWorkflowPaused() {
	t := s.T()
	env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.WorkflowPauseEnabled, true))
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll})
	client := env.FrontendClient()
	_, err := client.PauseWorkflowExecution(a.testContext(), &workflowservice.PauseWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID,
		RequestId: "pause-workflow", Identity: "test",
	})
	require.NoError(t, err)
	require.NoError(t, a.rpc(t, model.Complete), "the active worker token must survive workflow pause")
	description, err := client.DescribeWorkflowExecution(a.testContext(), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID},
	})
	require.NoError(t, err)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED, description.GetWorkflowExecutionInfo().GetStatus(), "activity completion must not unpause the workflow")
	_, err = client.UnpauseWorkflowExecution(a.testContext(), &workflowservice.UnpauseWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID,
		RequestId: "unpause-workflow", Identity: "test",
	})
	require.NoError(t, err)
	task, err := client.PollWorkflowTaskQueue(a.testContext(), &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue}, Identity: "test",
	})
	require.NoError(t, err)
	require.NotEmpty(t, task.GetTaskToken(), "workflow must wake after completion while paused")
}

func (s *workflowActivityOperatorSuite) TestChasmActivityTimeoutAfterHandoffDisabled() {
	t := s.T()
	env := newActivityParityEnv(t)
	cfg := activityConfig{MaxAttempts: 1, StartToClose: 5 * activityShortTimeout, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll})
	env.GetTestCluster().OverrideDynamicConfig(t, dynamicconfig.WorkflowActivityHandoffEnabled, []dynamicconfig.ConstrainedValue{{
		Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: false,
	}})
	a.driveEvent(t, model.StartToCloseElapses)
	timeout := a.timeoutInfo(t)
	require.True(t, timeout.terminal)
	require.Equal(t, enumspb.TIMEOUT_TYPE_START_TO_CLOSE, timeout.timeout)
	require.Nil(t, a.pendingActivityInfo(t))
}

func (s *workflowActivityOperatorSuite) runChasmActivityTimeoutWhileWorkflowPaused() {
	for _, tc := range []struct {
		name        string
		cfg         activityConfig
		trace       []model.Event
		elapsed     model.Event
		timeoutType enumspb.TimeoutType
	}{
		{name: "ScheduleToStart", cfg: activityConfig{MaxAttempts: 1, ScheduleToStart: 5 * activityShortTimeout, HandoffOptions: &activitypb.HandoffOptions{}},
			elapsed: model.ScheduleToStartElapses, timeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START},
		{name: "StartToClose", cfg: activityConfig{MaxAttempts: 1, StartToClose: 5 * activityShortTimeout, HandoffOptions: &activitypb.HandoffOptions{}},
			trace: []model.Event{model.Poll, model.Handoff}, elapsed: model.StartToCloseElapses, timeoutType: enumspb.TIMEOUT_TYPE_START_TO_CLOSE},
		{name: "StartToHandoff", cfg: activityConfig{MaxAttempts: 1, DisableStartToClose: true, HandoffOptions: &activitypb.HandoffOptions{
			StartToHandoffTimeout: durationpb.New(5 * activityShortTimeout), HandoffToCloseTimeout: durationpb.New(time.Hour), RetryPolicy: &commonpb.RetryPolicy{MaximumAttempts: 1}}},
			trace: []model.Event{model.Poll}, elapsed: model.StartToHandoffElapses, timeoutType: enumspb.TIMEOUT_TYPE_START_TO_HANDOFF},
		{name: "HandoffToClose", cfg: activityConfig{MaxAttempts: 1, DisableStartToClose: true, HandoffOptions: &activitypb.HandoffOptions{
			StartToHandoffTimeout: durationpb.New(time.Hour), HandoffToCloseTimeout: durationpb.New(5 * activityShortTimeout)}},
			trace: []model.Event{model.Poll, model.Handoff}, elapsed: model.HandoffToCloseElapses, timeoutType: enumspb.TIMEOUT_TYPE_HANDOFF_TO_CLOSE},
		{name: "ScheduleToClose", cfg: activityConfig{MaxAttempts: 1, StartToClose: time.Hour, ScheduleToClose: 5 * activityShortTimeout, HandoffOptions: &activitypb.HandoffOptions{}},
			trace: []model.Event{model.Poll, model.Handoff}, elapsed: model.ScheduleToCloseElapses, timeoutType: enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE},
		{name: "SubmissionHeartbeat", cfg: activityConfig{MaxAttempts: 1, StartToClose: time.Hour, HandoffOptions: &activitypb.HandoffOptions{
			HeartbeatTimeout: durationpb.New(5 * activityShortTimeout), RetryPolicy: &commonpb.RetryPolicy{MaximumAttempts: 1}}},
			trace: []model.Event{model.Poll}, elapsed: model.HeartbeatElapses, timeoutType: enumspb.TIMEOUT_TYPE_HEARTBEAT},
		{name: "CompletionHeartbeat", cfg: activityConfig{MaxAttempts: 1, StartToClose: time.Hour, HeartbeatTimeout: 5 * activityShortTimeout, HandoffOptions: &activitypb.HandoffOptions{}},
			trace: []model.Event{model.Poll, model.Handoff}, elapsed: model.HeartbeatElapses, timeoutType: enumspb.TIMEOUT_TYPE_HEARTBEAT},
	} {
		s.Run(tc.name, func(s *workflowActivityOperatorSuite) {
			t := s.T()
			env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.WorkflowPauseEnabled, true))
			a := newWFADriver(t, env, tc.cfg).driveTrace(t, tc.trace)
			_, err := env.FrontendClient().PauseWorkflowExecution(a.testContext(), &workflowservice.PauseWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: "pause-before-activity-timeout",
			})
			require.NoError(t, err)
			a.driveEvent(t, tc.elapsed)
			timeout := a.timeoutInfo(t)
			require.True(t, timeout.terminal)
			require.Equal(t, tc.timeoutType, timeout.timeout)
			require.Nil(t, a.pendingActivityInfo(t), "a timed-out activity must not remain pending")
			attrs := a.terminalEvent().GetActivityTaskTimedOutEventAttributes()
			require.NotNil(t, attrs)
			fields := attrs.ProtoReflect().Descriptor().Fields()
			for i := 0; i < fields.Len(); i++ {
				require.NotContains(t, string(fields.Get(i).Name()), "handoff")
			}
		})
	}
}

func (s *workflowActivityOperatorSuite) runWorkflowUnpauseDoesNotRedispatchStartedChasmActivity() {
	for _, tc := range []struct {
		name            string
		cancelRequested bool
	}{{name: "Started"}, {name: "CancelRequested", cancelRequested: true}} {
		s.Run(tc.name, func(s *workflowActivityOperatorSuite) {
			t := s.T()
			env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.WorkflowPauseEnabled, true))
			cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{}}
			a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll})
			if tc.cancelRequested {
				a.driveEvent(t, model.RequestCancel)
			}
			client := env.FrontendClient()
			_, err := client.PauseWorkflowExecution(a.testContext(), &workflowservice.PauseWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: "pause-started-parent",
			})
			require.NoError(t, err)
			_, err = client.UnpauseWorkflowExecution(a.testContext(), &workflowservice.UnpauseWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: "unpause-started-parent",
			})
			require.NoError(t, err)
			pollCtx, cancel := context.WithTimeout(a.testContext(), 3*time.Second)
			defer cancel()
			task, err := client.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
				Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue}, Identity: "test",
			})
			if err != nil {
				require.Equal(t, codes.DeadlineExceeded, status.Code(err))
			}
			require.Empty(t, task.GetTaskToken(), "workflow unpause must not redispatch a running attempt")
			if tc.cancelRequested {
				require.NoError(t, a.rpc(t, model.RespondCanceled), "the original worker token must remain usable")
			} else {
				require.NoError(t, a.rpc(t, model.Complete), "the original worker token must remain usable")
			}
		})
	}
}

func (s *workflowActivityOperatorSuite) runWorkflowUnpauseKeepsIndividuallyPausedChasmActivity() {
	t := s.T()
	env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.WorkflowPauseEnabled, true))
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).driveTrace(t, nil)
	activityPauseListed := func() bool {
		t.Helper()
		description, err := env.FrontendClient().DescribeWorkflowExecution(a.testContext(), &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID},
		})
		require.NoError(t, err)
		entry := description.GetWorkflowExecutionInfo().GetSearchAttributes().GetIndexedFields()[sadefs.TemporalPauseInfo]
		if entry == nil {
			return false
		}
		var entries []string
		require.NoError(t, payload.Decode(entry, &entries))
		return slices.Contains(entries, "property:activityType="+env.Tv().ActivityType().GetName())
	}
	require.NoError(t, a.rpc(t, model.Pause))
	require.True(t, a.pendingActivityInfo(t).GetPaused())
	require.True(t, activityPauseListed(), "the paused CHASM activity must appear in the search attribute")
	client := env.FrontendClient()
	_, err := client.PauseWorkflowExecution(a.testContext(), &workflowservice.PauseWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: "pause-parent",
	})
	require.NoError(t, err)
	_, err = client.UnpauseWorkflowExecution(a.testContext(), &workflowservice.UnpauseWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: "unpause-parent",
	})
	require.NoError(t, err)
	require.True(t, a.pendingActivityInfo(t).GetPaused(), "unpausing the workflow must not unpause the activity")
	require.True(t, activityPauseListed(), "workflow unpause must preserve the activity pause entry")
	require.NoError(t, a.rpc(t, model.Unpause))
	require.False(t, a.pendingActivityInfo(t).GetPaused())
	require.False(t, activityPauseListed(), "activity unpause must remove the activity pause entry")
	a.driveEvent(t, model.Poll)
	a.driveEvent(t, model.Complete)
}

func (s *workflowActivityOperatorSuite) TestMixedOwnerPendingActivityLimit() {
	t := s.T()
	env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.NumPendingActivitiesLimitError, 2), testcore.WithDisableTestloggerFailure())
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).startRawWorkflow(t, cfg)
	client := env.FrontendClient()
	execution := &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID}
	schedule := func(id string) error {
		t.Helper()
		_, err := client.SignalWorkflowExecution(a.testContext(), &workflowservice.SignalWorkflowExecutionRequest{
			Namespace: env.Namespace().String(), WorkflowExecution: execution, SignalName: "schedule-" + id,
		})
		require.NoError(t, err)
		task, err := client.PollWorkflowTaskQueue(a.testContext(), &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue}, Identity: "test",
		})
		require.NoError(t, err)
		require.NotEmpty(t, task.GetTaskToken())
		_, err = client.RespondWorkflowTaskCompleted(a.testContext(), &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(), Commands: []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId: id, ActivityType: env.Tv().ActivityType(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue},
					StartToCloseTimeout: durationpb.New(time.Minute),
				}},
			}},
		})
		return err
	}
	require.NoError(t, schedule("legacy"))
	description, err := client.DescribeWorkflowExecution(a.testContext(), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	require.Len(t, description.GetPendingActivities(), 2)
	require.ErrorContains(t, schedule("over-limit"), "PendingActivitiesLimitExceeded")
	history, err := client.GetWorkflowExecutionHistory(a.testContext(), &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	foundLimit := false
	for _, event := range history.GetHistory().GetEvents() {
		if event.GetWorkflowTaskFailedEventAttributes().GetCause() == enumspb.WORKFLOW_TASK_FAILED_CAUSE_PENDING_ACTIVITIES_LIMIT_EXCEEDED {
			foundLimit = true
		}
	}
	require.True(t, foundLimit, "legacy and CHASM activities must share the pending activity limit")
	description, err = client.DescribeWorkflowExecution(a.testContext(), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	require.Len(t, description.GetPendingActivities(), 2)
}

func (s *workflowActivityOperatorSuite) TestCompletionTransactionSizeLimit() {
	for _, tc := range []struct {
		name  string
		chasm bool
	}{{name: "WorkflowActivity"}, {name: "ChasmWorkflowActivity", chasm: true}} {
		s.Run(tc.name, func(s *workflowActivityOperatorSuite) {
			t := s.T()
			env := newActivityParityEnv(t,
				testcore.WithDynamicConfig(dynamicconfig.TransactionSizeLimit, 4096),
				testcore.WithDisableTestloggerFailure(),
			)
			cfg := activityConfig{MaxAttempts: 1}
			if tc.chasm {
				cfg.HandoffOptions = &activitypb.HandoffOptions{}
			}
			a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll})
			_, err := env.FrontendClient().RespondActivityTaskCompleted(s.Context(), &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: a.taskResponse().GetTaskToken(),
				Result: payloads.EncodeBytes(make([]byte, 10*1024)),
			})
			require.ErrorContains(t, err, "transaction size", "a completion larger than the persistence transaction limit must not be accepted")
			require.NotNil(t, a.pendingActivityInfo(t), "the rejected completion must not partially close the activity")
			require.NoError(t, a.rpc(t, model.Complete), "the original worker token must remain valid after the rejected completion")
		})
	}
}
