package tests

import (
	"context"
	"time"

	"github.com/stretchr/testify/require"
	activitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/chasm/lib/activity/model"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

// TestWorkflowPauseBlocksActivityDispatch checks dispatch to Matching itself, not only pickup.
func (s *activityParityTestSuite) TestWorkflowPauseBlocksActivityDispatch() {
	t := s.T()
	env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.WorkflowPauseEnabled, true))
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{RetryPolicy: &commonpb.RetryPolicy{
		InitialInterval: durationpb.New(5 * time.Second), MaximumInterval: durationpb.New(5 * time.Second),
		BackoffCoefficient: 1, MaximumAttempts: 3,
	}}}
	a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll, model.FailRetryably})
	deadline := a.pendingActivityInfo(t).GetNextAttemptScheduleTime().AsTime()
	require.Positive(t, time.Until(deadline), "retry must still be waiting before the workflow is paused")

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
	require.Positive(t, time.Until(deadline), "workflow pause must finish before retry dispatch is due")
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
