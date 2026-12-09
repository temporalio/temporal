package tests

import (
	"context"
	"slices"
	"sync"

	"github.com/stretchr/testify/require"
	activitypb "go.temporal.io/api/activity/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"google.golang.org/protobuf/types/known/durationpb"
)

func (s *standaloneActivityTestSuite) TestHandoffCompletionOrder() {
	for _, first := range []string{"handoff", "completion"} {
		s.Run(first, func(s *standaloneActivityTestSuite) {
			t := s.T()
			env := s.newTestEnv()
			ctx := s.Context()
			id := env.Tv().ActivityID()
			start, err := env.FrontendClient().StartActivityExecution(ctx, &workflowservice.StartActivityExecutionRequest{
				Namespace: env.Namespace().String(), ActivityId: id, ActivityType: env.Tv().ActivityType(),
				TaskQueue: env.Tv().TaskQueue(), Identity: env.Tv().WorkerIdentity(), Input: defaultInput,
				StartToCloseTimeout: durationpb.New(defaultStartToCloseTimeout), RequestId: env.Tv().RequestID(), HandoffOptions: &activitypb.HandoffOptions{},
			})
			require.NoError(t, err)
			token := env.pollActivityTaskAndValidate(ctx, t, id, env.Tv().TaskQueue().GetName(), start.GetRunId()).GetTaskToken()
			arrived := make(chan string, 2)
			handoffGate, completionGate := make(chan struct{}), make(chan struct{})
			var handoffOnce, completionOnce sync.Once
			releaseHandoff := func() { handoffOnce.Do(func() { close(handoffGate) }) }
			releaseCompletion := func() { completionOnce.Do(func() { close(completionGate) }) }
			t.Cleanup(func() { releaseHandoff(); releaseCompletion() })
			remove := env.GetTestCluster().Host().GetGRPCFaultGenerator().RegisterRequestCallback(grpcfaults.Scope{NamespaceName: env.Namespace()},
				func(ctx context.Context, _ string, req any) *grpcfaults.Outcome {
					var name string
					var gate <-chan struct{}
					switch request := req.(type) {
					case *workflowservice.RespondActivityTaskHandoffRequest:
						if !slices.Equal(request.GetTaskToken(), token) {
							return nil
						}
						name, gate = "handoff", handoffGate
					case *workflowservice.RespondActivityTaskCompletedRequest:
						if !slices.Equal(request.GetTaskToken(), token) {
							return nil
						}
						name, gate = "completion", completionGate
					default:
						return nil
					}
					arrived <- name
					select {
					case <-gate:
					case <-ctx.Done():
					}
					return nil
				})
			defer remove()
			handoffResult, completionResult := make(chan error, 1), make(chan error, 1)
			go func() {
				_, err := env.FrontendClient().RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{Namespace: env.Namespace().String(), TaskToken: token})
				handoffResult <- err
			}()
			go func() {
				_, err := env.FrontendClient().RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{Namespace: env.Namespace().String(), TaskToken: token, Result: defaultResult})
				completionResult <- err
			}()
			seen := map[string]bool{}
			for len(seen) < 2 {
				select {
				case name := <-arrived:
					seen[name] = true
				case <-ctx.Done():
					t.Fatal("both requests did not reach the server")
				}
			}
			if first == "handoff" {
				releaseHandoff()
				require.NoError(t, <-handoffResult)
				releaseCompletion()
				require.NoError(t, <-completionResult)
			} else {
				releaseCompletion()
				require.NoError(t, <-completionResult)
				releaseHandoff()
				require.ErrorAs(t, <-handoffResult, new(*serviceerror.NotFound))
			}
			describe, err := env.FrontendClient().DescribeActivityExecution(ctx, &workflowservice.DescribeActivityExecutionRequest{Namespace: env.Namespace().String(), ActivityId: id, RunId: start.GetRunId()})
			require.NoError(t, err)
			require.Equal(t, enumspb.ACTIVITY_EXECUTION_STATUS_COMPLETED, describe.GetInfo().GetStatus())
			require.False(t, describe.GetInfo().GetHandedOff())
			if first == "handoff" {
				require.NotNil(t, describe.GetInfo().GetHandoffTime())
			} else {
				require.Nil(t, describe.GetInfo().GetHandoffTime())
			}
		})
	}
}
