package tests

import (
	"sync/atomic"

	"github.com/stretchr/testify/require"
	activitypb "go.temporal.io/api/activity/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm/lib/activity"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

func (s *standaloneActivityTestSuite) TestHandoffPersistenceFailure() {
	t := s.T()
	var activityID atomic.Pointer[string]
	var armed, injected atomic.Bool
	fault := testcore.InjectPersistenceFault(func(target config.FaultInjectionTarget) error {
		request, ok := target.Request.(*persistence.InternalUpdateWorkflowExecutionRequest)
		id := activityID.Load()
		if ok && id != nil && request.UpdateWorkflowMutation.WorkflowID == *id && armed.CompareAndSwap(true, false) {
			injected.Store(true)
			return serviceerror.NewInvalidArgument("injected handoff persistence failure")
		}
		return nil
	}, testcore.WithStore(config.ExecutionStoreName), testcore.WithMethod("UpdateWorkflowExecution"))
	env := s.newTestEnv(fault)
	ctx := s.Context()
	id := env.Tv().ActivityID()
	start, err := env.FrontendClient().StartActivityExecution(ctx, &workflowservice.StartActivityExecutionRequest{
		Namespace: env.Namespace().String(), ActivityId: id, ActivityType: env.Tv().ActivityType(),
		TaskQueue: env.Tv().TaskQueue(), Identity: env.Tv().WorkerIdentity(), Input: defaultInput,
		StartToCloseTimeout: durationpb.New(defaultStartToCloseTimeout), RequestId: env.Tv().RequestID(),
		HandoffOptions: &activitypb.HandoffOptions{},
	})
	require.NoError(t, err)
	task := env.pollActivityTaskAndValidate(ctx, t, id, env.Tv().TaskQueue().GetName(), start.GetRunId())
	activityID.Store(&id)
	readState := &persistence.GetWorkflowExecutionRequest{
		ShardID:     common.WorkflowIDToHistoryShard(env.NamespaceID().String(), id, env.GetTestClusterConfig().HistoryConfig.NumHistoryShards),
		NamespaceID: env.NamespaceID().String(), WorkflowID: id, RunID: start.GetRunId(), ArchetypeID: activity.ArchetypeID,
	}
	before, err := env.GetTestCluster().ExecutionManager().GetWorkflowExecution(ctx, readState)
	require.NoError(t, err)
	capture := env.StartNamespaceMetricCapture()
	request := &workflowservice.RespondActivityTaskHandoffRequest{Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken()}
	armed.Store(true)
	_, err = env.FrontendClient().RespondActivityTaskHandoff(ctx, request)
	require.ErrorContains(t, err, "injected handoff persistence failure")
	require.True(t, injected.Load(), "the targeted persistence fault must fire")
	after, err := env.GetTestCluster().ExecutionManager().GetWorkflowExecution(ctx, readState)
	require.NoError(t, err)
	beforeNodes := before.State.ChasmNodes
	afterNodes := after.State.ChasmNodes
	require.NotEmpty(t, beforeNodes)
	require.Len(t, afterNodes, len(beforeNodes))
	for key, node := range beforeNodes {
		protorequire.ProtoEqual(t, node, afterNodes[key])
	}
	require.Empty(t, capture.Metric(metrics.ActivityHandoff.Name()))
	_, err = env.FrontendClient().RespondActivityTaskHandoff(ctx, request)
	require.NoError(t, err)
	describe, err := env.FrontendClient().DescribeActivityExecution(ctx, &workflowservice.DescribeActivityExecutionRequest{
		Namespace: env.Namespace().String(), ActivityId: id, RunId: start.GetRunId(),
	})
	require.NoError(t, err)
	require.True(t, describe.GetInfo().GetHandedOff())
	require.Len(t, capture.Metric(metrics.ActivityHandoff.Name()), 1)
	_, err = env.FrontendClient().RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(), Result: defaultResult,
	})
	require.NoError(t, err)
}
