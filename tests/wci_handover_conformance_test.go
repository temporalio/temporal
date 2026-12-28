package tests

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/handover"
	"go.temporal.io/auto-scaled-workers/wci/handover/handovertest"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/server/chasm/lib/workercontroller"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type WCIHandoverConformanceSuite struct {
	parallelsuite.Suite[*WCIHandoverConformanceSuite]
}

func TestWCIHandoverConformanceSuite(t *testing.T) {
	parallelsuite.Run(t, &WCIHandoverConformanceSuite{})
}

// A pending run aborts itself this long after prepare; short, so the deadline clause doesn't wait long.
const conformancePendingTTL = 5 * time.Second

// workflowHarness drives the CHASM-to-workflow target against a real WCI workflow, one per clause.
type workflowHarness struct {
	env        *testcore.TestEnv
	target     handover.Target[workercontroller.WorkflowTargetRequest]
	build      string
	workflowID string
}

func (w *workflowHarness) request(t *testing.T, token string, taskAdds int) workercontroller.WorkflowTargetRequest {
	ns, nsID := w.env.Namespace().String(), w.env.NamespaceID().String()
	start, err := workercontroller.WorkflowStartRequest(nsID, ns, w.workflowID, primitives.PerNSWorkerTaskQueue, &iface.WorkerControllerInstanceWorkflowArgs{
		NamespaceName: ns, NamespaceId: nsID, DeploymentName: "dep", BuildId: w.build,
		State: &iface.WorkerControllerInstanceLocalState{Spec: &iface.WorkerControllerInstanceSpec{
			ScalingGroupSpecs: map[string]iface.ScalingGroupSpec{"g": {
				TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
				Compute:   iface.ComputeProviderSpec{ProviderType: iface.ComputeProviderTypeTestInvoke},
				Scaling:   &iface.ScalingAlgorithmSpec{ScalingAlgorithm: iface.ScalingAlgorithmNoSync},
			}},
		}},
		PendingMigration: &iface.PendingMigration{Token: token, ExpireTime: timestamppb.New(time.Now().Add(conformancePendingTTL))},
	})
	require.NoError(t, err)
	queue := make([]*iface.SignalTaskAddRequest, taskAdds)
	for i := range queue {
		queue[i] = &iface.SignalTaskAddRequest{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}
	}
	return workercontroller.WorkflowTargetRequest{
		Start: start, NamespaceID: nsID, Namespace: ns, WorkflowID: w.workflowID, Token: token, TaskAdds: queue,
	}
}

func (w *workflowHarness) Prepare(t *testing.T, token string) (handover.Outcome, error) {
	return w.target.Prepare(t.Context(), w.request(t, token, 0))
}

func (w *workflowHarness) Activate(t *testing.T, token string, taskAdds int) (handover.Outcome, error) {
	return w.target.Activate(t.Context(), w.request(t, token, taskAdds))
}

func (w *workflowHarness) Abort(t *testing.T, token string) (handover.Outcome, error) {
	return w.target.Abort(t.Context(), w.request(t, token, 0))
}

func (w *workflowHarness) running(t *testing.T) bool {
	resp, err := w.env.SdkClient().DescribeWorkflow(t.Context(), w.workflowID, "")
	require.NoError(t, err)
	return resp.RawResponse.GetWorkflowExecutionInfo().GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
}

func (w *workflowHarness) PassDeadline(t *testing.T) {
	await.RequireTrue(t, func() bool { return !w.running(t) }, await.Timeout(3*conformancePendingTTL), await.PollFixed(200*time.Millisecond),
		await.Messagef("the pending run completes at its expiry"))
}

func (w *workflowHarness) Delete(t *testing.T) {
	handle, err := w.env.SdkClient().UpdateWorkflow(t.Context(), sdkclient.UpdateWorkflowOptions{
		WorkflowID: w.workflowID, UpdateName: iface.DeleteWorkerControllerInstance,
		Args:         []any{&iface.DeleteWorkerControllerInstanceRequest{}},
		WaitForStage: sdkclient.WorkflowUpdateStageCompleted,
	})
	require.NoError(t, err)
	require.NoError(t, handle.Get(t.Context(), nil))
	await.RequireTrue(t, func() bool { return !w.running(t) }, await.Timeout(10*time.Second), await.PollFixed(100*time.Millisecond))
}

// Live: running and past its pending wait, which is when it registers its queries.
func (w *workflowHarness) Live(t *testing.T) bool {
	if !w.running(t) {
		return false
	}
	_, err := w.env.SdkClient().QueryWorkflow(t.Context(), w.workflowID, "", iface.QueryDescribeWorkerControllerInstance)
	return err == nil
}

func (w *workflowHarness) AppliedTaskAdds(t *testing.T) int {
	var resp iface.CHASMTaskAddsResponse
	await.RequireTrue(t, func() bool {
		value, err := w.env.SdkClient().QueryWorkflow(t.Context(), w.workflowID, "", iface.QueryCHASMTaskAdds)
		return err == nil && value.Get(&resp) == nil
	}, await.Timeout(10*time.Second), await.PollFixed(100*time.Millisecond))
	return resp.Applied
}

func (s *WCIHandoverConformanceSuite) TestWorkflowTargetConformance() {
	env := testcore.NewEnv(s.T(),
		testcore.WithWorkerService("runs the WCI workflow"),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabled, true),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabledComputeProviders, []string{string(iface.ComputeProviderTypeTestInvoke)}),
	)
	handovertest.Run(s.T(), func(t *testing.T) handovertest.Harness {
		build := "b-" + uuid.NewString()[:8]
		return &workflowHarness{
			env:        env,
			target:     workercontroller.NewWorkflowTarget(env.GetTestCluster().HistoryClient()),
			build:      build,
			workflowID: wciclient.GenerateWorkerControllerInstanceWorkflowID(&deploymentpb.WorkerDeploymentVersion{DeploymentName: "dep", BuildId: build}),
		}
	})
}
