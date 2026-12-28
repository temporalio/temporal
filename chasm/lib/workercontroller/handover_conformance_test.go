package workercontroller_test

import (
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/auto-scaled-workers/wci/handover"
	"go.temporal.io/auto-scaled-workers/wci/handover/handovertest"
	"go.temporal.io/auto-scaled-workers/wci/workflow"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/chasm/lib/workercontroller"
	"go.temporal.io/server/chasm/lib/workercontroller/controllerclient"
)

// chasmHarness drives the workflow-to-CHASM target, through controllerclient, against the real CHASM engine.
type chasmHarness struct {
	env    *workercontroller.ConformanceEnv
	target handover.Target[*workflow.CHASMMigrationRequest]
}

func (c *chasmHarness) request(token string, taskAdds int) *workflow.CHASMMigrationRequest {
	queue := make([]*iface.SignalTaskAddRequest, taskAdds)
	for i := range queue {
		queue[i] = &iface.SignalTaskAddRequest{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}
	}
	return &workflow.CHASMMigrationRequest{
		Args: &iface.WorkerControllerInstanceWorkflowArgs{
			NamespaceId: workercontroller.ConformanceNamespaceID, DeploymentName: "dep", BuildId: "build",
			State: &iface.WorkerControllerInstanceLocalState{Spec: &iface.WorkerControllerInstanceSpec{
				ScalingGroupSpecs: map[string]iface.ScalingGroupSpec{"g": {
					TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
					Compute:   iface.ComputeProviderSpec{ProviderType: iface.ComputeProviderTypeTestInvoke},
				}},
			}},
		},
		Token:           token,
		PendingTaskAdds: queue,
	}
}

func (c *chasmHarness) Prepare(_ *testing.T, token string) (handover.Outcome, error) {
	return c.target.Prepare(c.env.Context(), c.request(token, 0))
}

func (c *chasmHarness) Activate(_ *testing.T, token string, taskAdds int) (handover.Outcome, error) {
	return c.target.Activate(c.env.Context(), c.request(token, taskAdds))
}

func (c *chasmHarness) Abort(_ *testing.T, token string) (handover.Outcome, error) {
	return c.target.Abort(c.env.Context(), c.request(token, 0))
}

func (c *chasmHarness) PassDeadline(t *testing.T)        { c.env.PassDeadline(t) }
func (c *chasmHarness) Delete(t *testing.T)              { c.env.Delete(t) }
func (c *chasmHarness) Live(t *testing.T) bool           { return c.env.Live(t) }
func (c *chasmHarness) AppliedTaskAdds(t *testing.T) int { return c.env.AppliedTaskAdds(t) }

func TestCHASMTargetConformance(t *testing.T) {
	handovertest.Run(t, func(t *testing.T) handovertest.Harness {
		env := workercontroller.NewConformanceEnv(t)
		client := controllerclient.New(controllerclient.Params{Service: env.Service()})
		return &chasmHarness{env: env, target: workflow.NewCHASMTarget(client, func() time.Duration { return time.Minute })}
	})
}
