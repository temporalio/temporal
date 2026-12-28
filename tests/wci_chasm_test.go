package tests

import (
	"testing"
	"time"

	"github.com/google/uuid"
	computepb "go.temporal.io/api/compute/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm/lib/workercontroller"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/service/worker/workerdeployment"
	"go.temporal.io/server/tests/testcore"
)

type WCIChasmSuite struct {
	parallelsuite.Suite[*WCIChasmSuite]
}

func TestWCIChasmSuite(t *testing.T) {
	parallelsuite.Run(t, &WCIChasmSuite{})
}

func wciTestInvokeComputeConfig() *computepb.ComputeConfig {
	return &computepb.ComputeConfig{ScalingGroups: map[string]*computepb.ComputeConfigScalingGroup{
		"default": {
			Provider: &computepb.ComputeProvider{Type: string(iface.ComputeProviderTypeTestInvoke)},
			Scaler:   &computepb.ComputeScaler{Type: string(iface.ScalingAlgorithmNoSync)},
		},
	}}
}

// CHASM WCIs count towards the namespace's instance limit: with one running on CHASM and a limit of one, creating a
// second version fails.
func (s *WCIChasmSuite) TestInstanceLimitCountsCHASM() {
	env := testcore.NewEnv(s.T(),
		testcore.WithWorkerService("WCI creation from the version workflow"),
		testcore.WithDynamicConfig(dynamicconfig.MatchingDeploymentWorkflowVersion, int(workerdeployment.VersionDataRevisionNumber)),
		testcore.WithDynamicConfig(dynamicconfig.FrontendGlobalNamespaceNamespaceReplicationInducingAPIsRPS, 1000),
		testcore.WithDynamicConfig(dynamicconfig.FrontendMaxNamespaceNamespaceReplicationInducingAPIsBurstRatioPerInstance, 1),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabled, true),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabledComputeProviders, []string{string(iface.ComputeProviderTypeTestInvoke)}),
		// Nothing runs in history by default.
		testcore.WithDynamicConfig(workercontroller.InProcessComputeProviders, []string{string(iface.ComputeProviderTypeTestInvoke)}),
		testcore.WithDynamicConfig(wciclient.WorkerControllerMaxInstances, 1),
		testcore.WithDynamicConfig(wciclient.WorkerControllerCHASMRoutingEnabled, true),
		testcore.WithDynamicConfig(wciclient.WorkerControllerCHASMCreationEnabled, true),
		testcore.WithDynamicConfig(wciclient.WorkerControllerCHASMCreationRolloutPercent, 100),
	)
	ctx := s.Context()
	sdk := env.SdkClient()
	ns := env.Namespace().String()
	chasmClient := env.GetTestCluster().WCIClient()
	deploymentName := "wcil-" + uuid.NewString()[:8]
	_, err := sdk.WorkflowService().CreateWorkerDeployment(ctx, &workflowservice.CreateWorkerDeploymentRequest{
		Namespace: ns, DeploymentName: deploymentName, RequestId: uuid.NewString(),
	})
	s.NoError(err)
	create := func(buildID string) (string, error) {
		version := &deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: buildID}
		_, err := sdk.WorkflowService().CreateWorkerDeploymentVersion(ctx, &workflowservice.CreateWorkerDeploymentVersionRequest{
			Namespace: ns, DeploymentVersion: version, ComputeConfig: wciTestInvokeComputeConfig(), RequestId: uuid.NewString(),
		})
		return wciclient.GenerateWorkerControllerInstanceWorkflowID(version), err
	}
	onCHASM := func(instanceID string) bool {
		_, err := chasmClient.DescribeWorkerControllerInstance(ctx, &workercontrollerpb.DescribeWorkerControllerInstanceRequest{
			NamespaceId: env.NamespaceID().String(), InstanceId: instanceID,
		})
		return err == nil
	}

	first, err := create("b1")
	s.NoError(err, "first create")
	s.AwaitTrue(func() bool { return onCHASM(first) }, await.Timeout(30*time.Second), await.Messagef("first WCI created on CHASM"))
	// The count reads visibility, which trails the create.
	s.AwaitTrue(func() bool {
		resp, err := env.GetTestCluster().AdminClient().ListWorkerControllerInstances(ctx, &adminservice.ListWorkerControllerInstancesRequest{
			Namespace: ns, Query: workercontroller.RunningListQuery,
		})
		s.NoError(err)
		return len(resp.GetInstances()) == 1
	}, await.Timeout(30*time.Second), await.Messagef("first WCI visible"))

	second, err := create("b2")
	var exhausted *serviceerror.ResourceExhausted
	s.ErrorAs(err, &exhausted, "second create")
	s.Contains(err.Error(), "reached maximum worker controller instances")
	s.False(onCHASM(second))
}

// The admin list covers both backends: a workflow-backed WCI and a CHASM-backed one in one namespace.
func (s *WCIChasmSuite) TestAdminListCoversBothBackends() {
	env := testcore.NewEnv(s.T(),
		testcore.WithWorkerService("WCI workflow backend and worker deployment workflows"),
		testcore.WithDynamicConfig(dynamicconfig.MatchingDeploymentWorkflowVersion, int(workerdeployment.VersionDataRevisionNumber)),
		testcore.WithDynamicConfig(dynamicconfig.FrontendGlobalNamespaceNamespaceReplicationInducingAPIsRPS, 1000),
		testcore.WithDynamicConfig(dynamicconfig.FrontendMaxNamespaceNamespaceReplicationInducingAPIsBurstRatioPerInstance, 1),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabled, true),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabledComputeProviders, []string{string(iface.ComputeProviderTypeTestInvoke)}),
		// Nothing runs in history by default.
		testcore.WithDynamicConfig(workercontroller.InProcessComputeProviders, []string{string(iface.ComputeProviderTypeTestInvoke)}),
		testcore.WithDynamicConfig(wciclient.WorkerControllerCHASMRoutingEnabled, true),
	)
	ctx := s.Context()
	sdk := env.SdkClient()
	ns := env.Namespace().String()
	deploymentName := "wcil-" + uuid.NewString()[:8]
	_, err := sdk.WorkflowService().CreateWorkerDeployment(ctx, &workflowservice.CreateWorkerDeploymentRequest{
		Namespace: ns, DeploymentName: deploymentName, RequestId: uuid.NewString(),
	})
	s.NoError(err)
	// The creation gate is closed, so this one is a workflow.
	workflowVersion := &deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: "wf"}
	_, err = sdk.WorkflowService().CreateWorkerDeploymentVersion(ctx, &workflowservice.CreateWorkerDeploymentVersionRequest{
		Namespace: ns, DeploymentVersion: workflowVersion, ComputeConfig: wciTestInvokeComputeConfig(), RequestId: uuid.NewString(),
	})
	s.NoError(err)
	chasmID := "wci-list-" + uuid.NewString()[:8]
	_, err = env.GetTestCluster().WCIClient().UpdateWorkerControllerInstance(ctx, &workercontrollerpb.UpdateWorkerControllerInstanceRequest{
		NamespaceId: env.NamespaceID().String(), InstanceId: chasmID, DeploymentName: deploymentName, BuildId: "chasm", Identity: "test",
		UpsertScalingGroups: map[string]*workercontrollerpb.ScalingGroupSpecUpdate{"g": {Spec: &workercontrollerpb.ScalingGroupSpec{
			TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
			Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: string(iface.ComputeProviderTypeTestInvoke)},
			Scaling:   &workercontrollerpb.ScalingAlgorithmSpec{ScalingAlgorithm: string(iface.ScalingAlgorithmNoSync)},
		}}},
	})
	s.NoError(err)

	workflowID := wciclient.GenerateWorkerControllerInstanceWorkflowID(workflowVersion)
	listed := func() map[string]string {
		backends := map[string]string{}
		var token []byte
		for {
			resp, err := env.GetTestCluster().AdminClient().ListWorkerControllerInstances(ctx, &adminservice.ListWorkerControllerInstancesRequest{
				Namespace: ns, PageSize: 1, NextPageToken: token,
			})
			s.NoError(err)
			for _, instance := range resp.GetInstances() {
				backends[instance.GetInstanceId()] = instance.GetBackend()
			}
			if token = resp.GetNextPageToken(); len(token) == 0 {
				return backends
			}
		}
	}
	s.AwaitTrue(func() bool {
		backends := listed()
		return backends[workflowID] == "workflow" && backends[chasmID] == "chasm"
	}, await.Timeout(30*time.Second), await.Messagef("both WCIs listed with their backend"))
}
