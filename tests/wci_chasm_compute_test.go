package tests

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/computeservice"
	computeprovider "go.temporal.io/auto-scaled-workers/wci/workflow/compute_provider"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/api/workercontrollerservice/v1"
	"go.temporal.io/server/chasm/lib/workercontroller"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/tests/testcore"
	tdbgcli "go.temporal.io/server/tools/tdbg"
	"go.temporal.io/server/tools/tdbg/tdbgtest"
)

type WCIChasmComputeSuite struct {
	parallelsuite.Suite[*WCIChasmComputeSuite]
}

func TestWCIChasmComputeSuite(t *testing.T) {
	parallelsuite.Run(t, &WCIChasmComputeSuite{})
}

// overlapTracker holds each invoke briefly and records how many ran at once.
type overlapTracker struct {
	running, peak, done atomic.Int64
}

func (o *overlapTracker) ObserveProviderInvoke(_ computeprovider.RequestContext, action string) {
	if action != "invoke" {
		return
	}
	n := o.running.Add(1)
	for {
		p := o.peak.Load()
		if n <= p || o.peak.CompareAndSwap(p, n) {
			break
		}
	}
	time.Sleep(200 * time.Millisecond) //nolint:forbidigo // keeps the invoke in flight so overlaps show
	o.running.Add(-1)
	o.done.Add(1)
}

// The outbound queue's group limiter caps provider calls per namespace and destination; the client adds no
// cap of its own, so a limit of 1 runs one namespace's invokes one at a time and all of them complete.
func (s *WCIChasmComputeSuite) TestGroupLimiterSerializesInvokes() {
	env := testcore.NewEnv(s.T(),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabled, true),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabledComputeProviders, []string{string(iface.ComputeProviderTypeTestInvoke)}),
		// Nothing runs in history by default.
		testcore.WithDynamicConfig(workercontroller.InProcessComputeProviders, []string{string(iface.ComputeProviderTypeTestInvoke)}),
		testcore.WithDynamicConfig(dynamicconfig.OutboundQueueGroupLimiterConcurrency, 1),
	)
	ctx := s.Context()
	wci := env.GetTestCluster().WCIClient()
	nsID := env.NamespaceID().String()

	const instances = 4
	tracker := &overlapTracker{}
	ids := make([]string, instances)
	for i := range ids {
		ids[i] = "wci-limit-" + uuid.NewString()[:8]
		s.T().Cleanup(computeprovider.SetComputeObserver(ids[i], tracker))
		_, err := wci.UpdateWorkerControllerInstance(ctx, &workercontrollerpb.UpdateWorkerControllerInstanceRequest{
			NamespaceId: nsID, InstanceId: ids[i], DeploymentName: "dep", BuildId: ids[i], Identity: "test",
			UpsertScalingGroups: map[string]*workercontrollerpb.ScalingGroupSpecUpdate{"g": {Spec: &workercontrollerpb.ScalingGroupSpec{
				TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
				Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: string(iface.ComputeProviderTypeTestInvoke)},
				Scaling:   &workercontrollerpb.ScalingAlgorithmSpec{ScalingAlgorithm: string(iface.ScalingAlgorithmNoSync)},
			}}},
		})
		s.NoError(err)
	}

	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Go(func() {
			_, err := wci.RecordTaskAdd(ctx, &workercontrollerpb.RecordTaskAddRequest{
				NamespaceId: nsID, InstanceId: id,
				Event: &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
			})
			s.NoError(err)
		})
	}
	s.Join(&wg)

	s.AwaitTrue(func() bool { return tracker.done.Load() >= instances }, await.Timeout(30*time.Second), await.PollFixed(100*time.Millisecond), await.Messagef("every instance's invoke completes"))
	s.EqualValues(1, tracker.peak.Load(), "invokes in one namespace run one at a time")
}

// A CHASM WCI whose provider is remote-listed scales through matching, served by a worker polling the
// compute queue in the system namespace.
func (s *WCIChasmComputeSuite) TestRemoteProviderScalesOverNexus() {
	providers := []string{string(iface.ComputeProviderTypeTestInvoke)}
	env := testcore.NewEnv(s.T(),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabled, true),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabledComputeProviders, providers),
		testcore.WithDynamicConfig(workercontroller.InProcessComputeProviders, []string{}),
		testcore.WithDynamicConfig(workercontroller.RemoteComputeProviders, providers),
	)
	ctx := s.Context()

	systemClient, err := sdkclient.Dial(sdkclient.Options{HostPort: env.FrontendGRPCAddress(), Namespace: primitives.SystemLocalNamespace})
	s.NoError(err)
	defer systemClient.Close()
	workerDC := dynamicconfig.NewCollection(dynamicconfig.StaticClient{wciclient.WorkerControllerEnabledComputeProviders.Key(): providers}, log.NewNoopLogger())
	svc, err := computeservice.NewNexusService(computeservice.NewServer(workerDC))
	s.NoError(err)
	w := worker.New(systemClient, wciclient.WorkerControllerComputeTaskQueue.Get(workerDC)(), worker.Options{})
	w.RegisterNexusService(svc)
	s.NoError(w.Start())
	defer w.Stop()

	id := "wci-nexus-" + uuid.NewString()[:8]
	tracker := &overlapTracker{}
	s.T().Cleanup(computeprovider.SetComputeObserver(id, tracker))
	wci := env.GetTestCluster().WCIClient()
	nsID := env.NamespaceID().String()
	_, err = wci.UpdateWorkerControllerInstance(ctx, &workercontrollerpb.UpdateWorkerControllerInstanceRequest{
		NamespaceId: nsID, InstanceId: id, DeploymentName: "dep", BuildId: id, Identity: "test",
		UpsertScalingGroups: map[string]*workercontrollerpb.ScalingGroupSpecUpdate{"g": {Spec: &workercontrollerpb.ScalingGroupSpec{
			TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
			Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: string(iface.ComputeProviderTypeTestInvoke)},
			Scaling:   &workercontrollerpb.ScalingAlgorithmSpec{ScalingAlgorithm: string(iface.ScalingAlgorithmNoSync)},
		}}},
	})
	s.NoError(err, "create validates the provider config over Nexus")
	_, err = wci.RecordTaskAdd(ctx, &workercontrollerpb.RecordTaskAddRequest{
		NamespaceId: nsID, InstanceId: id,
		Event: &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
	})
	s.NoError(err)
	s.AwaitTrue(func() bool { return tracker.done.Load() >= 1 }, await.Timeout(30*time.Second), await.PollFixed(100*time.Millisecond), await.Messagef("the invoke ran on the worker polling the compute queue"))
}

// In OSS the worker service polls the compute queue itself, so a remote-listed provider needs no extra
// service.
func (s *WCIChasmComputeSuite) TestRemoteProviderScalesThroughTheWorkerService() {
	providers := []string{string(iface.ComputeProviderTypeTestInvoke)}
	env := testcore.NewEnv(s.T(),
		testcore.WithWorkerService("polls the compute queue"),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabled, true),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabledComputeProviders, providers),
		testcore.WithDynamicConfig(workercontroller.InProcessComputeProviders, []string{}),
		testcore.WithDynamicConfig(workercontroller.RemoteComputeProviders, providers),
	)
	ctx := s.Context()
	id := "wci-oss-" + uuid.NewString()[:8]
	tracker := &overlapTracker{}
	s.T().Cleanup(computeprovider.SetComputeObserver(id, tracker))
	wci := env.GetTestCluster().WCIClient()
	nsID := env.NamespaceID().String()
	_, err := wci.UpdateWorkerControllerInstance(ctx, &workercontrollerpb.UpdateWorkerControllerInstanceRequest{
		NamespaceId: nsID, InstanceId: id, DeploymentName: "dep", BuildId: id, Identity: "test",
		UpsertScalingGroups: map[string]*workercontrollerpb.ScalingGroupSpecUpdate{"g": {Spec: &workercontrollerpb.ScalingGroupSpec{
			TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
			Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: string(iface.ComputeProviderTypeTestInvoke)},
			Scaling:   &workercontrollerpb.ScalingAlgorithmSpec{ScalingAlgorithm: string(iface.ScalingAlgorithmNoSync)},
		}}},
	})
	s.NoError(err, "create validates the provider config through the worker service")
	_, err = wci.RecordTaskAdd(ctx, &workercontrollerpb.RecordTaskAddRequest{
		NamespaceId: nsID, InstanceId: id,
		Event: &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
	})
	s.NoError(err)
	s.AwaitTrue(func() bool { return tracker.done.Load() >= 1 }, await.Timeout(30*time.Second), await.PollFixed(100*time.Millisecond), await.Messagef("the worker service ran the invoke"))
}

// fakeComputeHandler is a customer's handler for the compute operations; it rejects deployment "bad".
type fakeComputeHandler struct {
	invokes atomic.Int64
}

func (h *fakeComputeHandler) service(t *testing.T) *nexus.Service {
	svc := nexus.NewService(computeservice.NexusServiceName)
	require.NoError(t, svc.Register(
		nexus.NewSyncOperation(computeservice.OperationValidateConfig, func(_ context.Context, req *workercontrollerservice.ValidateConfigRequest, _ nexus.StartOperationOptions) (*workercontrollerservice.ValidateConfigResponse, error) {
			if req.GetContext().GetDeploymentName() == "bad" {
				return &workercontrollerservice.ValidateConfigResponse{Failure: &workercontrollerservice.ComputeFailure{
					FailureClass: workercontrollerservice.FAILURE_CLASS_REJECTED, Message: "rejected by the customer handler",
				}}, nil
			}
			return &workercontrollerservice.ValidateConfigResponse{}, nil
		}),
		nexus.NewSyncOperation(computeservice.OperationInvokeWorker, func(context.Context, *workercontrollerservice.InvokeWorkerRequest, nexus.StartOperationOptions) (*workercontrollerservice.InvokeWorkerResponse, error) {
			h.invokes.Add(1)
			return &workercontrollerservice.InvokeWorkerResponse{}, nil
		}),
		nexus.NewSyncOperation(computeservice.OperationUpdateWorkerSetSize, func(context.Context, *workercontrollerservice.UpdateWorkerSetSizeRequest, nexus.StartOperationOptions) (*workercontrollerservice.UpdateWorkerSetSizeResponse, error) {
			return &workercontrollerservice.UpdateWorkerSetSizeResponse{}, nil
		}),
	))
	return svc
}

// A group whose provider is a customer's Nexus endpoint is validated and scaled by the worker behind it.
func (s *WCIChasmComputeSuite) TestNexusEndpointProviderScales() {
	env := testcore.NewEnv(s.T(),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabled, true),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabledComputeProviders, []string{string(iface.ComputeProviderTypeNexus)}),
	)
	ctx := s.Context()

	taskQueue := testcore.RandomizeStr("wci-compute")
	endpoint := testcore.RandomizedNexusEndpoint(s.T().Name())
	_, err := env.OperatorClient().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{Spec: &nexuspb.EndpointSpec{
		Name: endpoint,
		Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{
			Namespace: env.Namespace().String(), TaskQueue: taskQueue,
		}}},
	}})
	s.NoError(err)
	handler := &fakeComputeHandler{}
	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterNexusService(handler.service(s.T()))
	s.NoError(w.Start())
	defer w.Stop()

	wci := env.GetTestCluster().WCIClient()
	nsID := env.NamespaceID().String()
	upsert := func(id, deployment string) error {
		_, err := wci.UpdateWorkerControllerInstance(ctx, &workercontrollerpb.UpdateWorkerControllerInstanceRequest{
			NamespaceId: nsID, InstanceId: id, DeploymentName: deployment, BuildId: id, Identity: "test",
			UpsertScalingGroups: map[string]*workercontrollerpb.ScalingGroupSpecUpdate{"g": {Spec: &workercontrollerpb.ScalingGroupSpec{
				TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
				Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: string(iface.ComputeProviderTypeNexus), NexusEndpoint: endpoint},
				Scaling:   &workercontrollerpb.ScalingAlgorithmSpec{ScalingAlgorithm: string(iface.ScalingAlgorithmNoSync)},
			}}},
		})
		return err
	}

	var invalid *serviceerror.InvalidArgument
	s.ErrorAs(upsert("wci-nexus-bad-"+uuid.NewString()[:8], "bad"), &invalid, "the handler's rejection is a spec error")
	s.Contains(invalid.Error(), "rejected by the customer handler")

	id := "wci-nexus-ep-" + uuid.NewString()[:8]
	s.NoError(upsert(id, "dep"), "create validates the provider config on the endpoint")
	_, err = wci.RecordTaskAdd(ctx, &workercontrollerpb.RecordTaskAddRequest{
		NamespaceId: nsID, InstanceId: id,
		Event: &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
	})
	s.NoError(err)
	s.AwaitTrue(func() bool { return handler.invokes.Load() >= 1 }, await.Timeout(30*time.Second), await.PollFixed(100*time.Millisecond), await.Messagef("the invoke ran on the customer's worker"))

	for _, check := range nexusEndpointChecks {
		check(s, ctx, wci, nsID, id)
	}
}

// nexusEndpointChecks run against the scaled Nexus endpoint WCI; the migration tests add one.
var nexusEndpointChecks []func(s *WCIChasmComputeSuite, ctx context.Context, wci workercontrollerpb.WorkerControllerInstanceServiceClient, nsID, id string)

// tdbg renders a CHASM WCI from the real mutable state, and lists it with its namespace.
func (s *WCIChasmComputeSuite) TestTdbgDescribesCHASMWCI() {
	env := testcore.NewEnv(s.T(),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabled, true),
		testcore.WithDynamicConfig(wciclient.WorkerControllerEnabledComputeProviders, []string{string(iface.ComputeProviderTypeTestInvoke)}),
		// Nothing runs in history by default.
		testcore.WithDynamicConfig(workercontroller.InProcessComputeProviders, []string{string(iface.ComputeProviderTypeTestInvoke)}),
	)
	ctx := s.Context()
	build := "b-" + uuid.NewString()[:8]
	version := &deploymentpb.WorkerDeploymentVersion{DeploymentName: "dep", BuildId: build}
	_, err := env.GetTestCluster().WCIClient().UpdateWorkerControllerInstance(ctx, &workercontrollerpb.UpdateWorkerControllerInstanceRequest{
		NamespaceId: env.NamespaceID().String(), InstanceId: wciclient.GenerateWorkerControllerInstanceWorkflowID(version),
		DeploymentName: "dep", BuildId: build, Identity: "test",
		UpsertScalingGroups: map[string]*workercontrollerpb.ScalingGroupSpecUpdate{"g": {Spec: &workercontrollerpb.ScalingGroupSpec{
			TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
			Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: string(iface.ComputeProviderTypeTestInvoke)},
			Scaling:   &workercontrollerpb.ScalingAlgorithmSpec{ScalingAlgorithm: string(iface.ScalingAlgorithmNoSync)},
		}}},
	})
	s.NoError(err)

	tdbg := func(args ...string) string {
		var out bytes.Buffer
		err := tdbgtest.NewCliApp(func(params *tdbgcli.Params) {
			params.ClientFactory = tdbgcli.NewClientFactory(tdbgcli.WithFrontendAddress(env.FrontendGRPCAddress()))
			params.Writer = &out
			params.ErrWriter = &out
		}).RunContext(ctx, append([]string{"tdbg", "-n", env.Namespace().String(), "wc"}, args...))
		s.NoError(err, out.String())
		return out.String()
	}
	described := tdbg("describe", "--deployment-name", "dep", "--build-id", build)
	for _, want := range []string{"dep:" + build, "Running", "test-invoke", "no-sync", "workercontroller.metricsPollTimer"} {
		s.Contains(described, want)
	}
	s.Contains(tdbg("describe", "--deployment-name", "dep", "--build-id", build, "--print-json"), `"root"`)
	s.AwaitTrue(func() bool {
		listed := tdbg("list")
		return strings.Contains(listed, env.Namespace().String()) && strings.Contains(listed, build)
	}, await.Timeout(30*time.Second), await.PollFixed(200*time.Millisecond), await.Messagef("listed with its namespace"))
}
