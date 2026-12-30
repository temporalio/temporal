package wcicompute

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/compute"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/api/workercontrollerservice/v1"
	"go.temporal.io/server/chasm/lib/workercontroller"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/grpc"
)

func testDC(settings dynamicconfig.StaticClient) *dynamicconfig.Collection {
	if settings == nil {
		settings = dynamicconfig.StaticClient{}
	}
	if _, ok := settings[client.WorkerControllerEnabledComputeProviders.Key()]; !ok {
		settings[client.WorkerControllerEnabledComputeProviders.Key()] = []string{"test-invoke", "aws-lambda"}
	}
	// Nothing runs in history by default; these tests run the test providers there unless they say otherwise.
	if _, ok := settings[workercontroller.InProcessComputeProviders.Key()]; !ok {
		settings[workercontroller.InProcessComputeProviders.Key()] = []string{"test-invoke", "test-worker-set"}
	}
	return dynamicconfig.NewCollection(settings, log.NewNoopLogger())
}

func newTestClient(t *testing.T, settings dynamicconfig.StaticClient, remote remoteService) *Client {
	t.Helper()
	dc := testDC(settings)
	nexus := newFakeNexusClient(t, dc)
	if remote == nil {
		remote = nexus
	}
	return NewClient(NewFactory(dc, remote, nexus)).(*Client)
}

var rc = compute.RequestContext{NamespaceID: "ns-id", NamespaceName: "ns", DeploymentName: "dep", DeploymentBuildID: "build"}

func spec(t *testing.T, providerType iface.ComputeProviderType, config map[string]any) *iface.ComputeProviderSpec {
	t.Helper()
	payload, err := sdk.PreferProtoDataConverter.ToPayload(config)
	require.NoError(t, err)
	return &iface.ComputeProviderSpec{ProviderType: providerType, Config: payload}
}

func TestFactoryRouting(t *testing.T) {
	c := newTestClient(t, dynamicconfig.StaticClient{
		workercontroller.RemoteComputeProviders.Key(): []string{"aws-lambda", "test-invoke"},
	}, nil)

	_, err := c.factory.For("ns-id", "ns", &iface.ComputeProviderSpec{ProviderType: "test-invoke"})
	require.NoError(t, err)
	svc, _ := c.factory.For("ns-id", "ns", &iface.ComputeProviderSpec{ProviderType: "test-invoke"})
	require.IsType(t, localClient{}, svc, "in-process wins over remote")

	svc, err = c.factory.For("ns-id", "ns", &iface.ComputeProviderSpec{ProviderType: "aws-lambda"})
	require.NoError(t, err)
	require.IsType(t, &NexusClient{}, svc)

	_, err = c.factory.For("ns-id", "ns", &iface.ComputeProviderSpec{ProviderType: "gcp-cloud-run"})
	require.ErrorIs(t, err, workercontroller.ErrProviderNotSupportedOnCHASM, "in neither list: stays a workflow")
}

func TestSupports(t *testing.T) {
	settings := dynamicconfig.StaticClient{workercontroller.RemoteComputeProviders.Key(): []string{"aws-lambda"}}
	configured := newTestClient(t, settings, nil)
	require.True(t, configured.Supports("ns", "test-invoke"), "in process")
	require.True(t, configured.Supports("ns", "aws-lambda"), "served by the WCI process")
	require.False(t, configured.Supports("ns", "gcp-cloud-run"), "in neither list")
}

func TestProviderListsPerNamespace(t *testing.T) {
	c := newTestClient(t, dynamicconfig.StaticClient{
		workercontroller.InProcessComputeProviders.Key(): []dynamicconfig.ConstrainedValue{
			{Constraints: dynamicconfig.Constraints{Namespace: "dev"}, Value: []string{"test-invoke", "subprocess"}},
		},
		workercontroller.RemoteComputeProviders.Key(): []dynamicconfig.ConstrainedValue{
			{Constraints: dynamicconfig.Constraints{Namespace: "prod"}, Value: []string{"aws-lambda"}},
		},
	}, nil)
	require.True(t, c.Supports("dev", "subprocess"))
	require.False(t, c.Supports("other", "subprocess"))
	require.False(t, c.Supports("other", "test-worker-set"), "nothing runs in history by default")
	require.True(t, c.Supports("prod", "aws-lambda"))
	require.False(t, c.Supports("dev", "aws-lambda"))

	svc, err := c.factory.For("prod-id", "prod", &iface.ComputeProviderSpec{ProviderType: "aws-lambda"})
	require.NoError(t, err)
	require.Equal(t, c.factory.remote, svc)
	_, err = c.factory.For("dev-id", "dev", &iface.ComputeProviderSpec{ProviderType: "aws-lambda"})
	require.ErrorIs(t, err, workercontroller.ErrProviderNotSupportedOnCHASM)
}

func TestInProcessAllowList(t *testing.T) {
	c := newTestClient(t, nil, nil)

	require.NoError(t, c.InvokeWorker(t.Context(), rc, spec(t, "test-invoke", map[string]any{}), "1"))
	require.ErrorIs(t, c.InvokeWorker(t.Context(), rc, spec(t, "aws-lambda", map[string]any{}), "1"), workercontroller.ErrProviderNotSupportedOnCHASM)
}

func TestNotEnabledIsUnsupported(t *testing.T) {
	c := newTestClient(t, dynamicconfig.StaticClient{
		workercontroller.InProcessComputeProviders.Key():     []string{"test-worker-set"},
		client.WorkerControllerEnabledComputeProviders.Key(): []string{"test-invoke"},
	}, nil)

	err := c.UpdateWorkerSetSize(t.Context(), rc, spec(t, "test-worker-set", map[string]any{}), 2)
	require.ErrorIs(t, err, workercontroller.ErrProviderNotSupportedOnCHASM, "allow-listed but not enabled for the namespace")
}

func TestValidateSpecReachesProvider(t *testing.T) {
	c := newTestClient(t, nil, nil)

	// test-invoke rejects this key in ValidateConfig, proving the call reached the provider.
	err := c.ValidateSpec(t.Context(), rc, &iface.WorkerControllerInstanceSpec{ScalingGroupSpecs: map[string]iface.ScalingGroupSpec{
		"g": {Compute: *spec(t, "test-invoke", map[string]any{"illegal_field": "x"})},
	}})
	require.ErrorContains(t, err, "g: illegal_field")
	var pErr *compute.ProviderError
	require.ErrorAs(t, err, &pErr, "a provider failure stays classified")
}

func TestRemoteMatchesLocal(t *testing.T) {
	remoteSettings := dynamicconfig.StaticClient{
		workercontroller.InProcessComputeProviders.Key(): []string{},
		workercontroller.RemoteComputeProviders.Key():    []string{"test-invoke"},
	}
	remote := newTestClient(t, remoteSettings, nil)
	local := newTestClient(t, nil, nil)

	for name, c := range map[string]*Client{"local": local, "remote": remote} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, c.InvokeWorker(t.Context(), rc, spec(t, "test-invoke", map[string]any{}), "42"))

			err := c.ValidateSpec(t.Context(), rc, &iface.WorkerControllerInstanceSpec{ScalingGroupSpecs: map[string]iface.ScalingGroupSpec{
				"g": {Compute: *spec(t, "test-invoke", map[string]any{"illegal_field": "x"})},
			}})
			require.ErrorContains(t, err, "g: illegal_field found in config")
			var pErr *compute.ProviderError
			require.ErrorAs(t, err, &pErr)
		})
	}
}

type recordingService struct {
	workercontrollerservice.WorkerControllerComputeServiceClient
	invoke *workercontrollerservice.InvokeWorkerRequest
	resize *workercontrollerservice.UpdateWorkerSetSizeRequest
}

func (r *recordingService) InvokeWorker(_ context.Context, req *workercontrollerservice.InvokeWorkerRequest, _ ...grpc.CallOption) (*workercontrollerservice.InvokeWorkerResponse, error) {
	r.invoke = req
	return &workercontrollerservice.InvokeWorkerResponse{Failure: &workercontrollerservice.ComputeFailure{FailureClass: workercontrollerservice.FAILURE_CLASS_THROTTLED, Message: "slow down"}}, nil
}

func (r *recordingService) UpdateWorkerSetSize(_ context.Context, req *workercontrollerservice.UpdateWorkerSetSizeRequest, _ ...grpc.CallOption) (*workercontrollerservice.UpdateWorkerSetSizeResponse, error) {
	r.resize = req
	return &workercontrollerservice.UpdateWorkerSetSizeResponse{}, nil
}

func TestRequestFieldsAndFailureClassReachTheCaller(t *testing.T) {
	recorder := &recordingService{}
	c := &Client{
		factory: &Factory{remote: recorder, inProcess: func(string) []string { return nil }, remoteFor: func(string) []string { return []string{"aws-lambda"} }},
	}

	err := c.InvokeWorker(t.Context(), rc, spec(t, "aws-lambda", map[string]any{}), "42")
	require.Equal(t, "42", recorder.invoke.GetRequestId())
	require.Equal(t, "ns-id", recorder.invoke.GetContext().GetNamespaceId())
	require.Equal(t, "aws-lambda", recorder.invoke.GetProvider().GetProviderType())
	var pErr *compute.ProviderError
	require.ErrorAs(t, err, &pErr)
	require.Equal(t, compute.FailureThrottled, pErr.Class)

	require.NoError(t, c.UpdateWorkerSetSize(t.Context(), rc, spec(t, "aws-lambda", map[string]any{}), 7))
	require.EqualValues(t, 7, recorder.resize.GetWorkerSetSize())
}

// barrierService holds each invoke until all callers have arrived.
type barrierService struct {
	workercontrollerservice.WorkerControllerComputeServiceClient
	arrived sync.WaitGroup
}

func (b *barrierService) InvokeWorker(ctx context.Context, _ *workercontrollerservice.InvokeWorkerRequest, _ ...grpc.CallOption) (*workercontrollerservice.InvokeWorkerResponse, error) {
	b.arrived.Done()
	done := make(chan struct{})
	go func() { b.arrived.Wait(); close(done) }()
	select {
	case <-done:
		return &workercontrollerservice.InvokeWorkerResponse{}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Concurrency is the outbound queue's job: concurrent calls in one namespace all reach the provider.
func TestNoClientSideConcurrencyLimit(t *testing.T) {
	const calls = 20
	svc := &barrierService{}
	svc.arrived.Add(calls)
	c := &Client{
		factory: &Factory{remote: svc, inProcess: func(string) []string { return nil }, remoteFor: func(string) []string { return []string{"aws-lambda"} }},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	errs := make(chan error, calls)
	lambda := spec(t, "aws-lambda", map[string]any{})
	for i := range calls {
		go func() { errs <- c.InvokeWorker(ctx, rc, lambda, fmt.Sprint(i)) }()
	}
	for range calls {
		require.NoError(t, <-errs)
	}
}

// History builds providers only to read their launch strategy, remote types included; a type it can't build
// (not enabled, or not compiled in) reports false.
func TestLaunchStrategy(t *testing.T) {
	c := newTestClient(t, dynamicconfig.StaticClient{
		client.WorkerControllerEnabledComputeProviders.Key(): []string{"test-invoke", "test-worker-set", "aws-lambda", "aws-ecs", "k8s"},
	}, nil)
	for _, tc := range []struct {
		provider string
		want     compute.LaunchStrategy
		ok       bool
	}{
		{"test-invoke", compute.LaunchStrategyInvoke, true},
		{"test-worker-set", compute.LaunchStrategyWorkerSet, true},
		{"aws-lambda", compute.LaunchStrategyInvoke, true},
		{"aws-ecs", compute.LaunchStrategyWorkerSet, true},
		{"k8s", "", false},
		{"gcp-cloud-run", "", false},
	} {
		got, ok := c.LaunchStrategy("ns", tc.provider)
		require.Equal(t, tc.ok, ok, tc.provider)
		require.Equal(t, tc.want, got, tc.provider)
	}
}

// The path follows the lists on each call, so moving a provider into history shows on its next call.
func TestComputePath(t *testing.T) {
	remote := newTestClient(t, dynamicconfig.StaticClient{workercontroller.RemoteComputeProviders.Key(): []string{"aws-lambda", "test-invoke"}}, nil)
	require.Equal(t, wcimetrics.ComputePathRemote, remote.ComputePath("ns", "aws-lambda"))
	require.Equal(t, wcimetrics.ComputePathInProcess, remote.ComputePath("ns", "test-invoke"), "in process wins")
	require.Empty(t, remote.ComputePath("ns", "gcp-cloud-run"))

	moved := newTestClient(t, dynamicconfig.StaticClient{
		workercontroller.InProcessComputeProviders.Key(): []string{"aws-lambda"},
		workercontroller.RemoteComputeProviders.Key():    []string{"aws-lambda"},
	}, nil)
	require.Equal(t, wcimetrics.ComputePathInProcess, moved.ComputePath("ns", "aws-lambda"))
}
