package wcicompute

import (
	"context"
	"slices"

	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/compute"
	"go.temporal.io/auto-scaled-workers/wci/computeservice"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	computeprovider "go.temporal.io/auto-scaled-workers/wci/workflow/compute_provider"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/api/workercontrollerservice/v1"
	"go.temporal.io/server/chasm/lib/workercontroller"
	"go.temporal.io/server/common/dynamicconfig"
	"google.golang.org/grpc"
)

// Factory picks where a provider type runs: in history, on the WCI process, on the customer's Nexus endpoint,
// or nowhere yet.
type Factory struct {
	local     workercontrollerservice.WorkerControllerComputeServiceClient
	remote    remoteService
	endpoints endpointService
	inProcess dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]string]
	remoteFor dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]string]
	enabled   dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]string]
	// Caps a customer endpoint's failure message.
	nexusMessageMax dynamicconfig.IntPropertyFnWithNamespaceFilter
	dc              *dynamicconfig.Collection
}

// endpointService reaches a customer's Nexus endpoint.
type endpointService interface {
	ForEndpoint(callerNamespaceID, endpoint string) remoteService
}

func NewFactory(dc *dynamicconfig.Collection, remote remoteService, endpoints endpointService) *Factory {
	return &Factory{
		local:           localClient{server: computeservice.NewServer(dc)},
		remote:          remote,
		endpoints:       endpoints,
		inProcess:       workercontroller.InProcessComputeProviders.Get(dc),
		remoteFor:       workercontroller.RemoteComputeProviders.Get(dc),
		enabled:         wciclient.WorkerControllerEnabledComputeProviders.Get(dc),
		nexusMessageMax: workercontroller.NexusFailureMessageMaxBytes.Get(dc),
		dc:              dc,
	}
}

// LaunchStrategy builds the provider in history to read its strategy, remote types too: constructors do no I/O
// and need no credentials. A type not compiled into history (k8s, subprocess without their tags) reports false.
func (f *Factory) LaunchStrategy(namespaceName, providerType string) (compute.LaunchStrategy, bool) {
	p, err := computeprovider.GetComputeProvider(context.Background(), iface.ComputeProviderType(providerType), namespaceName, f.dc)
	if err != nil || p == nil {
		return "", false
	}
	return p.LaunchStrategy(), true
}

// ComputePath matches For.
func (f *Factory) ComputePath(namespaceName, providerType string) string {
	switch {
	case f.nexus(namespaceName, providerType):
		return wcimetrics.ComputePathNexus
	case slices.Contains(f.inProcess(namespaceName), providerType):
		return wcimetrics.ComputePathInProcess
	case slices.Contains(f.remoteFor(namespaceName), providerType):
		return wcimetrics.ComputePathRemote
	default:
		return ""
	}
}

// remoteService is the WCI process's compute service, reached over Nexus.
type remoteService = workercontrollerservice.WorkerControllerComputeServiceClient

// Supports matches For: with no poller a remote call only retries, so listing a type is enough.
func (f *Factory) Supports(namespaceName, providerType string) bool {
	return f.nexus(namespaceName, providerType) || slices.Contains(f.inProcess(namespaceName), providerType) || slices.Contains(f.remoteFor(namespaceName), providerType)
}

// nexus: the customer's handler is the provider, so the allow-list is the only gate in history.
func (f *Factory) nexus(namespaceName, providerType string) bool {
	return providerType == string(iface.ComputeProviderTypeNexus) && slices.Contains(f.enabled(namespaceName), providerType)
}

// For returns the client for a group's provider; in-process takes precedence over remote.
func (f *Factory) For(namespaceID, namespaceName string, spec *iface.ComputeProviderSpec) (workercontrollerservice.WorkerControllerComputeServiceClient, error) {
	providerType := string(spec.ProviderType)
	switch {
	case f.nexus(namespaceName, providerType):
		return f.endpoints.ForEndpoint(namespaceID, spec.NexusEndpoint), nil
	case slices.Contains(f.inProcess(namespaceName), providerType):
		return f.local, nil
	case slices.Contains(f.remoteFor(namespaceName), providerType):
		return f.remote, nil
	default:
		return nil, workercontroller.ErrProviderNotSupportedOnCHASM
	}
}

// localClient serves the compute service inside history, with no network hop.
type localClient struct {
	server *computeservice.Server
}

func (c localClient) ValidateConfig(ctx context.Context, req *workercontrollerservice.ValidateConfigRequest, _ ...grpc.CallOption) (*workercontrollerservice.ValidateConfigResponse, error) {
	return c.server.ValidateConfig(ctx, req)
}

func (c localClient) InvokeWorker(ctx context.Context, req *workercontrollerservice.InvokeWorkerRequest, _ ...grpc.CallOption) (*workercontrollerservice.InvokeWorkerResponse, error) {
	return c.server.InvokeWorker(ctx, req)
}

func (c localClient) UpdateWorkerSetSize(ctx context.Context, req *workercontrollerservice.UpdateWorkerSetSizeRequest, _ ...grpc.CallOption) (*workercontrollerservice.UpdateWorkerSetSizeResponse, error) {
	return c.server.UpdateWorkerSetSize(ctx, req)
}
