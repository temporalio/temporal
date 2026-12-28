// Package wcicompute runs WCI provider operations for CHASM through the compute service, in process
// or on the WCI process. It is the only SRV package that links compute_provider, and history wires
// it; chasm/lib/workercontroller sees only the ComputeClient interface.
package wcicompute

import (
	"context"
	"fmt"

	"go.temporal.io/auto-scaled-workers/wci/compute"
	"go.temporal.io/auto-scaled-workers/wci/computeservice"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/api/workercontrollerservice/v1"
	"go.temporal.io/server/chasm/lib/workercontroller"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/util"
	"go.uber.org/fx"
)

// Module wires the compute client; remote providers are called over Nexus through matching.
var Module = fx.Options(
	fx.Provide(NewNexusClient),
	fx.Provide(func(dc *dynamicconfig.Collection, remote *NexusClient) *Factory {
		return NewFactory(dc, remote, remote)
	}),
	fx.Provide(NewClient),
)

// Client is CHASM's ComputeClient; the Factory picks where a provider runs. Concurrency is capped by the
// outbound queue's per-destination group limiter, not here, so no call holds a queue worker waiting.
type Client struct {
	factory *Factory
}

var _ workercontroller.ComputeClient = (*Client)(nil)

func NewClient(factory *Factory) workercontroller.ComputeClient {
	return &Client{factory: factory}
}

func (c *Client) LaunchStrategy(namespaceName, providerType string) (compute.LaunchStrategy, bool) {
	return c.factory.LaunchStrategy(namespaceName, providerType)
}

func (c *Client) ComputePath(namespaceName, providerType string) string {
	return c.factory.ComputePath(namespaceName, providerType)
}

func (c *Client) Supports(namespaceName, providerType string) bool {
	return c.factory.Supports(namespaceName, providerType)
}

func (c *Client) ValidateSpec(ctx context.Context, rc compute.RequestContext, spec *iface.WorkerControllerInstanceSpec) error {
	for id, group := range spec.ScalingGroupSpecs {
		err := c.call(ctx, rc, &group.Compute, func(svc workercontrollerservice.WorkerControllerComputeServiceClient, req *workercontrollerservice.ComputeRequestContext, provider *workercontrollerservice.ComputeProviderConfig) (*workercontrollerservice.ComputeFailure, error) {
			resp, err := svc.ValidateConfig(ctx, &workercontrollerservice.ValidateConfigRequest{Context: req, Provider: provider})
			return resp.GetFailure(), err
		})
		if err != nil {
			return fmt.Errorf("%s: %w", id, err)
		}
	}
	return nil
}

func (c *Client) InvokeWorker(ctx context.Context, rc compute.RequestContext, cfg *iface.ComputeProviderSpec, requestID string) error {
	return c.call(ctx, rc, cfg, func(svc workercontrollerservice.WorkerControllerComputeServiceClient, req *workercontrollerservice.ComputeRequestContext, provider *workercontrollerservice.ComputeProviderConfig) (*workercontrollerservice.ComputeFailure, error) {
		resp, err := svc.InvokeWorker(ctx, &workercontrollerservice.InvokeWorkerRequest{Context: req, Provider: provider, RequestId: requestID})
		return resp.GetFailure(), err
	})
}

func (c *Client) UpdateWorkerSetSize(ctx context.Context, rc compute.RequestContext, cfg *iface.ComputeProviderSpec, size int32) error {
	return c.call(ctx, rc, cfg, func(svc workercontrollerservice.WorkerControllerComputeServiceClient, req *workercontrollerservice.ComputeRequestContext, provider *workercontrollerservice.ComputeProviderConfig) (*workercontrollerservice.ComputeFailure, error) {
		resp, err := svc.UpdateWorkerSetSize(ctx, &workercontrollerservice.UpdateWorkerSetSizeRequest{Context: req, Provider: provider, WorkerSetSize: size})
		return resp.GetFailure(), err
	})
}

// call returns a classified provider error for a definite failure, and the RPC error, which the
// task treats as retryable, when the outcome is unknown.
func (c *Client) call(
	ctx context.Context,
	rc compute.RequestContext,
	spec *iface.ComputeProviderSpec,
	fn func(workercontrollerservice.WorkerControllerComputeServiceClient, *workercontrollerservice.ComputeRequestContext, *workercontrollerservice.ComputeProviderConfig) (*workercontrollerservice.ComputeFailure, error),
) error {
	svc, err := c.factory.For(rc.NamespaceID, rc.NamespaceName, spec)
	if err != nil {
		return err
	}
	failure, err := fn(svc, computeservice.RequestContextToProto(rc), &workercontrollerservice.ComputeProviderConfig{
		ProviderType: string(spec.ProviderType),
		Config:       spec.Config,
	})
	if err != nil {
		return err
	}
	if spec.ProviderType == iface.ComputeProviderTypeNexus && failure != nil {
		// The customer's handler wrote it, and it's stored on the WCI.
		failure.Message = util.TruncateUTF8(failure.GetMessage(), c.factory.nexusMessageMax(rc.NamespaceName))
	}
	if failure.GetFailureClass() == workercontrollerservice.FAILURE_CLASS_UNSUPPORTED {
		// Bare, as before: callers match this sentinel by status and message after it crosses gRPC.
		return workercontroller.ErrProviderNotSupportedOnCHASM
	}
	return computeservice.FailureFromProto(failure)
}
