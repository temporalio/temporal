package wcicompute

import (
	"context"
	"errors"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/compute"
	"go.temporal.io/auto-scaled-workers/wci/computeservice"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/workercontrollerservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/resource"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

const (
	// Left on the task's deadline to save the result, as nexusoperation.request.stateAccessBuffer.
	saveBuffer = time.Second
	// For a caller with no deadline; history tasks always have one.
	defaultDispatchTimeout = 15 * time.Second
)

// NexusClient calls the compute service as sync Nexus operations dispatched through matching, so it needs no
// membership or gRPC server: whoever polls the target queue serves it. By default that is the WCI process on
// the system namespace's compute queue; ForEndpoint targets a customer's endpoint instead.
type NexusClient struct {
	matching   resource.MatchingClient
	namespaces namespace.Registry
	endpoints  commonnexus.EndpointRegistry
	taskQueue  dynamicconfig.StringPropertyFn
}

var _ remoteService = (*NexusClient)(nil)

func NewNexusClient(matching resource.MatchingClient, namespaces namespace.Registry, endpoints commonnexus.EndpointRegistry, dc *dynamicconfig.Collection) *NexusClient {
	return &NexusClient{matching: matching, namespaces: namespaces, endpoints: endpoints, taskQueue: wciclient.WorkerControllerComputeTaskQueue.Get(dc)}
}

func (c *NexusClient) ValidateConfig(ctx context.Context, req *workercontrollerservice.ValidateConfigRequest, opts ...grpc.CallOption) (*workercontrollerservice.ValidateConfigResponse, error) {
	return c.system().ValidateConfig(ctx, req, opts...)
}

func (c *NexusClient) InvokeWorker(ctx context.Context, req *workercontrollerservice.InvokeWorkerRequest, opts ...grpc.CallOption) (*workercontrollerservice.InvokeWorkerResponse, error) {
	return c.system().InvokeWorker(ctx, req, opts...)
}

func (c *NexusClient) UpdateWorkerSetSize(ctx context.Context, req *workercontrollerservice.UpdateWorkerSetSizeRequest, opts ...grpc.CallOption) (*workercontrollerservice.UpdateWorkerSetSizeResponse, error) {
	return c.system().UpdateWorkerSetSize(ctx, req, opts...)
}

func (c *NexusClient) system() dispatcher {
	return dispatcher{client: c, target: func(context.Context) (dispatchTarget, error) {
		id, err := c.namespaces.GetNamespaceID(primitives.SystemLocalNamespace)
		if err != nil {
			return dispatchTarget{}, err
		}
		return dispatchTarget{namespaceID: id, taskQueue: c.taskQueue()}, nil
	}}
}

// ForEndpoint sends the operations to a customer's worker-target endpoint, resolved as callerNamespaceID so
// the registry applies the endpoint's allowed-caller policy (Cloud only; OSS allows any caller, as for
// workflows).
func (c *NexusClient) ForEndpoint(callerNamespaceID, endpoint string) remoteService {
	return dispatcher{client: c, target: func(ctx context.Context) (dispatchTarget, error) {
		entry, err := c.endpoints.GetByName(ctx, namespace.ID(callerNamespaceID), endpoint)
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			return dispatchTarget{}, compute.NewProviderError(compute.FailureNotFound, fmt.Errorf("nexus endpoint %q not found", endpoint))
		}
		if _, ok := errors.AsType[*serviceerror.PermissionDenied](err); ok {
			return dispatchTarget{}, compute.NewProviderError(compute.FailureAccessDenied, fmt.Errorf("namespace may not call nexus endpoint %q", endpoint))
		}
		if err != nil {
			return dispatchTarget{}, err
		}
		worker := entry.GetEndpoint().GetSpec().GetTarget().GetWorker()
		if worker == nil {
			return dispatchTarget{}, compute.NewProviderError(compute.FailureRejected, fmt.Errorf("nexus endpoint %q does not target a worker", endpoint))
		}
		return dispatchTarget{namespaceID: namespace.ID(worker.GetNamespaceId()), taskQueue: worker.GetTaskQueue(), endpoint: endpoint}, nil
	}}
}

type dispatchTarget struct {
	namespaceID namespace.ID
	taskQueue   string
	endpoint    string
}

type dispatcher struct {
	client *NexusClient
	target func(context.Context) (dispatchTarget, error)
}

func (d dispatcher) ValidateConfig(ctx context.Context, req *workercontrollerservice.ValidateConfigRequest, _ ...grpc.CallOption) (*workercontrollerservice.ValidateConfigResponse, error) {
	resp := &workercontrollerservice.ValidateConfigResponse{}
	return resp, d.call(ctx, computeservice.OperationValidateConfig, req, resp)
}

func (d dispatcher) InvokeWorker(ctx context.Context, req *workercontrollerservice.InvokeWorkerRequest, _ ...grpc.CallOption) (*workercontrollerservice.InvokeWorkerResponse, error) {
	resp := &workercontrollerservice.InvokeWorkerResponse{}
	return resp, d.call(ctx, computeservice.OperationInvokeWorker, req, resp)
}

func (d dispatcher) UpdateWorkerSetSize(ctx context.Context, req *workercontrollerservice.UpdateWorkerSetSizeRequest, _ ...grpc.CallOption) (*workercontrollerservice.UpdateWorkerSetSizeResponse, error) {
	resp := &workercontrollerservice.UpdateWorkerSetSizeResponse{}
	return resp, d.call(ctx, computeservice.OperationUpdateWorkerSetSize, req, resp)
}

// call returns a ProviderError only for an endpoint that can't be used; any other error is a transport or
// handler failure, which the caller retries.
func (d dispatcher) call(ctx context.Context, operation string, req, resp proto.Message) error {
	payload, err := commonnexus.EncodeSystemPayload(req)
	if err != nil {
		return err
	}
	target, err := d.target(ctx)
	if err != nil {
		return err
	}
	ctx, cancel := dispatchContext(ctx)
	defer cancel()
	dispatched, err := d.client.matching.DispatchNexusTask(ctx, &matchingservice.DispatchNexusTaskRequest{
		NamespaceId: target.namespaceID.String(),
		TaskQueue:   &taskqueuepb.TaskQueue{Name: target.taskQueue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Request: &nexuspb.Request{
			Endpoint: target.endpoint,
			Variant: &nexuspb.Request_StartOperation{StartOperation: &nexuspb.StartOperationRequest{
				Service:   computeservice.NexusServiceName,
				Operation: operation,
				Payload:   payload,
			}},
		},
	})
	if err != nil {
		return err
	}
	result := commonnexus.ClassifyStartOperationDispatch(dispatched)
	switch result.Outcome {
	case commonnexus.DispatchOutcomeSyncSuccess:
		if err := sdk.PreferProtoDataConverter.FromPayload(result.OperationResult, resp); err != nil {
			return serviceerror.NewInternalf("decoding %s result: %v", operation, err)
		}
		return nil
	case commonnexus.DispatchOutcomeAsyncSuccess:
		return serviceerror.NewInternalf("compute operation %s started asynchronously", operation)
	default:
		return fmt.Errorf("compute operation %s: %w", operation, commonnexus.DispatchResultToError(result))
	}
}

// dispatchContext leaves saveBuffer on the caller's deadline for saving the result.
func dispatchContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return context.WithTimeout(ctx, defaultDispatchTimeout)
	}
	return context.WithDeadline(ctx, deadline.Add(-saveBuffer))
}
