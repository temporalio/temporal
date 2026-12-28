// Package controllerclient implements ASW's client.ChasmBackend over the WCI CHASM service.
package controllerclient

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	deploymentpb "go.temporal.io/api/deployment/v1"
	"go.temporal.io/api/serviceerror"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/workercontroller"
	"go.temporal.io/server/chasm/lib/workercontroller/convert"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace"
	"go.uber.org/fx"
)

var Module = fx.Options(
	fx.Provide(workercontrollerpb.NewWorkerControllerInstanceServiceLayeredClient),
	fx.Provide(New),
	fx.Provide(func(c *Client) wciclient.ChasmBackend { return c }),
)

type Params struct {
	fx.In

	Service       workercontrollerpb.WorkerControllerInstanceServiceClient
	DynamicConfig *dynamicconfig.Collection
	// Frontend, history and worker provide one; the instance count needs it.
	Visibility chasm.VisibilityManager `optional:"true"`
}

// Client must not depend on wciclient.Client: ClientProvider consumes it to build the router.
type Client struct {
	service    workercontrollerpb.WorkerControllerInstanceServiceClient
	visibility chasm.VisibilityManager
	enabled    dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]string]
	inProcess  dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]string]
	remote     dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]string]
}

var _ wciclient.ChasmBackend = (*Client)(nil)

func New(p Params) *Client {
	return &Client{
		service:    p.Service,
		visibility: p.Visibility,
		enabled:    wciclient.WorkerControllerEnabledComputeProviders.Get(p.DynamicConfig),
		inProcess:  workercontroller.InProcessComputeProviders.Get(p.DynamicConfig),
		remote:     workercontroller.RemoteComputeProviders.Get(p.DynamicConfig),
	}
}

// mapError translates CHASM errors, which cross gRPC as plain serviceerrors, onto ASW's sentinels.
func mapError(err error) error {
	if err == nil {
		return nil
	}
	if precondition, ok := errors.AsType[*serviceerror.FailedPrecondition](err); ok {
		switch {
		// Retryable for the caller, through the router; the server sends them as FailedPrecondition so the history
		// client doesn't retry them itself.
		case strings.Contains(precondition.Message, workercontroller.ErrMigrationPending.Error()):
			return fmt.Errorf("%w: %w", wciclient.ErrMigrationPending, serviceerror.NewUnavailable(precondition.Message))
		case strings.Contains(precondition.Message, workercontroller.ErrClosedDuringUpdate.Error()):
			return serviceerror.NewUnavailable(precondition.Message)
		case strings.Contains(precondition.Message, workercontroller.ErrClosed.Error()):
			return fmt.Errorf("%w: %w", wciclient.ErrInstanceClosed, err)
		case strings.Contains(precondition.Message, workercontroller.ErrProviderNotSupportedOnCHASM.Error()):
			return fmt.Errorf("%w: %w", wciclient.ErrProviderNotSupportedOnCHASM, err)
		}
	}
	return err
}

func instanceID(version *deploymentpb.WorkerDeploymentVersion) string {
	return wciclient.GenerateWorkerControllerInstanceWorkflowID(version)
}

func upsertsToCHASM(upserts map[string]iface.ScalingGroupSpecUpdate) map[string]*workercontrollerpb.ScalingGroupSpecUpdate {
	out := make(map[string]*workercontrollerpb.ScalingGroupSpecUpdate, len(upserts))
	for id, u := range upserts {
		out[id] = &workercontrollerpb.ScalingGroupSpecUpdate{Spec: convert.SpecToCHASM(u.Spec), UpdateMask: u.UpdateMask}
	}
	return out
}

func specToWorkflow(specs map[string]*workercontrollerpb.ScalingGroupSpec) *iface.WorkerControllerInstanceSpec {
	out := &iface.WorkerControllerInstanceSpec{ScalingGroupSpecs: make(map[string]iface.ScalingGroupSpec, len(specs))}
	for id, s := range specs {
		out.ScalingGroupSpecs[id] = convert.SpecToWorkflow(s)
	}
	return out
}

// UpdateTaskQueueName only applies to the workflow backend's per-namespace worker.
func (c *Client) UpdateTaskQueueName(context.Context, string) error {
	return nil
}

func (c *Client) WorkerControllerInstanceExists(ctx context.Context, ns *namespace.Namespace, version *deploymentpb.WorkerDeploymentVersion) (bool, error) {
	_, _, err := c.DescribeWorkerControllerInstance(ctx, ns, version)
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) || errors.Is(err, wciclient.ErrInstanceClosed) {
		return false, nil
	}
	return err == nil, err
}

func (c *Client) DescribeWorkerControllerInstance(ctx context.Context, ns *namespace.Namespace, version *deploymentpb.WorkerDeploymentVersion) (*iface.QueryDescribeWorkerControllerInstanceResponse, []byte, error) {
	resp, err := c.service.DescribeWorkerControllerInstance(ctx, &workercontrollerpb.DescribeWorkerControllerInstanceRequest{
		NamespaceId: ns.ID().String(),
		InstanceId:  instanceID(version),
	})
	if err != nil {
		return nil, nil, mapError(err)
	}
	validation, err := convert.ValidationToWorkflow(resp.GetValidationStatus())
	if err != nil {
		return nil, nil, err
	}
	return &iface.QueryDescribeWorkerControllerInstanceResponse{
		DeploymentName:       resp.GetDeploymentName(),
		DeploymentBuildID:    resp.GetBuildId(),
		CreateTime:           resp.GetCreateTime(),
		Spec:                 specToWorkflow(resp.GetScalingGroupSpecs()),
		ConflictToken:        resp.GetConflictToken(),
		LastModifierIdentity: resp.GetLastModifierIdentity(),
		ValidationStatus:     validation,
	}, resp.GetConflictToken(), nil
}

// UncoveredProviders lists the namespace's enabled provider types that CHASM can't run, in neither CHASM list.
// nexus needs no list: the customer's endpoint runs it.
func (c *Client) UncoveredProviders(namespaceName string) []string {
	var out []string
	for _, t := range c.enabled(namespaceName) {
		if !c.RunsProvider(namespaceName, iface.ComputeProviderType(t)) {
			out = append(out, t)
		}
	}
	return out
}

// RunsProvider reports whether a CHASM WCI in the namespace can call the provider: in history or on the WCI process.
func (c *Client) RunsProvider(namespaceName string, providerType iface.ComputeProviderType) bool {
	t := string(providerType)
	return providerType == iface.ComputeProviderTypeNexus || slices.Contains(c.inProcess(namespaceName), t) || slices.Contains(c.remote(namespaceName), t)
}

// CountRunningInstances counts running CHASM WCIs, as listed.
func (c *Client) CountRunningInstances(ctx context.Context, ns *namespace.Namespace) (int64, error) {
	if c.visibility == nil {
		return 0, serviceerror.NewUnimplemented("counting CHASM worker controller instances needs a visibility manager in this service")
	}
	resp, err := chasm.CountExecutions[*workercontroller.WorkerControllerInstance](
		chasm.NewVisibilityManagerContext(ctx, c.visibility),
		&chasm.CountExecutionsRequest{NamespaceName: ns.Name().String(), Query: workercontroller.RunningListQuery},
	)
	if err != nil {
		return 0, err
	}
	return resp.Count, nil
}

func (c *Client) UpdateWorkerControllerInstance(
	ctx context.Context,
	ns *namespace.Namespace,
	version *deploymentpb.WorkerDeploymentVersion,
	conflictToken []byte,
	identity string,
	upsertScalingGroups map[string]iface.ScalingGroupSpecUpdate,
	removeScalingGroups []string,
) (*iface.UpdateWorkerControllerInstanceResponse, error) {
	upserts := upsertsToCHASM(upsertScalingGroups)
	resp, err := c.service.UpdateWorkerControllerInstance(ctx, &workercontrollerpb.UpdateWorkerControllerInstanceRequest{
		NamespaceId:         ns.ID().String(),
		InstanceId:          instanceID(version),
		DeploymentName:      version.GetDeploymentName(),
		BuildId:             version.GetBuildId(),
		ConflictToken:       conflictToken,
		Identity:            identity,
		UpsertScalingGroups: upserts,
		RemoveScalingGroups: removeScalingGroups,
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &iface.UpdateWorkerControllerInstanceResponse{Spec: specToWorkflow(resp.GetScalingGroupSpecs())}, nil
}

func (c *Client) ValidateWorkerControllerInstanceSpec(
	ctx context.Context,
	ns *namespace.Namespace,
	version *deploymentpb.WorkerDeploymentVersion,
	identity string,
	upsertScalingGroups map[string]iface.ScalingGroupSpecUpdate,
	removeScalingGroups []string,
) error {
	upserts := upsertsToCHASM(upsertScalingGroups)
	_, err := c.service.ValidateWorkerControllerInstanceSpec(ctx, &workercontrollerpb.ValidateWorkerControllerInstanceSpecRequest{
		NamespaceId:         ns.ID().String(),
		InstanceId:          instanceID(version),
		Identity:            identity,
		UpsertScalingGroups: upserts,
		RemoveScalingGroups: removeScalingGroups,
	})
	return mapError(err)
}

func (c *Client) DeleteWorkerControllerInstance(ctx context.Context, ns *namespace.Namespace, version *deploymentpb.WorkerDeploymentVersion, identity string) error {
	_, err := c.service.DeleteWorkerControllerInstance(ctx, &workercontrollerpb.DeleteWorkerControllerInstanceRequest{
		NamespaceId: ns.ID().String(),
		InstanceId:  instanceID(version),
		Identity:    identity,
	})
	return mapError(err)
}

// NotifySessionTaskAdd is unsupported: the router sends session WCIs to the workflow.
func (c *Client) NotifySessionTaskAdd(context.Context, *namespace.Namespace, *deploymentpb.WorkerDeploymentVersion, *iface.WorkerControllerInstanceSessionArgs, *iface.SignalTaskAddRequest) error {
	return serviceerror.NewUnimplemented("session worker controller instances aren't supported on CHASM")
}

// SignalTaskAddEvent keeps the caller's context so the propagated caller type sets the lock
// priority in history (background → low). Alternative if lock waits grow: force
// headers.CallerTypeAPI here for high priority, at the cost of drawing on API rate-limit quotas.
func (c *Client) SignalTaskAddEvent(ctx context.Context, ns *namespace.Namespace, version *deploymentpb.WorkerDeploymentVersion, request *iface.SignalTaskAddRequest) error {
	_, err := c.service.RecordTaskAdd(ctx, &workercontrollerpb.RecordTaskAddRequest{
		NamespaceId: ns.ID().String(),
		InstanceId:  instanceID(version),
		Event:       convert.TaskAddToCHASM(request),
	})
	return mapError(err)
}
