package workercontroller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	wciconfig "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/compute"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/workercontroller/convert"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/resource"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/common/worker_versioning"
	"go.uber.org/fx"
	"google.golang.org/protobuf/proto"
)

var errSpecMissing = errors.New("scaling group has no spec")

type ComputeTaskHandlerOptions struct {
	fx.In

	ComputeClient ComputeClient
	HistoryClient resource.HistoryClient
	Logger        log.Logger
	StaticConfig  *wciconfig.StaticConfig `optional:"true"`
	DynamicConfig *dynamicconfig.Collection
}

// groupCall is what a group task reads under the lock before calling the provider without it.
type groupCall struct {
	rc           compute.RequestContext
	cfg          *iface.ComputeProviderSpec
	providerType string
	destination  string
	size         int32
	// Resize only: the group serves task types in the region this history runs in.
	servesHere bool
}

func readGroupCall(ctx context.Context, ref chasm.ComponentRef, hostRegion string) (groupCall, error) {
	return chasm.ReadComponent(ctx, ref, func(g *ScalingGroup, cctx chasm.Context, _ any) (groupCall, error) {
		root := g.Root.Get(cctx)
		spec, ok := root.ScalingGroupSpecs[g.Id]
		if !ok {
			return groupCall{}, errSpecMissing
		}
		cfg := convert.SpecToWorkflow(spec).Compute
		return groupCall{
			rc:           requestContext(cctx, root),
			cfg:          &cfg,
			providerType: string(cfg.ProviderType),
			destination:  taskDestination(spec),
			size:         g.DesiredSize,
			servesHere:   len(root.spec().EffectiveTaskTypesForGroup(g.Id, hostRegion)) > 0,
		}, nil
	}, nil)
}

func destinationOf(ctx chasm.Context, g *ScalingGroup) string {
	root, ok := g.Root.TryGet(ctx)
	if !ok {
		return ""
	}
	return taskDestination(root.ScalingGroupSpecs[g.Id])
}

func failureOf(err error) *failurepb.Failure {
	return &failurepb.Failure{Message: err.Error()}
}

// ResizeTaskHandler drives UpdateWorkerSetSize; retries go through BACKING_OFF, not task retry.
type ResizeTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*workercontrollerpb.ResizeTask]
	client     ComputeClient
	hostRegion dynamicconfig.StringPropertyFn
}

func NewResizeTaskHandler(opts ComputeTaskHandlerOptions) *ResizeTaskHandler {
	return &ResizeTaskHandler{client: opts.ComputeClient, hostRegion: hostRegionFn(opts.StaticConfig, opts.DynamicConfig)}
}

func (h *ResizeTaskHandler) Validate(ctx chasm.Context, g *ScalingGroup, _ chasm.TaskInvocation, task *workercontrollerpb.ResizeTask) (bool, error) {
	return g.Status == workercontrollerpb.SCALING_GROUP_STATUS_SCALING && g.Attempt == task.GetAttempt() && g.rootRunning(ctx), nil
}

func (h *ResizeTaskHandler) Execute(ctx context.Context, ref chasm.ComponentRef, _ chasm.TaskAttributes, _ *workercontrollerpb.ResizeTask) error {
	call, err := readGroupCall(ctx, ref, h.hostRegion())
	if errors.Is(err, errSpecMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	path := h.client.ComputePath(call.rc.NamespaceName, call.providerType)
	callErr := h.client.UpdateWorkerSetSize(ctx, call.rc, call.cfg, call.size)
	_, _, err = chasm.UpdateComponent(ctx, ref, func(g *ScalingGroup, mctx chasm.MutableContext, _ any) (struct{}, error) {
		h := withComputePath(metricsFor(mctx, g.Root.Get(mctx), call.providerType), path)
		switch {
		case callErr == nil:
			recordOperation(h, wcimetrics.OperationTypeUpdateWorkerSetSize, wcimetrics.ErrorTypeNone)
			wcimetrics.TargetWorkerCount.With(h).Record(float64(call.size))
			return struct{}{}, g.CompleteResize(mctx, call.size, call.destination, h)
		case retryable(callErr) && (call.servesHere || g.ResizeFailures+1 < maxInactiveResizeAttempts):
			// Each failed call counts, so an outage that keeps the group retrying still shows in operations.
			recordOperation(h, wcimetrics.OperationTypeUpdateWorkerSetSize, computeErrorType(callErr))
			// Counts calls that failed, including this one; a stale success isn't one.
			next := mctx.Now(g).Add(resizeBackoff.ComputeNextDelay(0, int(g.ResizeFailures+1), callErr))
			return struct{}{}, TransitionResizeRetryable.Apply(g, mctx, EventResizeRetryable{Failure: failureOf(callErr), NextAttemptTime: next})
		case retryable(callErr):
			// Another region's group, e.g. carried over a failover: give up as the workflow does, without failing
			// validation, since that region may be the one that is down.
			recordOperation(h, wcimetrics.OperationTypeUpdateWorkerSetSize, computeErrorType(callErr))
			return struct{}{}, TransitionResizeFailed.Apply(g, mctx, EventResizeFailed{Failure: failureOf(callErr)})
		default:
			recordOperation(h, wcimetrics.OperationTypeUpdateWorkerSetSize, computeErrorType(callErr))
			if err := TransitionResizeFailed.Apply(g, mctx, EventResizeFailed{Failure: failureOf(callErr)}); err != nil {
				return struct{}{}, err
			}
			g.Root.Get(mctx).recordValidation(mctx, callErr)
			return struct{}{}, nil
		}
	}, nil)
	return destinationDown(callErr, err)
}

// ScalingGroupBackoffTaskHandler ends a resize backoff. It does no I/O; it is a side-effect timer so a
// standby keeps it for ChasmStandbyTaskDiscardDelay, since nothing else leaves BACKING_OFF.
type ScalingGroupBackoffTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*workercontrollerpb.ScalingGroupBackoffTask]
}

func (h *ScalingGroupBackoffTaskHandler) Validate(ctx chasm.Context, g *ScalingGroup, _ chasm.TaskInvocation, task *workercontrollerpb.ScalingGroupBackoffTask) (bool, error) {
	return g.backoffCurrent(ctx, task), nil
}

func (h *ScalingGroupBackoffTaskHandler) Execute(ctx context.Context, ref chasm.ComponentRef, _ chasm.TaskAttributes, task *workercontrollerpb.ScalingGroupBackoffTask) error {
	_, _, err := chasm.UpdateComponent(ctx, ref, func(g *ScalingGroup, mctx chasm.MutableContext, _ any) (struct{}, error) {
		if !g.backoffCurrent(mctx, task) {
			return struct{}{}, nil
		}
		return struct{}{}, TransitionBackoffElapsed.Apply(g, mctx, EventBackoffElapsed{Destination: destinationOf(mctx, g)})
	}, nil)
	return err
}

func (g *ScalingGroup) backoffCurrent(ctx chasm.Context, task *workercontrollerpb.ScalingGroupBackoffTask) bool {
	return g.Status == workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF && g.Attempt == task.GetAttempt() && g.rootRunning(ctx)
}

// InvokeTaskHandler drives InvokeWorker; see finishInvoke for the hand-off.
type InvokeTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*workercontrollerpb.InvokeTask]
	client ComputeClient
}

func NewInvokeTaskHandler(opts ComputeTaskHandlerOptions) *InvokeTaskHandler {
	return &InvokeTaskHandler{client: opts.ComputeClient}
}

func (h *InvokeTaskHandler) Validate(ctx chasm.Context, g *ScalingGroup, _ chasm.TaskInvocation, task *workercontrollerpb.InvokeTask) (bool, error) {
	return g.InflightInvokeId == task.GetRequestId() && g.InflightInvokeAttempt == task.GetAttempt() && g.rootRunning(ctx), nil
}

func (h *InvokeTaskHandler) Execute(ctx context.Context, ref chasm.ComponentRef, _ chasm.TaskAttributes, task *workercontrollerpb.InvokeTask) error {
	call, err := readGroupCall(ctx, ref, "")
	if errors.Is(err, errSpecMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	path := h.client.ComputePath(call.rc.NamespaceName, call.providerType)
	callErr := h.client.InvokeWorker(ctx, call.rc, call.cfg, strconv.FormatInt(task.GetRequestId(), 10))
	_, _, err = chasm.UpdateComponent(ctx, ref, func(g *ScalingGroup, mctx chasm.MutableContext, _ any) (struct{}, error) {
		g.Root.Get(mctx).finishInvoke(mctx, g, call.providerType, path, call.destination, callErr)
		return struct{}{}, nil
	}, nil)
	return destinationDown(callErr, err)
}

// ValidateSpecTaskHandler fires at next_validation_time, checks algorithms in history, starts a round of
// per-group provider validations on the outbound queue, since a timer task gets only 3 s, then re-arms.
// A side-effect timer, so a standby keeps it for ChasmStandbyTaskDiscardDelay.
type ValidateSpecTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*workercontrollerpb.ValidateSpecTask]
	client             ComputeClient
	logger             log.Logger
	enabledAlgorithms  dynamicconfig.TypedPropertyFn[[]string]
	validationInterval func() time.Duration
}

func NewValidateSpecTaskHandler(opts ComputeTaskHandlerOptions) *ValidateSpecTaskHandler {
	return &ValidateSpecTaskHandler{
		client:             opts.ComputeClient,
		logger:             opts.Logger,
		enabledAlgorithms:  wciconfig.WorkerControllerEnabledScalingAlgorithms.Get(opts.DynamicConfig),
		validationInterval: validationIntervalFn(opts.DynamicConfig),
	}
}

func algorithmChecksFor(client ComputeClient, enabled []string, namespaceName string) algorithmChecks {
	return algorithmChecks{
		enabled: enabled,
		launchStrategy: func(providerType string) (compute.LaunchStrategy, bool) {
			return client.LaunchStrategy(namespaceName, providerType)
		},
	}
}

func (h *ValidateSpecTaskHandler) Validate(_ chasm.Context, w *WorkerControllerInstance, _ chasm.TaskInvocation, task *workercontrollerpb.ValidateSpecTask) (bool, error) {
	return w.Status == workercontrollerpb.WCI_STATUS_RUNNING && proto.Equal(task.GetValidationTime(), w.NextValidationTime), nil
}

func (h *ValidateSpecTaskHandler) Execute(ctx context.Context, ref chasm.ComponentRef, _ chasm.TaskAttributes, task *workercontrollerpb.ValidateSpecTask) error {
	_, _, err := chasm.UpdateComponent(ctx, ref, func(w *WorkerControllerInstance, mctx chasm.MutableContext, _ any) (struct{}, error) {
		// Re-armed while this one waited; the newer validation applies instead.
		if w.Status != workercontrollerpb.WCI_STATUS_RUNNING || !proto.Equal(task.GetValidationTime(), w.NextValidationTime) {
			return struct{}{}, nil
		}
		w.armValidationTimer(mctx, mctx.Now(w).Add(h.validationInterval()))
		// Covers a WCI that gets no task-adds; the validation timer is a separate task.
		w.healPollTimer(mctx, healTriggerValidation)
		rc := requestContext(mctx, w)
		if err := validateAlgorithms(w.algorithmContext(mctx), w.spec(), algorithmChecksFor(h.client, h.enabledAlgorithms(), rc.NamespaceName)); err != nil {
			w.ValidationRound = nil
			recordOperation(metricsFor(mctx, w, ""), wcimetrics.OperationTypeValidateSpec, wcimetrics.ErrorTypeInvalidSpec)
			w.recordValidation(mctx, err)
			return struct{}{}, nil
		}
		w.startValidationRound(mctx, task.GetValidationTime())
		return struct{}{}, nil
	}, nil)
	return err
}

// ValidateGroupTaskHandler validates one group's provider config on the outbound queue, under that provider's
// limiter and breaker, and reports it to the round.
type ValidateGroupTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*workercontrollerpb.ValidateGroupTask]
	client ComputeClient
	logger log.Logger
}

func NewValidateGroupTaskHandler(opts ComputeTaskHandlerOptions) *ValidateGroupTaskHandler {
	return &ValidateGroupTaskHandler{client: opts.ComputeClient, logger: opts.Logger}
}

func (h *ValidateGroupTaskHandler) Validate(ctx chasm.Context, g *ScalingGroup, _ chasm.TaskInvocation, task *workercontrollerpb.ValidateGroupTask) (bool, error) {
	root, ok := g.Root.TryGet(ctx)
	return ok && root.validationPending(g.Id, task.GetValidationTime()), nil
}

func (h *ValidateGroupTaskHandler) Execute(ctx context.Context, ref chasm.ComponentRef, _ chasm.TaskAttributes, task *workercontrollerpb.ValidateGroupTask) error {
	type input struct {
		rc   compute.RequestContext
		spec *iface.WorkerControllerInstanceSpec
	}
	in, err := chasm.ReadComponent(ctx, ref, func(g *ScalingGroup, cctx chasm.Context, _ any) (input, error) {
		root := g.Root.Get(cctx)
		spec, ok := root.ScalingGroupSpecs[g.Id]
		if !ok {
			return input{}, errSpecMissing
		}
		one := &iface.WorkerControllerInstanceSpec{ScalingGroupSpecs: map[string]iface.ScalingGroupSpec{g.Id: convert.SpecToWorkflow(spec)}}
		return input{rc: requestContext(cctx, root), spec: one}, nil
	}, nil)
	if errors.Is(err, errSpecMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	callErr := h.client.ValidateSpec(ctx, in.rc, in.spec)
	transient := callErr != nil && !providerOutcome(callErr)
	if transient {
		h.logger.Warn("Transient failure validating WCI scaling group", tag.Error(callErr))
	}
	_, _, err = chasm.UpdateComponent(ctx, ref, func(g *ScalingGroup, mctx chasm.MutableContext, _ any) (struct{}, error) {
		root := g.Root.Get(mctx)
		if root.validationPending(g.Id, task.GetValidationTime()) {
			root.recordGroupValidation(mctx, g.Id, callErr, transient)
		}
		return struct{}{}, nil
	}, nil)
	return destinationDown(callErr, err)
}

// validateAlgorithms checks each group's algorithm config; CPU-only.
// algorithmChecks are the workflow's ValidateSpec checks beyond the algorithm config.
type algorithmChecks struct {
	// nil enables all, as in the workflow.
	enabled        []string
	launchStrategy func(providerType string) (compute.LaunchStrategy, bool)
}

func validateAlgorithms(algoCtx context.Context, spec *iface.WorkerControllerInstanceSpec, checks algorithmChecks) error {
	for id, group := range spec.ScalingGroupSpecs {
		if group.Scaling == nil {
			continue
		}
		if checks.enabled != nil && !slices.Contains(checks.enabled, string(group.Scaling.ScalingAlgorithm)) {
			return fmt.Errorf("%s: Could not instantiate scaling algorithm with type '%s'", id, group.Scaling.ScalingAlgorithm)
		}
		algo, config, err := algorithmFor(algoCtx, group)
		if err != nil {
			return fmt.Errorf("%s: %w", id, err)
		}
		if err := algo.ValidateConfig(algoCtx, config); err != nil {
			return fmt.Errorf("%s: %w", id, err)
		}
		if strategy, ok := checks.launchStrategy(string(group.Compute.ProviderType)); ok && !slices.Contains(algo.CompatibleLaunchStrategies(), strategy) {
			return fmt.Errorf("%s: Scaling Algorithm '%s' is not compatible with compute provider '%s'", id, group.Scaling.ScalingAlgorithm, group.Compute.ProviderType)
		}
	}
	return nil
}

// SignalVersionWorkflowTaskHandler sends the newest validation status to the version workflow.
type SignalVersionWorkflowTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*workercontrollerpb.SignalVersionWorkflowTask]
	historyClient resource.HistoryClient
}

func NewSignalVersionWorkflowTaskHandler(opts ComputeTaskHandlerOptions) *SignalVersionWorkflowTaskHandler {
	return &SignalVersionWorkflowTaskHandler{historyClient: opts.HistoryClient}
}

func (h *SignalVersionWorkflowTaskHandler) Validate(_ chasm.Context, w *WorkerControllerInstance, _ chasm.TaskInvocation, task *workercontrollerpb.SignalVersionWorkflowTask) (bool, error) {
	return w.Status == workercontrollerpb.WCI_STATUS_RUNNING && proto.Equal(task.GetLastValidationTime(), w.ValidationStatus.GetLastValidationTime()), nil
}

func (h *SignalVersionWorkflowTaskHandler) Execute(ctx context.Context, ref chasm.ComponentRef, _ chasm.TaskAttributes, _ *workercontrollerpb.SignalVersionWorkflowTask) error {
	req, err := chasm.ReadComponent(ctx, ref, func(w *WorkerControllerInstance, cctx chasm.Context, _ any) (*historyservice.SignalWorkflowExecutionRequest, error) {
		status, err := convert.ValidationToWorkflow(w.ValidationStatus)
		if err != nil {
			return nil, err
		}
		input, err := sdk.PreferProtoDataConverter.ToPayloads(status)
		if err != nil {
			return nil, err
		}
		ns := cctx.NamespaceEntry()
		version := worker_versioning.ExternalWorkerDeploymentVersionToString(&deploymentpb.WorkerDeploymentVersion{DeploymentName: w.DeploymentName, BuildId: w.BuildId})
		return &historyservice.SignalWorkflowExecutionRequest{
			NamespaceId: ns.ID().String(),
			SignalRequest: &workflowservice.SignalWorkflowExecutionRequest{
				Namespace: ns.Name().String(),
				WorkflowExecution: &commonpb.WorkflowExecution{
					WorkflowId: worker_versioning.WorkerDeploymentVersionWorkflowIDPrefix + worker_versioning.WorkerDeploymentVersionDelimiter + version,
				},
				SignalName: worker_versioning.SignalSyncValidationStatus,
				Input:      input,
				Identity:   "history-service",
			},
		}, nil
	}, nil)
	if err != nil {
		return err
	}
	_, err = h.historyClient.SignalWorkflowExecution(ctx, req)
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return nil
	}
	return err
}
