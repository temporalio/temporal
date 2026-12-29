package workercontroller

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	wciconfig "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/compute"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	scalingalgorithm "go.temporal.io/auto-scaled-workers/wci/workflow/scaling_algorithm"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/workercontroller/convert"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.uber.org/fx"
)

type HandlerOptions struct {
	fx.In

	ComputeClient     ComputeClient
	FrontendClient    workflowservice.WorkflowServiceClient
	NamespaceRegistry namespace.Registry
	Logger            log.Logger
	MetricsHandler    metrics.Handler
	StaticConfig      *wciconfig.StaticConfig `optional:"true"`
	DynamicConfig     *dynamicconfig.Collection
}

type handler struct {
	workercontrollerpb.UnimplementedWorkerControllerInstanceServiceServer

	compute    ComputeClient
	frontend   workflowservice.WorkflowServiceClient
	namespaces namespace.Registry
	hostRegion dynamicconfig.StringPropertyFn
	logger     log.Logger
	// workercontroller.scaling_algorithms.enabled, as the workflow checks it.
	enabledAlgorithms  dynamicconfig.TypedPropertyFn[[]string]
	validationInterval func() time.Duration
	metricTags         metricTagsFn
	metricsHandler     metrics.Handler
}

func newHandler(opts HandlerOptions) *handler {
	return &handler{
		compute:    opts.ComputeClient,
		frontend:   opts.FrontendClient,
		namespaces: opts.NamespaceRegistry,
		logger:     opts.Logger,
		hostRegion: hostRegionFn(opts.StaticConfig, opts.DynamicConfig),

		enabledAlgorithms:  wciconfig.WorkerControllerEnabledScalingAlgorithms.Get(opts.DynamicConfig),
		validationInterval: validationIntervalFn(opts.DynamicConfig),
		metricTags:         wciconfig.WorkerControllerMetricTags.Get(opts.DynamicConfig),
		metricsHandler:     opts.MetricsHandler,
	}
}

func refFor(namespaceID, instanceID string) chasm.ComponentRef {
	return chasm.NewComponentRef[*WorkerControllerInstance](chasm.ExecutionKey{NamespaceID: namespaceID, BusinessID: instanceID})
}

// snapshotOf is what a request reads under the lock before working without it.
type snapshotOf struct {
	exists bool
	// activatedToken of a closed instance, carried onto a re-created one with its applied mark.
	activatedToken    string
	appliedTaskAddSeq int64
	state             *workercontrollerpb.WorkerControllerInstanceState
	spec              *iface.WorkerControllerInstanceSpec
	statuses          map[string]iface.ScalingAlgorithmStatus
}

// read returns the current instance; a missing execution reads as an empty, non-existent one.
func read(ctx context.Context, namespaceID, instanceID string) (snapshotOf, error) {
	out, err := chasm.ReadComponent(ctx, refFor(namespaceID, instanceID), func(w *WorkerControllerInstance, cctx chasm.Context, _ any) (snapshotOf, error) {
		if w.Status == workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION {
			return snapshotOf{}, errPendingInvisible
		}
		if w.LifecycleState(cctx).IsClosed() {
			return snapshotOf{activatedToken: w.ActivatedMigrationToken, appliedTaskAddSeq: w.AppliedTaskAddSeq}, ErrClosed
		}
		statuses := map[string]iface.ScalingAlgorithmStatus{}
		for id, field := range w.ScalingGroups {
			if g, ok := field.TryGet(cctx); ok {
				status, err := g.algorithmStatus()
				if err != nil {
					return snapshotOf{}, err
				}
				statuses[id] = status
			}
		}
		return snapshotOf{exists: true, state: common.CloneProto(w.WorkerControllerInstanceState), spec: w.spec(), statuses: statuses}, nil
	}, nil)
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return snapshotOf{spec: &iface.WorkerControllerInstanceSpec{}}, nil
	}
	return out, err
}

func (h *handler) requestContext(namespaceID, deploymentName, buildID string) (compute.RequestContext, error) {
	name, err := h.namespaces.GetNamespaceName(namespace.ID(namespaceID))
	if err != nil {
		return compute.RequestContext{}, err
	}
	return compute.RequestContext{NamespaceID: namespaceID, NamespaceName: name.String(), DeploymentName: deploymentName, DeploymentBuildID: buildID}, nil
}

func (h *handler) algorithmContext(ctx context.Context) context.Context {
	return scalingalgorithm.WithLogger(ctx, log.NewSdkLogger(h.logger))
}

// recordUpdate emits the workflow's updates counter, by outcome. Only a rejected spec is a failure; an unsupported
// provider moves the WCI to the workflow, and our own errors go back to the caller to retry.
func (h *handler) recordUpdate(rc compute.RequestContext, updateType string, err error, specError wcimetrics.ErrorType) {
	errorType := wcimetrics.ErrorTypeNone
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.InvalidArgument](err); !ok {
			return
		}
		errorType = specError
	}
	handler := wciMetrics(h.metricsHandler.WithTags(metrics.NamespaceTag(rc.NamespaceName)), rc.DeploymentName, rc.DeploymentBuildID, "", h.metricTags().IncludeBackendTag)
	wcimetrics.Updates.With(handler).Record(1,
		metrics.StringTag(wcimetrics.UpdateTypeTagName, updateType),
		metrics.StringTag(wcimetrics.ErrorTypeTagName, string(errorType)),
		metrics.StringTag(wcimetrics.ActivityErrorTypeTagName, string(wcimetrics.ActivityErrorTypeNone)))
}

// checkSupported rejects specs CHASM cannot run, so the caller keeps the WCI a workflow.
func (h *handler) checkSupported(namespaceName string, spec *iface.WorkerControllerInstanceSpec) error {
	for _, group := range spec.ScalingGroupSpecs {
		// Without its region this history could never match region IDs; the workflow then applies its own check.
		if len(group.RegionIds) > 0 && h.hostRegion() == "" {
			return ErrRegionsNotSupportedOnCHASM
		}
		if !h.compute.Supports(namespaceName, string(group.Compute.ProviderType)) {
			return ErrProviderNotSupportedOnCHASM
		}
	}
	return nil
}

// validate runs every check that needs no state change; provider checks run without the lock.
// Provider configs of unchangedGroups are not re-validated, as in the workflow.
func (h *handler) validate(ctx context.Context, rc compute.RequestContext, spec *iface.WorkerControllerInstanceSpec, unchangedGroups []string) error {
	if err := spec.Validate(); err != nil {
		return err
	}
	if err := spec.ValidateWorkerSetTargets(); err != nil {
		return err
	}
	if err := h.checkSupported(rc.NamespaceName, spec); err != nil {
		return err
	}
	if err := validateAlgorithms(h.algorithmContext(ctx), spec, algorithmChecksFor(h.compute, h.enabledAlgorithms(), rc.NamespaceName)); err != nil {
		return serviceerror.NewInvalidArgument(err.Error())
	}
	changed := &iface.WorkerControllerInstanceSpec{ScalingGroupSpecs: maps.Clone(spec.ScalingGroupSpecs)}
	for _, id := range unchangedGroups {
		delete(changed.ScalingGroupSpecs, id)
	}
	if err := h.compute.ValidateSpec(ctx, rc, changed); err != nil {
		// Only a provider's answer is a spec error; our own outage goes back to the caller as is, to retry.
		if errors.Is(err, ErrProviderNotSupportedOnCHASM) || !providerOutcome(err) {
			return err
		}
		return serviceerror.NewInvalidArgument(err.Error())
	}
	return nil
}

func upsertsToIface(upserts map[string]*workercontrollerpb.ScalingGroupSpecUpdate) map[string]iface.ScalingGroupSpecUpdate {
	out := make(map[string]iface.ScalingGroupSpecUpdate, len(upserts))
	for id, u := range upserts {
		out[id] = iface.ScalingGroupSpecUpdate{Spec: convert.SpecToWorkflow(u.GetSpec()), UpdateMask: u.GetUpdateMask()}
	}
	return out
}

func specsToCHASM(spec *iface.WorkerControllerInstanceSpec) map[string]*workercontrollerpb.ScalingGroupSpec {
	out := make(map[string]*workercontrollerpb.ScalingGroupSpec, len(spec.ScalingGroupSpecs))
	for id, group := range spec.ScalingGroupSpecs {
		out[id] = convert.SpecToCHASM(group)
	}
	return out
}

// UpdateWorkerControllerInstance validates and registers task queues without the lock, then
// applies the spec with update-with-start (create if missing).
//
//nolint:revive // cognitive complexity 29 (> max enabled 25)
func (h *handler) UpdateWorkerControllerInstance(ctx context.Context, req *workercontrollerpb.UpdateWorkerControllerInstanceRequest) (resp *workercontrollerpb.UpdateWorkerControllerInstanceResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	cur, err := read(ctx, req.GetNamespaceId(), req.GetInstanceId())
	if errors.Is(err, ErrClosed) {
		// Re-create: update-with-start starts a new execution over the closed one.
		cur, err = snapshotOf{spec: &iface.WorkerControllerInstanceSpec{}, activatedToken: cur.activatedToken, appliedTaskAddSeq: cur.appliedTaskAddSeq}, nil
	}
	if err != nil {
		return nil, err
	}
	rc, err := h.requestContext(req.GetNamespaceId(), req.GetDeploymentName(), req.GetBuildId())
	if err != nil {
		return nil, err
	}
	specError := wcimetrics.ErrorTypeInvalidSpec
	defer func() { h.recordUpdate(rc, wcimetrics.UpdateTypeUpdateInstance, err, specError) }()
	// Fails fast; checkConflictToken repeats this under the lock.
	if len(req.GetConflictToken()) > 0 && (!cur.exists || !bytes.Equal(req.GetConflictToken(), cur.state.GetConflictToken())) {
		return nil, errConflictTokenMismatch
	}
	merge := &iface.UpdateWorkerControllerInstanceRequest{
		UpsertScalingGroups: upsertsToIface(req.GetUpsertScalingGroups()),
		RemoveScalingGroups: req.GetRemoveScalingGroups(),
	}
	updated, unchangedGroups, err := iface.BuildUpdatedSpec(cur.spec, merge)
	if err != nil {
		specError = wcimetrics.ErrorTypeBuildUpdatedSpecFailure
		return nil, serviceerror.NewInvalidArgument(err.Error())
	}

	// Zero groups left is an implicit delete, as in the workflow.
	if len(updated.ScalingGroupSpecs) == 0 {
		if !cur.exists {
			return &workercontrollerpb.UpdateWorkerControllerInstanceResponse{}, nil
		}
		return implicitDelete(ctx, req)
	}

	if err := h.validate(ctx, rc, updated, unchangedGroups); err != nil {
		return nil, err
	}
	registrations, err := registerTaskQueues(ctx, h.algorithmContext(ctx), h.frontend, h.compute, h.logger, rc, updated, cur.statuses, h.hostRegion())
	if err != nil {
		return nil, err
	}

	// apply re-merges against the current spec so a concurrent update is not overwritten wholesale.
	apply := func(w *WorkerControllerInstance, mctx chasm.MutableContext) (*workercontrollerpb.UpdateWorkerControllerInstanceResponse, error) {
		if err := w.checkConflictToken(req.GetConflictToken()); err != nil {
			return nil, err
		}
		final, _, err := iface.BuildUpdatedSpec(w.spec(), merge)
		if err != nil {
			return nil, serviceerror.NewInvalidArgument(err.Error())
		}
		if err := final.Validate(); err != nil {
			return nil, err
		}
		if err := final.ValidateWorkerSetTargets(); err != nil {
			return nil, err
		}
		w.applySpec(mctx, specsToCHASM(final), registrations)
		w.LastModifierIdentity = req.GetIdentity()
		w.recordSpecChange(mctx)
		w.healPollTimer(mctx, healTriggerUpdate)
		return &workercontrollerpb.UpdateWorkerControllerInstanceResponse{ScalingGroupSpecs: w.ScalingGroupSpecs, ConflictToken: w.ConflictToken}, nil
	}

	var created *WorkerControllerInstance
	var createdResp *workercontrollerpb.UpdateWorkerControllerInstanceResponse
	result, err := chasm.UpdateWithStartExecution(
		ctx,
		chasm.ExecutionKey{NamespaceID: req.GetNamespaceId(), BusinessID: req.GetInstanceId()},
		func(mctx chasm.MutableContext, _ any) (*WorkerControllerInstance, error) {
			// The instance we read closed meanwhile (handover or delete); its owner may now be the workflow.
			if cur.exists {
				return nil, ErrClosedDuringUpdate
			}
			// Short-term workaround: the engine drops children added by updateFn on create.
			created = NewWorkerControllerInstance(mctx, req.GetDeploymentName(), req.GetBuildId(), nil, h.validationInterval())
			created.carryHandoverMarks(cur)
			resp, err := apply(created, mctx)
			createdResp = resp
			return created, err
		},
		func(w *WorkerControllerInstance, mctx chasm.MutableContext, _ any) (*workercontrollerpb.UpdateWorkerControllerInstanceResponse, error) {
			if w == created {
				return createdResp, nil
			}
			if err := w.CheckMutable(); err != nil {
				return nil, err
			}
			// Every spec change rotates the token, so a different one means the checks above ran on another spec; a
			// read that found no instance has none.
			if !bytes.Equal(w.ConflictToken, cur.state.GetConflictToken()) {
				return nil, errSpecChangedDuringUpdate
			}
			return apply(w, mctx)
		},
		nil,
		// Update a running instance in place; start over a closed one.
		chasm.WithBusinessIDPolicy(chasm.BusinessIDReusePolicyAllowDuplicate, chasm.BusinessIDConflictPolicyUseExisting),
	)
	if err != nil {
		return nil, err
	}
	return result.UpdateOutput, nil
}

func implicitDelete(ctx context.Context, req *workercontrollerpb.UpdateWorkerControllerInstanceRequest) (*workercontrollerpb.UpdateWorkerControllerInstanceResponse, error) {
	token, _, err := chasm.UpdateComponent(ctx, refFor(req.GetNamespaceId(), req.GetInstanceId()), func(w *WorkerControllerInstance, mctx chasm.MutableContext, _ any) ([]byte, error) {
		if err := w.CheckMutable(); err != nil {
			return nil, err
		}
		if err := w.checkConflictToken(req.GetConflictToken()); err != nil {
			return nil, err
		}
		w.recordSpecChange(mctx)
		return w.ConflictToken, TransitionDelete.Apply(w, mctx, EventDelete{Identity: req.GetIdentity()})
	}, nil)
	if err != nil {
		return nil, err
	}
	return &workercontrollerpb.UpdateWorkerControllerInstanceResponse{ConflictToken: token}, nil
}

func (h *handler) DescribeWorkerControllerInstance(ctx context.Context, req *workercontrollerpb.DescribeWorkerControllerInstanceRequest) (resp *workercontrollerpb.DescribeWorkerControllerInstanceResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	return chasm.ReadComponent(ctx, refFor(req.GetNamespaceId(), req.GetInstanceId()), func(w *WorkerControllerInstance, cctx chasm.Context, _ any) (*workercontrollerpb.DescribeWorkerControllerInstanceResponse, error) {
		if w.Status == workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION {
			return nil, errPendingInvisible
		}
		if w.LifecycleState(cctx).IsClosed() {
			return nil, ErrClosed
		}
		return &workercontrollerpb.DescribeWorkerControllerInstanceResponse{
			DeploymentName:       w.DeploymentName,
			BuildId:              w.BuildId,
			CreateTime:           w.CreateTime,
			ScalingGroupSpecs:    w.ScalingGroupSpecs,
			ConflictToken:        w.ConflictToken,
			LastModifierIdentity: w.LastModifierIdentity,
			ValidationStatus:     w.ValidationStatus,
			Status:               statusNames[w.Status],
		}, nil
	}, nil)
}

func (h *handler) DeleteWorkerControllerInstance(ctx context.Context, req *workercontrollerpb.DeleteWorkerControllerInstanceRequest) (resp *workercontrollerpb.DeleteWorkerControllerInstanceResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	_, _, err = chasm.UpdateComponent(ctx, refFor(req.GetNamespaceId(), req.GetInstanceId()), func(w *WorkerControllerInstance, mctx chasm.MutableContext, _ any) (struct{}, error) {
		if err := w.CheckMutable(); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, TransitionDelete.Apply(w, mctx, EventDelete{Identity: req.GetIdentity()})
	}, nil)
	if err != nil {
		return nil, err
	}
	return &workercontrollerpb.DeleteWorkerControllerInstanceResponse{}, nil
}

// ValidateWorkerControllerInstanceSpec is a dry run: the update's checks, nothing written.
func (h *handler) ValidateWorkerControllerInstanceSpec(ctx context.Context, req *workercontrollerpb.ValidateWorkerControllerInstanceSpecRequest) (resp *workercontrollerpb.ValidateWorkerControllerInstanceSpecResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	cur, err := read(ctx, req.GetNamespaceId(), req.GetInstanceId())
	if err != nil {
		return nil, err
	}
	rc, err := h.requestContext(req.GetNamespaceId(), cur.state.GetDeploymentName(), cur.state.GetBuildId())
	if err != nil {
		return nil, err
	}
	specError := wcimetrics.ErrorTypeInvalidSpec
	defer func() { h.recordUpdate(rc, wcimetrics.UpdateTypeValidateSpec, err, specError) }()
	updated, unchangedGroups, err := iface.BuildUpdatedSpec(cur.spec, &iface.UpdateWorkerControllerInstanceRequest{
		UpsertScalingGroups: upsertsToIface(req.GetUpsertScalingGroups()),
		RemoveScalingGroups: req.GetRemoveScalingGroups(),
	})
	if err != nil {
		specError = wcimetrics.ErrorTypeBuildUpdatedSpecFailure
		return nil, serviceerror.NewInvalidArgument(err.Error())
	}
	if err := h.validate(ctx, rc, updated, unchangedGroups); err != nil {
		return nil, err
	}
	return &workercontrollerpb.ValidateWorkerControllerInstanceSpecResponse{}, nil
}

func (h *handler) RecordTaskAdd(ctx context.Context, req *workercontrollerpb.RecordTaskAddRequest) (resp *workercontrollerpb.RecordTaskAddResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	_, _, err = chasm.UpdateComponent(ctx, refFor(req.GetNamespaceId(), req.GetInstanceId()), func(w *WorkerControllerInstance, mctx chasm.MutableContext, _ any) (struct{}, error) {
		if w.Status == workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW {
			w.queueMigrationTaskAdd(mctx, req.GetEvent())
			return struct{}{}, nil
		}
		if err := w.CheckMutable(); err != nil {
			return struct{}{}, err
		}
		w.healPollTimer(mctx, healTriggerTaskAdd)
		return struct{}{}, w.ProcessTaskAdd(mctx, req.GetEvent(), newOrigin(mctx.Now(w), wcimetrics.PathTaskAdd), h.hostRegion())
	}, nil)
	if err != nil {
		return nil, err
	}
	return &workercontrollerpb.RecordTaskAddResponse{}, nil
}

// applySpec sets the spec, reconciles the group children and records a successful validation.
func (w *WorkerControllerInstance) applySpec(ctx chasm.MutableContext, specs map[string]*workercontrollerpb.ScalingGroupSpec, registrations map[string]registration) {
	for id := range w.ScalingGroups {
		if _, ok := specs[id]; !ok {
			delete(w.ScalingGroups, id)
		}
	}
	if w.ScalingGroups == nil {
		w.ScalingGroups = make(chasm.Map[string, *ScalingGroup], len(specs))
	}
	for id := range specs {
		if _, ok := w.ScalingGroups[id]; !ok {
			w.ScalingGroups[id] = chasm.NewComponentField(ctx, NewScalingGroup(id))
		}
	}
	w.ScalingGroupSpecs = specs

	for id, reg := range registrations {
		field, ok := w.ScalingGroups[id]
		if !ok {
			continue
		}
		g := field.Get(ctx)
		if reg.status != nil {
			if err := g.setAlgorithmStatus(reg.status); err != nil {
				ctx.Logger().Warn("Failed to persist registration status")
			}
		}
		// The registration already sized the worker set; record it so the next resize starts from it.
		if reg.size != nil && g.Status == workercontrollerpb.SCALING_GROUP_STATUS_IDLE {
			g.DesiredSize = *reg.size
			g.AppliedSize = *reg.size
		}
	}
	// This update validated the whole spec; a round in progress would report on the old one.
	w.ValidationRound = nil
	w.recordValidation(ctx, nil)
}
