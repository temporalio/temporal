package workercontroller

import (
	"context"
	"errors"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/workercontroller/convert"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
)

// The handover RPCs: CHASM as the target of a workflow-to-CHASM handover, and the request that starts the
// reverse.

// CreateFromMigrationState prepares a workflow → CHASM handover: the instance is created pending.
// Repeating it with the same token is a no-op; any other existing instance rejects it.
func (h *handler) CreateFromMigrationState(ctx context.Context, req *workercontrollerpb.CreateFromMigrationStateRequest) (resp *workercontrollerpb.CreateFromMigrationStateResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	spec := &iface.WorkerControllerInstanceSpec{ScalingGroupSpecs: map[string]iface.ScalingGroupSpec{}}
	for id, group := range req.GetState().GetScalingGroupSpecs() {
		spec.ScalingGroupSpecs[id] = convert.SpecToWorkflow(group)
	}
	name, err := h.namespaces.GetNamespaceName(namespace.ID(req.GetNamespaceId()))
	if err != nil {
		return nil, err
	}
	if err := h.checkSupported(name.String(), spec); err != nil {
		return nil, err
	}
	if err := spec.Validate(); err != nil {
		return nil, serviceerror.NewInvalidArgument(err.Error())
	}
	if err := spec.ValidateWorkerSetTargets(); err != nil {
		return nil, err
	}
	if req.GetMigrationToken() == "" || req.GetExpireTime() == nil {
		return nil, serviceerror.NewInvalidArgument("migration token and expire time are required")
	}

	// A late prepare can replace a deleted instance; keep its token so a retried activation still succeeds.
	// Not atomic with the start: the engine doesn't expose the run it replaces.
	activatedToken, err := readActivatedToken(ctx, req.GetNamespaceId(), req.GetInstanceId())
	if err != nil {
		return nil, err
	}
	start := func() error {
		_, err := chasm.StartExecution(
			ctx,
			chasm.ExecutionKey{NamespaceID: req.GetNamespaceId(), BusinessID: req.GetInstanceId()},
			func(mctx chasm.MutableContext, req *workercontrollerpb.CreateFromMigrationStateRequest) (*WorkerControllerInstance, error) {
				w := NewWorkerControllerInstanceFromMigration(mctx, req.GetState(), req.GetScalingGroups(), req.GetMigrationToken(), req.GetExpireTime().AsTime())
				w.ActivatedMigrationToken = activatedToken
				return w, nil
			},
			req,
		)
		return err
	}
	err = start()
	if _, ok := errors.AsType[*chasm.ExecutionAlreadyStartedError](err); ok {
		aborted, abortErr := abortExpiredTarget(ctx, req)
		if abortErr != nil {
			return nil, abortErr
		}
		if aborted {
			err = start()
		}
	}
	if _, ok := errors.AsType[*chasm.ExecutionAlreadyStartedError](err); ok {
		return &workercontrollerpb.CreateFromMigrationStateResponse{}, h.checkSameMigration(ctx, req)
	}
	if err != nil {
		return nil, err
	}
	return &workercontrollerpb.CreateFromMigrationStateResponse{}, nil
}

// abortExpiredTarget aborts another handover's pending target past its activation deadline, as its deadline timer
// would have; with that timer lost, the target would fail every later prepare.
func abortExpiredTarget(ctx context.Context, req *workercontrollerpb.CreateFromMigrationStateRequest) (bool, error) {
	aborted, _, err := chasm.UpdateComponent(ctx, refFor(req.GetNamespaceId(), req.GetInstanceId()), func(w *WorkerControllerInstance, mctx chasm.MutableContext, _ any) (bool, error) {
		if w.Status != workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION || w.MigrationToken == req.GetMigrationToken() ||
			w.ActivationDeadline == nil || mctx.Now(w).Before(w.ActivationDeadline.AsTime()) {
			return false, nil
		}
		ActivationDeadlineAbortCount.With(metricsFor(mctx, w, "")).Record(1, metrics.StringTag(deadlineTriggerTagName, deadlineTriggerPrepare))
		return true, TransitionPendingMigrationAborted.Apply(w, mctx, EventPendingMigrationAborted{})
	}, nil)
	return aborted, err
}

// readActivatedToken returns the current execution's activated token; empty when there is none.
func readActivatedToken(ctx context.Context, namespaceID, instanceID string) (string, error) {
	token, err := chasm.ReadComponent(ctx, refFor(namespaceID, instanceID), func(w *WorkerControllerInstance, _ chasm.Context, _ any) (string, error) {
		return w.ActivatedMigrationToken, nil
	}, nil)
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return "", nil
	}
	return token, err
}

func (h *handler) checkSameMigration(ctx context.Context, req *workercontrollerpb.CreateFromMigrationStateRequest) error {
	_, err := chasm.ReadComponent(ctx, refFor(req.GetNamespaceId(), req.GetInstanceId()), func(w *WorkerControllerInstance, _ chasm.Context, _ any) (struct{}, error) {
		if w.MigrationToken == req.GetMigrationToken() && (w.Status == workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION || w.Status == workercontrollerpb.WCI_STATUS_RUNNING) {
			return struct{}{}, nil
		}
		return struct{}{}, serviceerror.NewAlreadyExistsf("worker controller instance %q already exists", req.GetInstanceId())
	}, nil)
	return err
}

// ActivateMigration commits a workflow → CHASM handover and replays the queued task-adds with it.
func (h *handler) ActivateMigration(ctx context.Context, req *workercontrollerpb.ActivateMigrationRequest) (resp *workercontrollerpb.ActivateMigrationResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	_, _, err = chasm.UpdateComponent(ctx, refFor(req.GetNamespaceId(), req.GetInstanceId()), func(w *WorkerControllerInstance, mctx chasm.MutableContext, _ any) (struct{}, error) {
		// A retried activation; the instance may since have been deleted or migrated back.
		if w.ActivatedMigrationToken != "" && w.ActivatedMigrationToken == req.GetMigrationToken() {
			// Live, or handing over to the workflow: take what the source queued since. The mark travels with
			// the token onto a re-created instance, so nothing applies twice.
			live := w.Status == workercontrollerpb.WCI_STATUS_RUNNING || w.Status == workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW
			if req.GetFirstTaskAddSeq() > 0 && live {
				return struct{}{}, w.applyQueuedTaskAdds(mctx, req.GetFirstTaskAddSeq(), req.GetPendingTaskAdds(), h.hostRegion())
			}
			return struct{}{}, nil
		}
		if w.MigrationToken != req.GetMigrationToken() || w.Status != workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION {
			return struct{}{}, ErrMigrationNotPending
		}
		if err := TransitionMigrationActivated.Apply(w, mctx, EventMigrationActivated{ValidationInterval: h.validationInterval()}); err != nil {
			return struct{}{}, err
		}
		w.applyActivationStatuses(mctx, req.GetAlgorithmStatuses())
		return struct{}{}, w.applyQueuedTaskAdds(mctx, req.GetFirstTaskAddSeq(), req.GetPendingTaskAdds(), h.hostRegion())
	}, nil)
	if err != nil {
		return nil, err
	}
	return &workercontrollerpb.ActivateMigrationResponse{}, nil
}

// AbortMigration closes a pending target; a missing or already aborted one is success.
func (h *handler) AbortMigration(ctx context.Context, req *workercontrollerpb.AbortMigrationRequest) (resp *workercontrollerpb.AbortMigrationResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	_, _, err = chasm.UpdateComponent(ctx, refFor(req.GetNamespaceId(), req.GetInstanceId()), func(w *WorkerControllerInstance, mctx chasm.MutableContext, _ any) (struct{}, error) {
		if w.MigrationToken != req.GetMigrationToken() {
			return struct{}{}, ErrMigrationNotPending
		}
		switch w.Status {
		case workercontrollerpb.WCI_STATUS_MIGRATION_ABORTED:
			return struct{}{}, nil
		case workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION:
			return struct{}{}, TransitionPendingMigrationAborted.Apply(w, mctx, EventPendingMigrationAborted{})
		default:
			return struct{}{}, ErrMigrationNotPending
		}
	}, nil)
	var notFound *serviceerror.NotFound
	if err != nil && !errors.As(err, &notFound) {
		return nil, err
	}
	return &workercontrollerpb.AbortMigrationResponse{}, nil
}

// MigrateToWorkflow hands the WCI back to the workflow backend; repeating it while migrating is a no-op.
func (h *handler) MigrateToWorkflow(ctx context.Context, req *workercontrollerpb.MigrateToWorkflowRequest) (resp *workercontrollerpb.MigrateToWorkflowResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	_, _, err = chasm.UpdateComponent(ctx, refFor(req.GetNamespaceId(), req.GetInstanceId()), func(w *WorkerControllerInstance, mctx chasm.MutableContext, _ any) (struct{}, error) {
		if w.Status == workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW {
			return struct{}{}, nil
		}
		if err := w.CheckMutable(); err != nil {
			return struct{}{}, err
		}
		if w.usesNexusCompute() {
			return struct{}{}, ErrNexusComputeCHASMOnly
		}
		// Doubles as the workflow start request ID and the activate update ID, so retries de-duplicate.
		// Unique across CHASM runs: a repeated token would match an earlier workflow run's start and activation.
		token := "chasm:" + uuid.NewString()
		return struct{}{}, TransitionMigrateToWorkflow.Apply(w, mctx, EventMigrateToWorkflow{Token: token})
	}, nil)
	if err != nil {
		return nil, err
	}
	return &workercontrollerpb.MigrateToWorkflowResponse{}, nil
}

// applyActivationStatuses replaces the prepared statuses with the source's as of its freeze, before the queue
// replays. Empty means the source sent none, so the prepared ones stay.
func (w *WorkerControllerInstance) applyActivationStatuses(mctx chasm.MutableContext, statuses map[string]*commonpb.Payload) {
	if len(statuses) == 0 {
		return
	}
	for id, field := range w.ScalingGroups {
		if g, ok := field.TryGet(mctx); ok {
			g.AlgorithmStatus = statuses[id]
		}
	}
}
