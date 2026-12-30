package workercontroller

import (
	"context"
	"errors"
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	wciconfig "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/handover"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/workercontroller/convert"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/chasm/lib/workercontroller/handoverstate"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/resource"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.uber.org/fx"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type MigrateToWorkflowTaskHandlerOptions struct {
	fx.In

	HistoryClient  resource.HistoryClient
	DynamicConfig  *dynamicconfig.Collection
	MetricsHandler metrics.Handler
	StaticConfig   *wciconfig.StaticConfig `optional:"true"`
}

// MigrateToWorkflowTaskHandler coordinates the CHASM → workflow handover: it starts the workflow
// pending, activates it, then marks the root MIGRATED; a definitive failure resumes the root.
type MigrateToWorkflowTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*workercontrollerpb.MigrateToWorkflowTask]
	historyClient  resource.HistoryClient
	taskQueue      dynamicconfig.StringPropertyFn
	pendingTTL     dynamicconfig.DurationPropertyFn
	metricsHandler metrics.Handler
	metricTags     metricTagsFn
	hostRegion     dynamicconfig.StringPropertyFn
	// Re-arms validation if the handover aborts.
	validationInterval func() time.Duration
}

func NewMigrateToWorkflowTaskHandler(opts MigrateToWorkflowTaskHandlerOptions) *MigrateToWorkflowTaskHandler {
	return &MigrateToWorkflowTaskHandler{
		historyClient:  opts.HistoryClient,
		taskQueue:      WorkflowTaskQueue.Get(opts.DynamicConfig),
		pendingTTL:     wciconfig.WorkerControllerCHASMMigrationPendingTTL.Get(opts.DynamicConfig),
		metricsHandler: opts.MetricsHandler,
		metricTags:     wciconfig.WorkerControllerMetricTags.Get(opts.DynamicConfig),
		hostRegion:     hostRegionFn(opts.StaticConfig, opts.DynamicConfig),

		validationInterval: validationIntervalFn(opts.DynamicConfig),
	}
}

func (h *MigrateToWorkflowTaskHandler) Validate(_ chasm.Context, w *WorkerControllerInstance, _ chasm.TaskInvocation, _ *workercontrollerpb.MigrateToWorkflowTask) (bool, error) {
	return w.Status == workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW, nil
}

// WorkflowTargetRequest is a CHASM-to-workflow handover, as the workflow target needs it.
type WorkflowTargetRequest struct {
	// Starts the workflow pending; Prepare only.
	Start       *historyservice.StartWorkflowExecutionRequest
	NamespaceID string
	Namespace   string
	WorkflowID  string
	Token       string
	// Task-adds queued while migrating, as of the read.
	TaskAdds []*iface.SignalTaskAddRequest
}

// unconfirmedTaskAdds: the accepted activation carried the sealed prefix; only the rest may not have reached the
// workflow.
func unconfirmedTaskAdds(w *WorkerControllerInstance) []*iface.SignalTaskAddRequest {
	return queuedTaskAdds(w)[min(int(w.MigrationTaskAddsSent), len(w.MigrationTaskAdds)):]
}

func queuedTaskAdds(w *WorkerControllerInstance) []*iface.SignalTaskAddRequest {
	out := make([]*iface.SignalTaskAddRequest, len(w.MigrationTaskAdds))
	for i, event := range w.MigrationTaskAdds {
		out[i] = convert.TaskAddToWorkflow(event)
	}
	return out
}

//nolint:revive // cognitive complexity 28 (> max enabled 25)
func (h *MigrateToWorkflowTaskHandler) Execute(ctx context.Context, ref chasm.ComponentRef, _ chasm.TaskAttributes, _ *workercontrollerpb.MigrateToWorkflowTask) error {
	// An update, not a read: it seals the queue it sends, so later task-adds open new entries.
	target, _, err := chasm.UpdateComponent(ctx, ref, func(w *WorkerControllerInstance, cctx chasm.MutableContext, _ any) (WorkflowTargetRequest, error) {
		w.sealMigrationTaskAdds()
		groups := make(map[string]*workercontrollerpb.ScalingGroupState, len(w.ScalingGroups))
		for id, field := range w.ScalingGroups {
			if g, ok := field.TryGet(cctx); ok {
				groups[id] = g.ScalingGroupState
			}
		}
		ns := cctx.NamespaceEntry()
		args, err := handoverstate.CHASMStateToWorkflow(ns.Name().String(), ns.ID().String(), w.WorkerControllerInstanceState, groups)
		if err != nil {
			return WorkflowTargetRequest{}, err
		}
		// Past due by activation, so the workflow polls at once and catches task-adds rejected while migrating.
		args.State.NextPollTime = timestamppb.New(cctx.Now(w))
		args.PendingMigration = &iface.PendingMigration{
			Token:      w.MigrationToken,
			ExpireTime: timestamppb.New(cctx.Now(w).Add(h.pendingTTL())),
		}
		workflowID := cctx.ExecutionKey().BusinessID
		start, err := WorkflowStartRequest(ns.ID().String(), ns.Name().String(), workflowID, h.taskQueue(), args)
		if err != nil {
			return WorkflowTargetRequest{}, err
		}
		return WorkflowTargetRequest{
			NamespaceID: ns.ID().String(),
			Namespace:   ns.Name().String(),
			WorkflowID:  workflowID,
			Token:       w.MigrationToken,
			TaskAdds:    queuedTaskAdds(w),
			Start:       start,
		}, nil
	}, nil)
	if err != nil {
		return err
	}

	activated, err := h.handOver(ctx, target)
	if err != nil {
		// Ambiguous: the task retries; the root stays frozen and the workflow stays pending.
		h.recordOutcome(target.Namespace, migrationOutcomeError)
		return err
	}
	if !activated {
		h.abortWorkflow(ctx, target)
	}
	_, _, err = chasm.UpdateComponent(ctx, ref, func(w *WorkerControllerInstance, mctx chasm.MutableContext, _ any) (struct{}, error) {
		if !activated {
			MigrateToWorkflowCount.With(mctx.MetricsHandler()).
				Record(1, h.outcomeTags(migrationOutcomeAborted)...)
			if err := TransitionWorkflowMigrationAborted.Apply(w, mctx, EventWorkflowMigrationAborted{ValidationInterval: h.validationInterval()}); err != nil {
				return struct{}{}, err
			}
			// The workflow never activated, so it applied none of them.
			for _, event := range w.MigrationTaskAdds {
				if err := w.ProcessTaskAdd(mctx, event, nil, h.hostRegion()); err != nil {
					return struct{}{}, err
				}
			}
			w.MigrationTaskAdds = nil
			w.MigrationTaskAddsSent = 0
			return struct{}{}, nil
		}
		MigrateToWorkflowCount.With(mctx.MetricsHandler()).
			Record(1, h.outcomeTags(migrationOutcomeSuccess)...)
		if err := TransitionWorkflowActivated.Apply(w, mctx, EventWorkflowActivated{}); err != nil {
			return struct{}{}, err
		}
		// Closed now, so later task-adds fall through to the workflow; forward those queued after the read.
		if len(w.MigrationTaskAdds) > len(target.TaskAdds) {
			mctx.AddTask(w, chasm.TaskAttributes{}, &workercontrollerpb.ForwardTaskAddsTask{})
		}
		return struct{}{}, nil
	}, nil)
	return err
}

// WorkflowStartRequest starts the WCI workflow pending a handover: it waits for an activation with
// args.PendingMigration's token, and completes if none arrives before its expiry.
func WorkflowStartRequest(namespaceID, namespaceName, workflowID, taskQueue string, args *iface.WorkerControllerInstanceWorkflowArgs) (*historyservice.StartWorkflowExecutionRequest, error) {
	input, err := sdk.PreferProtoDataConverter.ToPayloads(args)
	if err != nil {
		return nil, err
	}
	return &historyservice.StartWorkflowExecutionRequest{
		NamespaceId: namespaceID,
		StartRequest: &workflowservice.StartWorkflowExecutionRequest{
			// The token keeps a retried start a duplicate of the first.
			RequestId:    args.PendingMigration.Token,
			Namespace:    namespaceName,
			WorkflowId:   workflowID,
			WorkflowType: &commonpb.WorkflowType{Name: iface.WorkerControllerInstanceWorkflowType},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: taskQueue},
			Input:        input,
			// An earlier run (before migrating to CHASM) may exist and be closed.
			WorkflowIdReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
			WorkflowIdConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
			SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
				sadefs.TemporalNamespaceDivision: payload.EncodeString(iface.WorkerControllerInstanceNamespaceDivision),
			}},
			Identity: "history-service",
		},
	}, nil
}

// handOver starts the workflow pending and activates it. false is a definitive abort; an error is unclear, and the
// task retries with the root still frozen.
func (h *MigrateToWorkflowTaskHandler) handOver(ctx context.Context, target WorkflowTargetRequest) (bool, error) {
	t := workflowTarget{historyClient: h.historyClient}
	if outcome, err := t.Prepare(ctx, target); outcome != handover.Accepted {
		return false, err
	}
	outcome, err := t.Activate(ctx, target)
	switch outcome {
	case handover.Accepted:
		return true, nil
	case handover.Rejected:
		return false, nil
	default:
		return false, err
	}
}

func (h *MigrateToWorkflowTaskHandler) abortWorkflow(ctx context.Context, target WorkflowTargetRequest) {
	// Best effort: a pending workflow also expires on its own.
	_, _ = workflowTarget{historyClient: h.historyClient}.Abort(ctx, target)
}

// activationRequest carries the whole queue, numbered from 1; the update ID changes with its length so a
// longer queue isn't de-duplicated against a shorter one, and the workflow skips entries it has.
func activationRequest(target WorkflowTargetRequest) (*iface.MigrationTokenRequest, string) {
	return &iface.MigrationTokenRequest{Token: target.Token, TaskAdds: target.TaskAdds, FirstTaskAddSeq: 1},
		fmt.Sprintf("%s:%s:%d", iface.UpdateActivateMigration, target.Token, len(target.TaskAdds))
}

func updateMigrationWorkflow(ctx context.Context, historyClient resource.HistoryClient, target WorkflowTargetRequest, name, updateID string, req *iface.MigrationTokenRequest) (*updatepb.Outcome, error) {
	args, err := sdk.PreferProtoDataConverter.ToPayloads(req)
	if err != nil {
		return nil, err
	}
	resp, err := historyClient.UpdateWorkflowExecution(ctx, &historyservice.UpdateWorkflowExecutionRequest{
		NamespaceId: target.NamespaceID,
		Request: &workflowservice.UpdateWorkflowExecutionRequest{
			Namespace:         target.Namespace,
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: target.WorkflowID},
			Request: &updatepb.Request{
				Meta:  &updatepb.Meta{UpdateId: updateID, Identity: "history-service"},
				Input: &updatepb.Input{Name: name, Args: args},
			},
			WaitPolicy: &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED},
		},
	})
	if err != nil {
		return nil, err
	}
	outcome := resp.GetResponse().GetOutcome()
	if outcome == nil {
		return nil, serviceerror.NewUnavailablef("%s update not completed yet", name)
	}
	return outcome, nil
}

func (h *MigrateToWorkflowTaskHandler) outcomeTags(outcome string) []metrics.Tag {
	return append([]metrics.Tag{metrics.StringTag(wcimetrics.MigrationOutcomeTagName, outcome)}, backendTags(h.metricTags().IncludeBackendTag)...)
}

func (h *MigrateToWorkflowTaskHandler) recordOutcome(namespaceName, outcome string) {
	MigrateToWorkflowCount.With(h.metricsHandler.WithTags(metrics.NamespaceTag(namespaceName))).
		Record(1, h.outcomeTags(outcome)...)
}

// ForwardTaskAddsTaskHandler sends the activated workflow the task-adds queued after the activation's read.
type ForwardTaskAddsTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*workercontrollerpb.ForwardTaskAddsTask]
	historyClient resource.HistoryClient
	hostRegion    dynamicconfig.StringPropertyFn
}

func NewForwardTaskAddsTaskHandler(opts MigrateToWorkflowTaskHandlerOptions) *ForwardTaskAddsTaskHandler {
	return &ForwardTaskAddsTaskHandler{historyClient: opts.HistoryClient, hostRegion: hostRegionFn(opts.StaticConfig, opts.DynamicConfig)}
}

// errCurrentPending retries a forward until the current execution activates or aborts.
var errCurrentPending = serviceerror.NewUnavailable("current worker controller instance is pending activation")

func (h *ForwardTaskAddsTaskHandler) Validate(_ chasm.Context, w *WorkerControllerInstance, _ chasm.TaskInvocation, _ *workercontrollerpb.ForwardTaskAddsTask) (bool, error) {
	return w.Status == workercontrollerpb.WCI_STATUS_MIGRATED && len(w.MigrationTaskAdds) > 0, nil
}

func (h *ForwardTaskAddsTaskHandler) Execute(ctx context.Context, ref chasm.ComponentRef, _ chasm.TaskAttributes, _ *workercontrollerpb.ForwardTaskAddsTask) error {
	var unconfirmed []*iface.SignalTaskAddRequest
	target, err := chasm.ReadComponent(ctx, ref, func(w *WorkerControllerInstance, cctx chasm.Context, _ any) (WorkflowTargetRequest, error) {
		ns := cctx.NamespaceEntry()
		unconfirmed = unconfirmedTaskAdds(w)
		return WorkflowTargetRequest{
			NamespaceID: ns.ID().String(),
			Namespace:   ns.Name().String(),
			WorkflowID:  cctx.ExecutionKey().BusinessID,
			Token:       w.MigrationToken,
			TaskAdds:    queuedTaskAdds(w),
		}, nil
	}, nil)
	if err != nil {
		return err
	}
	// A forward is an activation with the longer queue. A rejected update is a run without the handler.
	outcome, err := (workflowTarget{historyClient: h.historyClient}).Activate(ctx, target)
	if outcome == handover.Unclear {
		return err
	}
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return h.applyToCurrent(ctx, target.NamespaceID, target.WorkflowID, unconfirmed)
	}
	return nil
}

// applyToCurrent hands the task-adds of a workflow that is gone to the current CHASM execution: the WCI may have
// moved back. One the workflow applied before it went may count twice.
func (h *ForwardTaskAddsTaskHandler) applyToCurrent(ctx context.Context, namespaceID, instanceID string, taskAdds []*iface.SignalTaskAddRequest) error {
	_, _, err := chasm.UpdateComponent(ctx, refFor(namespaceID, instanceID), func(w *WorkerControllerInstance, mctx chasm.MutableContext, _ any) (struct{}, error) {
		switch w.Status {
		case workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION:
			return struct{}{}, errCurrentPending
		case workercontrollerpb.WCI_STATUS_RUNNING, workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW:
			events := make([]*workercontrollerpb.TaskAddEvent, len(taskAdds))
			for i, req := range taskAdds {
				events[i] = convert.TaskAddToCHASM(req)
			}
			// Unnumbered: they come from another execution's queue.
			return struct{}{}, w.applyQueuedTaskAdds(mctx, 0, events, h.hostRegion())
		default:
			// Closed (this execution, deleted, or an aborted target): nothing owns the WCI here.
			return struct{}{}, nil
		}
	}, nil)
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return nil
	}
	return err
}
