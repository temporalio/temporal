package workercontroller

import (
	"time"

	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/workercontroller/convert"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/metrics"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The handover between the workflow and CHASM backends, as seen from the CHASM WCI: freezing, the pending
// target, activation and abort. The core calls into it at its entry points.

// EventMigrateToWorkflow freezes the instance for a CHASM → workflow handover.
type EventMigrateToWorkflow struct {
	Token string
}

var TransitionMigrateToWorkflow = chasm.NewTransition(
	[]workercontrollerpb.WciStatus{workercontrollerpb.WCI_STATUS_RUNNING},
	workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW,
	func(w *WorkerControllerInstance, ctx chasm.MutableContext, event EventMigrateToWorkflow) error {
		w.MigrationToken = event.Token
		ctx.AddTask(w, chasm.TaskAttributes{}, &workercontrollerpb.MigrateToWorkflowTask{})
		return nil
	},
)

// EventWorkflowActivated means the pending workflow accepted activation and owns the WCI now.
type EventWorkflowActivated struct{}

var TransitionWorkflowActivated = chasm.NewTransition(
	[]workercontrollerpb.WciStatus{workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW},
	workercontrollerpb.WCI_STATUS_MIGRATED,
	func(*WorkerControllerInstance, chasm.MutableContext, EventWorkflowActivated) error { return nil },
)

// EventWorkflowMigrationAborted resumes scaling on CHASM after a failed CHASM → workflow handover.
type EventWorkflowMigrationAborted struct {
	ValidationInterval time.Duration
}

var TransitionWorkflowMigrationAborted = chasm.NewTransition(
	[]workercontrollerpb.WciStatus{workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW},
	workercontrollerpb.WCI_STATUS_RUNNING,
	func(w *WorkerControllerInstance, ctx chasm.MutableContext, event EventWorkflowMigrationAborted) error {
		w.MigrationToken = ""
		w.armTimersAfterHandover(ctx, event.ValidationInterval)
		// The freeze deleted the group tasks; without this a scaling, backing-off or invoking group stays stuck.
		w.redriveGroups(ctx, true)
		return nil
	},
)

// EventMigrationActivated commits a workflow → CHASM handover; the caller replays queued task-adds after.
type EventMigrationActivated struct {
	ValidationInterval time.Duration
}

var TransitionMigrationActivated = chasm.NewTransition(
	[]workercontrollerpb.WciStatus{workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION},
	workercontrollerpb.WCI_STATUS_RUNNING,
	func(w *WorkerControllerInstance, ctx chasm.MutableContext, event EventMigrationActivated) error {
		w.ActivationDeadline = nil
		w.ActivatedMigrationToken = w.MigrationToken
		// Keeps the workflow's conflict token, so in-flight updates still match.
		w.LastUpdateTime = timestamppb.New(ctx.Now(w))
		w.armTimersAfterHandover(ctx, event.ValidationInterval)
		wcimetrics.InstanceCreated.With(metricsFor(ctx, w, "")).Record(1)
		return nil
	},
)

// EventPendingMigrationAborted closes a pending target on abort or expiry.
type EventPendingMigrationAborted struct{}

var TransitionPendingMigrationAborted = chasm.NewTransition(
	[]workercontrollerpb.WciStatus{workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION},
	workercontrollerpb.WCI_STATUS_MIGRATION_ABORTED,
	func(w *WorkerControllerInstance, _ chasm.MutableContext, _ EventPendingMigrationAborted) error {
		w.ActivationDeadline = nil
		return nil
	},
)

// NewWorkerControllerInstanceFromMigration restores migrated state as a pending target: no timers,
// no scaling, invisible to clients until TransitionMigrationActivated; it aborts itself at expireTime, its activation deadline.
func NewWorkerControllerInstanceFromMigration(
	ctx chasm.MutableContext,
	state *workercontrollerpb.WorkerControllerInstanceState,
	groups map[string]*workercontrollerpb.ScalingGroupState,
	token string,
	expireTime time.Time,
) *WorkerControllerInstance {
	w := &WorkerControllerInstance{
		WorkerControllerInstanceState: state,
		ScalingGroups:                 make(chasm.Map[string, *ScalingGroup], len(groups)),
		Visibility:                    chasm.NewComponentField(ctx, chasm.NewVisibility(ctx)),
	}
	w.Status = workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION
	w.MigrationToken = token
	w.ActivationDeadline = timestamppb.New(expireTime)
	for id, group := range groups {
		group.Id = id
		w.ScalingGroups[id] = chasm.NewComponentField(ctx, &ScalingGroup{ScalingGroupState: group})
	}
	ctx.AddTask(w, chasm.TaskAttributes{ScheduledTime: expireTime}, &workercontrollerpb.ActivationDeadlineTask{Deadline: timestamppb.New(expireTime)})
	return w
}

// armTimersAfterHandover polls now, to catch task-adds lost while frozen, and resumes the validation cadence.
func (w *WorkerControllerInstance) armTimersAfterHandover(ctx chasm.MutableContext, validationInterval time.Duration) {
	now := ctx.Now(w)
	notBefore := func(t *timestamppb.Timestamp, fallback time.Time) time.Time {
		if t == nil {
			return fallback
		}
		if at := t.AsTime(); at.After(now) {
			return at
		}
		return now
	}
	w.armPollTimer(ctx, now)
	w.armValidationTimer(ctx, notBefore(w.NextValidationTime, now.Add(validationInterval)))
}

// applyQueuedTaskAdds replays the source's queued task-adds numbered from first, skipping those already applied;
// while migrating to the workflow they join the queue for it instead.
func (w *WorkerControllerInstance) applyQueuedTaskAdds(ctx chasm.MutableContext, first int64, events []*workercontrollerpb.TaskAddEvent, hostRegion string) error {
	for i, event := range events {
		if first > 0 {
			seq := first + int64(i)
			if seq <= w.AppliedTaskAddSeq {
				continue
			}
			w.AppliedTaskAddSeq = seq
		}
		if w.Status == workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW {
			w.queueMigrationTaskAdd(ctx, event)
			continue
		}
		if err := w.ProcessTaskAdd(ctx, event, nil, hostRegion); err != nil {
			return err
		}
	}
	return nil
}

// maxMigrationTaskAdds caps the queue's entries; rolled up per task queue, only repeated sends approach it.
const maxMigrationTaskAdds = 4000

// queueMigrationTaskAdd holds a task-add for the workflow while migrating to it, rolled up into the unsent entry
// for its task queue.
func (w *WorkerControllerInstance) queueMigrationTaskAdd(ctx chasm.MutableContext, event *workercontrollerpb.TaskAddEvent) {
	open := min(int(w.MigrationTaskAddsSent), len(w.MigrationTaskAdds))
	unsent := make([]*iface.SignalTaskAddRequest, 0, len(w.MigrationTaskAdds)-open+1)
	for _, e := range w.MigrationTaskAdds[open:] {
		unsent = append(unsent, convert.TaskAddToWorkflow(e))
	}
	unsent, grew := iface.RollUpTaskAdd(unsent, 0, convert.TaskAddToWorkflow(event))
	if grew && len(w.MigrationTaskAdds) >= maxMigrationTaskAdds {
		recordTaskAddSignal(metricsFor(ctx, w, ""), wcimetrics.SkippedReasonQueueFull)
		return
	}
	w.MigrationTaskAdds = w.MigrationTaskAdds[:open]
	for _, req := range unsent {
		w.MigrationTaskAdds = append(w.MigrationTaskAdds, convert.TaskAddToCHASM(req))
	}
}

// sealMigrationTaskAdds marks the queue sent, before a send reads it.
func (w *WorkerControllerInstance) sealMigrationTaskAdds() {
	w.MigrationTaskAddsSent = int32(len(w.MigrationTaskAdds))
}

// ActivationDeadlineTaskHandler aborts a pending migration target its coordinator never activated.
type ActivationDeadlineTaskHandler struct {
	chasm.PureTaskHandlerBase
}

func (h *ActivationDeadlineTaskHandler) Validate(
	_ chasm.Context,
	w *WorkerControllerInstance,
	_ chasm.TaskInvocation,
	task *workercontrollerpb.ActivationDeadlineTask,
) (bool, error) {
	return w.Status == workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION && proto.Equal(task.GetDeadline(), w.ActivationDeadline), nil
}

func (h *ActivationDeadlineTaskHandler) Execute(
	ctx chasm.MutableContext,
	w *WorkerControllerInstance,
	_ chasm.TaskAttributes,
	_ *workercontrollerpb.ActivationDeadlineTask,
) error {
	ActivationDeadlineAbortCount.With(metricsFor(ctx, w, "")).Record(1, metrics.StringTag(deadlineTriggerTagName, deadlineTriggerTimer))
	return TransitionPendingMigrationAborted.Apply(w, ctx, EventPendingMigrationAborted{})
}

// carryHandoverMarks keeps, on a WCI re-created over a closed one, the token that activated it and the
// task-adds it applied, so a retried activation stays accepted and applies nothing twice.
func (w *WorkerControllerInstance) carryHandoverMarks(closed snapshotOf) {
	w.ActivatedMigrationToken = closed.activatedToken
	w.AppliedTaskAddSeq = closed.appliedTaskAddSeq
}
