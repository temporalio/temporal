package scheduleaudit

import (
	"context"
	"fmt"
	"time"

	persistencespb "go.temporal.io/server/api/persistence/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common/persistence/serialization"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Miss categories of the starts a closed schedule left buffered when it closed.
const (
	// categoryIdleDropped: the idle timer closed the schedule with the start still buffered, and no workflow for it is
	// in visibility. The CHASM generator arms the idle task from the last recorded event, not the start it just
	// buffered, so a final action that fires more than IdleTime after the previous event races an already-expired idle
	// task, which closes the schedule without checking the buffer.
	categoryIdleDropped = "idle_dropped"
	// categoryDroppedOnClose: the schedule closed some other way (e.g. deleted) with the start still buffered, and no
	// workflow for it is in visibility.
	categoryDroppedOnClose = "dropped_on_close"
	// categoryUnverifiedOnClose: the start was still buffered when the schedule closed, but its nominal time is before
	// the visibility query, so whether it started wasn't checked.
	categoryUnverifiedOnClose = "unverified_on_close"
)

// How a closed schedule was closed, from its CHASM state and event log.
const (
	closedBySentinel  = "sentinel"
	closedByIdle      = "idle"
	closedByMigration = "migration"
	closedByOther     = "other" // deleted, or an event log without either message
)

// CHASM node paths of the scheduler tree (see chasm.DefaultPathEncoder).
const (
	schedulerRootNodePath     = ""
	schedulerInvokerNodePath  = "Invoker"
	schedulerEventLogNodePath = "EventLog"
)

// idleClosedEventMessage is what SchedulerIdleTaskHandler.Execute logs to the scheduler's event log when it closes the
// schedule (chasm/lib/scheduler/scheduler_tasks.go).
const idleClosedEventMessage = "schedule closed from idle timer"

// migrationStartedEventMessage is what Scheduler.MigrateToWorkflow logs when a V2 -> V1 migration starts; the
// migration task closes the CHASM scheduler once the V1 workflow is running (chasm/lib/scheduler/scheduler.go).
const migrationStartedEventMessage = "started migration to V1"

// ClosedSchedule is a closed V2 (CHASM) schedule execution listed from visibility.
type ClosedSchedule struct {
	ID    string
	RunID string
}

// ClosedScheduleLoader reads closed V2 (CHASM) schedules.
type ClosedScheduleLoader interface {
	// ListClosedSchedules pages through the namespace's V2 schedules that closed in [closedAfter, closedBefore) and
	// calls yield with each as pages arrive.
	ListClosedSchedules(ctx context.Context, namespace string, closedAfter, closedBefore time.Time, yield func(ClosedSchedule) error) error
	// LookupClosedSchedule reads a schedule's CHASM state. An empty runID reads the schedule ID's current execution. It
	// returns a NotFound error when there is no V2 schedule.
	LookupClosedSchedule(ctx context.Context, namespace, scheduleID, runID string) (ClosedScheduleState, error)
}

// ClosedScheduleState is the part of a closed schedule's CHASM state the audit reads.
type ClosedScheduleState struct {
	RunID             string
	CloseTime         time.Time
	Scheduler         *schedulerpb.SchedulerState
	Invoker           *schedulerpb.InvokerState
	ClosedByIdle      bool
	ClosedByMigration bool
}

// ClosedDetails describes a closed schedule's closure.
type ClosedDetails struct {
	RunID     string
	CloseTime time.Time
	// ClosedBy is how the schedule closed: idle, migration (V2 -> V1), sentinel, or other.
	ClosedBy string
	// ArmedLate is true when the idle deadline was earlier than a buffered start's fire time, i.e. the idle task was
	// armed already expired -- the signature of the idle-close race.
	ArmedLate     bool
	IdleCloseTime time.Time
}

// pendingStart is a start left buffered with no recorded run ID. A missing run ID means no successful start was
// recorded, not that the start RPC failed.
type pendingStart struct {
	workflowID  string
	nominalTime time.Time
	actualTime  time.Time
}

// decodeClosedScheduleState decodes a scheduler's CHASM nodes from its persisted mutable state.
func decodeClosedScheduleState(ms *persistencespb.WorkflowMutableState) (ClosedScheduleState, error) {
	nodes := ms.GetChasmNodes()
	state := ClosedScheduleState{
		RunID:     ms.GetExecutionState().GetRunId(),
		Scheduler: &schedulerpb.SchedulerState{},
		Invoker:   &schedulerpb.InvokerState{},
	}
	if ct := ms.GetExecutionInfo().GetCloseTime(); ct != nil {
		state.CloseTime = ct.AsTime()
	}
	for path, msg := range map[string]proto.Message{
		schedulerRootNodePath:    state.Scheduler,
		schedulerInvokerNodePath: state.Invoker,
	} {
		node, ok := nodes[path]
		if !ok {
			return ClosedScheduleState{}, fmt.Errorf("scheduler node %q not found", path)
		}
		if err := serialization.Decode(node.GetData(), msg); err != nil {
			return ClosedScheduleState{}, fmt.Errorf("decode scheduler node %q: %w", path, err)
		}
	}
	// The event log is created lazily, so it may be absent.
	if node, ok := nodes[schedulerEventLogNodePath]; ok {
		eventLog := &schedulerpb.EventLog{}
		if err := serialization.Decode(node.GetData(), eventLog); err != nil {
			return ClosedScheduleState{}, fmt.Errorf("decode scheduler node %q: %w", schedulerEventLogNodePath, err)
		}
		for _, e := range eventLog.GetEvents() {
			switch e.GetMessage() {
			case idleClosedEventMessage:
				state.ClosedByIdle = true
			case migrationStartedEventMessage:
				state.ClosedByMigration = true
			default:
			}
		}
	}
	return state, nil
}

// PendingStarts returns the buffered starts with no recorded run ID.
func (s *ClosedScheduleState) PendingStarts() []pendingStart {
	var out []pendingStart
	for _, b := range s.Invoker.GetBufferedStarts() {
		if b.GetRunId() != "" {
			continue
		}
		p := pendingStart{workflowID: b.GetWorkflowId(), actualTime: b.GetActualTime().AsTime()}
		p.nominalTime = p.actualTime
		if nt := b.GetNominalTime(); nt != nil {
			p.nominalTime = nt.AsTime()
		}
		out = append(out, p)
	}
	return out
}

func (s *ClosedScheduleState) closedBy() string {
	switch {
	case s.Scheduler.GetSentinel():
		return closedBySentinel
	case s.ClosedByIdle:
		return closedByIdle
	case s.ClosedByMigration:
		return closedByMigration
	default:
		return closedByOther
	}
}

func (s *ClosedScheduleState) idleCloseTime() time.Time {
	if ict := s.Scheduler.GetIdleCloseTime(); ict != nil {
		return ict.AsTime()
	}
	return time.Time{}
}

// details returns the closure details for the result, or nil for an open schedule.
func (s *ClosedScheduleState) details() *ClosedDetails {
	if s == nil {
		return nil
	}
	d := &ClosedDetails{
		RunID:         s.RunID,
		CloseTime:     s.CloseTime,
		ClosedBy:      s.closedBy(),
		IdleCloseTime: s.idleCloseTime(),
	}
	if s.ClosedByIdle && !d.IdleCloseTime.IsZero() {
		for _, p := range s.PendingStarts() {
			if d.IdleCloseTime.Before(p.actualTime) {
				d.ArmedLate = true
			}
		}
	}
	return d
}

// prepareClosedJob reads a closed schedule's CHASM state and prepares it like an open one, with the window ending at its
// close time. Open schedules and migration sentinels are skipped.
func (a *Auditor) prepareClosedJob(ctx context.Context, job scheduleJob) (*preparedJob, error) {
	state, err := a.Closed.LookupClosedSchedule(ctx, job.namespace, job.scheduleID, job.runID)
	if err != nil {
		if status.Code(err) == codes.NotFound && !job.explicit {
			return nil, nil // deleted by retention between listing and describe
		}
		return nil, fmt.Errorf("lookup closed schedule %s/%s: %w", job.namespace, job.scheduleID, err)
	}
	scheduler := state.Scheduler
	if !scheduler.GetClosed() || scheduler.GetSentinel() {
		return nil, nil
	}
	windowEnd := a.WindowEnd
	if !state.CloseTime.IsZero() {
		if state.CloseTime.Before(job.windowStart) {
			return nil, nil
		}
		if state.CloseTime.Before(windowEnd) {
			windowEnd = state.CloseTime
		}
	}

	sched := scheduler.GetSchedule()
	policies := sched.GetPolicies()
	entry := ScheduleEntry{
		ID:           job.scheduleID,
		Spec:         sched.GetSpec(),
		WorkflowType: sched.GetAction().GetStartWorkflow().GetWorkflowType().GetName(),
		Paused:       sched.GetState().GetPaused(),
		Policies:     policies,
	}
	if ct := scheduler.GetInfo().GetCreateTime(); ct != nil {
		entry.CreateTime = ct.AsTime()
	}
	if ut := scheduler.GetInfo().GetUpdateTime(); ut != nil {
		entry.UpdateTime = ut.AsTime()
	}
	if cw := policies.GetCatchupWindow(); cw != nil {
		entry.CatchupWindow = cw.AsDuration()
	}
	return a.prepareEntry(job, entry, windowEnd, &state)
}

// classifyClosedStarts records the starts a closed schedule left buffered when it closed whose workflows aren't in
// visibility. entries are the visibility rows for the schedule, queried from queryStart, so a start nominally earlier
// can't be confirmed either way.
func classifyClosedStarts(r *Result, state *ClosedScheduleState, entries []Execution, queryStart time.Time) {
	started := make(map[string]struct{}, len(entries))
	for _, e := range entries {
		started[e.WorkflowID] = struct{}{}
	}
	if r.Missed == nil {
		r.Missed = map[time.Time]string{}
	}
	for _, p := range state.PendingStarts() {
		if _, ok := started[p.workflowID]; ok {
			continue // the start ran and only its recording was lost
		}
		switch {
		case p.nominalTime.Before(queryStart):
			r.Missed[p.nominalTime] = categoryUnverifiedOnClose
		case state.ClosedByIdle:
			r.Missed[p.nominalTime] = categoryIdleDropped
		default:
			r.Missed[p.nominalTime] = categoryDroppedOnClose
		}
	}
}
