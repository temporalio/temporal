package scheduler

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/chasm/lib/scheduler/internal"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/resource"
	"go.temporal.io/server/common/util"
	queueerrors "go.temporal.io/server/service/history/queues/errors"
	legacyscheduler "go.temporal.io/server/service/worker/scheduler"
	"go.uber.org/fx"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	InvokerTaskHandlerOptions struct {
		fx.In

		Config         *Config
		MetricsHandler metrics.Handler
		BaseLogger     log.Logger
		SpecProcessor  SpecProcessor

		HistoryClient resource.HistoryClient

		// FrontendClient is used for specifically StartWorkflow calls, to ensure that
		// the request makes it through metering's interceptor. Because we don't change for
		// terminate/cancels, we can go directly to history for other service calls.
		FrontendClient workflowservice.WorkflowServiceClient

		// TimeSource stamps StartTime on started workflows. Defaults to real time.
		TimeSource clock.TimeSource `optional:"true"`
	}

	InvokerExecuteTaskHandler struct {
		chasm.SideEffectTaskHandlerBase[*schedulerpb.InvokerExecuteTask]
		config         *Config
		metricsHandler metrics.Handler
		baseLogger     log.Logger
		historyClient  resource.HistoryClient
		frontendClient workflowservice.WorkflowServiceClient
		timeSource     clock.TimeSource
	}

	InvokerProcessBufferTaskHandler struct {
		chasm.PureTaskHandlerBase
		config         *Config
		metricsHandler metrics.Handler
		baseLogger     log.Logger
		historyClient  resource.HistoryClient
		frontendClient workflowservice.WorkflowServiceClient
	}

	// Per-task context.
	invokerTaskHandlerContext struct {
		context.Context

		actionsTaken int
		maxActions   int
	}

	rateLimitedError struct {
		// The requested interval to delay processing by rescheduilng.
		delay time.Duration
	}
)

const (
	// Lower bound for the deadline in which buffered actions are dropped.
	startWorkflowMinDeadline = 5 * time.Second

	// InvokerMaxStartAttempts is the maximum number of StartWorkflowExecution
	// RPCs issued for an individual buffered action, counting the first call.
	// Attempt numbers are 1-based: recordProcessBufferResult readies a start at
	// Attempt 1, and each retryable failure increments it. The bound is
	// therefore inclusive - a start is refused locally (and dropped) only once
	// its Attempt exceeds this value - so a value of 10 permits ten start RPCs,
	// i.e. the initial call plus nine retries.
	InvokerMaxStartAttempts = 10 // TODO - dial this up/remove it
)

var (
	errRetryLimitExceeded       = queueerrors.NewUnprocessableTaskError("retry limit exceeded")
	_                     error = &rateLimitedError{}
)

// Invoker task invalidation and buffered-start drop reasons. Limited cardinality
// for ReasonTag.
const (
	invokerProcessBufferInvalidatedStaleHWM  metrics.ReasonString = "stale_hwm"
	invokerExecuteInvalidatedNoWork          metrics.ReasonString = "no_work"
	invokerExecuteInvalidatedAlreadyRecorded metrics.ReasonString = "already_recorded"
	bufferedStartDroppedMissedCatchup        metrics.ReasonString = "missed_catchup_window"
	bufferedStartDroppedPausedOrLimited      metrics.ReasonString = "paused_or_limited"
)

func NewInvokerExecuteTaskHandler(opts InvokerTaskHandlerOptions) *InvokerExecuteTaskHandler {
	timeSource := opts.TimeSource
	if timeSource == nil {
		timeSource = clock.NewRealTimeSource()
	}
	return &InvokerExecuteTaskHandler{
		config:         opts.Config,
		metricsHandler: opts.MetricsHandler,
		baseLogger:     opts.BaseLogger,
		historyClient:  opts.HistoryClient,
		frontendClient: opts.FrontendClient,
		timeSource:     timeSource,
	}
}

func NewInvokerProcessBufferTaskHandler(opts InvokerTaskHandlerOptions) *InvokerProcessBufferTaskHandler {
	return &InvokerProcessBufferTaskHandler{
		config:         opts.Config,
		metricsHandler: opts.MetricsHandler,
		baseLogger:     opts.BaseLogger,
		historyClient:  opts.HistoryClient,
		frontendClient: opts.FrontendClient,
	}
}

// recordDuplicateExecuteDrops emits a metric + Debug log for CompletedStarts
// that were dropped because a concurrent ExecuteTask already recorded the
// RunId. A nonzero rate means two ExecuteTasks raced through clone-then-write
// for the same RequestId; the server's RequestId dedupe collapses the RPCs
// to one RunId and the idempotency guard in recordExecuteResult absorbs the
// duplicate without inflating ActionCount.
func (h *InvokerExecuteTaskHandler) recordDuplicateExecuteDrops(scheduler *Scheduler, count int) {
	newTaggedMetricsHandler(h.metricsHandler, scheduler).
		Counter(metrics.ScheduleInvokerExecuteTask.Name()).
		Record(int64(count), metrics.OutcomeTag(outcomeInvalidated), metrics.ReasonTag(invokerExecuteInvalidatedAlreadyRecorded))
	newTaggedLogger(h.baseLogger, scheduler).Debug(
		"duplicate ExecuteTask result dropped",
		tag.NewInt("count", count))
}

func (h *InvokerExecuteTaskHandler) Validate(
	ctx chasm.Context,
	invoker *Invoker,
	_ chasm.TaskInvocation,
	_ *schedulerpb.InvokerExecuteTask,
) (bool, error) {
	if invoker.Scheduler.Get(ctx).WorkflowMigration != nil {
		return false, nil
	}
	// If another execute task already happened to kick everything off, we don't need
	// this one.
	eligibleStarts := invoker.getEligibleBufferedStarts()
	if len(invoker.GetTerminateWorkflows())+len(invoker.GetCancelWorkflows())+len(eligibleStarts) > 0 {
		return true, nil
	}
	newTaggedMetricsHandler(h.metricsHandler, invoker.Scheduler.Get(ctx)).
		Counter(metrics.ScheduleInvokerExecuteTask.Name()).
		Record(1, metrics.OutcomeTag(outcomeInvalidated), metrics.ReasonTag(invokerExecuteInvalidatedNoWork))
	return false, nil
}

func (h *InvokerExecuteTaskHandler) Execute(
	ctx context.Context,
	invokerRef chasm.ComponentRef,
	_ chasm.TaskAttributes,
	_ *schedulerpb.InvokerExecuteTask,
) error {
	var result executeResult

	var invoker *Invoker
	var scheduler *Scheduler
	var lastCompletionState *schedulerpb.LastCompletionResult
	var schedulerRef []byte
	var timeSkippingConfig *commonpb.TimeSkippingConfig
	var timeSkippingStatePropagation *commonpb.TimeSkippingStatePropagation
	var now time.Time

	// Read and deep copy returned components, since we'll continue to access them
	// outside of this function (outside of the MS lock).
	_, err := chasm.ReadComponent(
		ctx,
		invokerRef,
		func(i *Invoker, ctx chasm.Context, _ any) (struct{}, error) {
			invoker = &Invoker{
				InvokerState: common.CloneProto(i.InvokerState),
			}

			s := i.Scheduler.Get(ctx)
			scheduler = &Scheduler{
				SchedulerState:     common.CloneProto(s.SchedulerState),
				cacheConflictToken: s.cacheConflictToken,
				compiledSpec:       s.compiledSpec,
			}

			lcs := s.LastCompletionResult.Get(ctx)
			lastCompletionState = common.CloneProto(lcs)
			timeSkippingConfig, timeSkippingStatePropagation =
				ctx.GetTimeSkippingPropagateState()

			// Capture the scheduler's component ref so a per-start completion callback (carrying that
			// start's request ID in its token) can be built outside the MS lock.
			ref, err := ctx.Ref(s)
			if err != nil {
				return struct{}{}, err
			}
			schedulerRef = ref

			// Captured here for applyBackoff (runs outside this closure): BackoffTime
			// must be framework-clock to match LastProcessedTime and task deadlines.
			now = ctx.Now(i)

			return struct{}{}, nil
		},
		nil,
	)
	if err != nil {
		return fmt.Errorf("failed to read component: %w", err)
	}
	if scheduler == nil {
		return errors.New("scheduler component was nil after read")
	}

	logger := newTaggedLogger(h.baseLogger, scheduler)
	metricsHandler := newTaggedMetricsHandler(h.metricsHandler, scheduler)
	metricsHandler.Counter(metrics.ScheduleInvokerExecuteTask.Name()).Record(1, metrics.OutcomeTag(outcomeFired), metrics.ReasonTag(reasonNone))

	// Terminate, cancel, and start workflows. The result struct contains the
	// complete outcome of all requests executed in a single batch.
	//
	// Invoker will never have work pending for more than one of these calls (terminate,
	// cancel, start) at a time, so it isn't sensible to run them in parallel. The
	// structure below is simply for code simplicity.
	ictx := h.newInvokerTaskHandlerContext(ctx, scheduler)
	result = result.Append(h.terminateWorkflows(ictx, logger, metricsHandler, scheduler, invoker.GetTerminateWorkflows()))
	result = result.Append(h.cancelWorkflows(ictx, logger, metricsHandler, scheduler, invoker.GetCancelWorkflows()))
	result = result.Append(h.startWorkflows(
		ictx,
		logger,
		metricsHandler,
		scheduler,
		invoker,
		lastCompletionState,
		schedulerRef,
		timeSkippingConfig,
		timeSkippingStatePropagation,
		now,
	))

	// Record action results on the Invoker (internal state), as well as the
	// Scheduler (user-facing metrics).
	_, _, err = chasm.UpdateComponent(
		ctx,
		invokerRef,
		func(i *Invoker, ctx chasm.MutableContext, _ any) (chasm.NoValue, error) {
			s := i.Scheduler.Get(ctx)
			// Use newlyStarted (not len(result.CompletedStarts)) so a concurrent
			// ExecuteTask's duplicate StartWorkflow can't inflate ActionCount.
			newlyStarted, droppedDuplicates, latestStartTime, startOnlyActions := i.recordExecuteResult(ctx, &result)
			s.advanceLastEventTimeTo(latestStartTime)
			s.recordStartOnlyActions(ctx, startOnlyActions)
			s.recordActionResult(&schedulerActionResult{actionCount: int64(newlyStarted)})
			if droppedDuplicates > 0 {
				h.recordDuplicateExecuteDrops(s, droppedDuplicates)
			}
			return nil, nil
		},
		nil,
	)
	if err != nil {
		return fmt.Errorf("failed to update component state: %w", err)
	}

	return nil
}

// takeNextAction increments the context's actionTaken counter, returning true if
// the action should be executed, and false if the task should instead yield.
func (i *invokerTaskHandlerContext) takeNextAction() bool {
	allowed := i.actionsTaken < i.maxActions
	if allowed {
		i.actionsTaken++
	}
	return allowed
}

// cancelWorkflows does a best-effort attempt to cancel all workflow executions provided in targets.
func (h *InvokerExecuteTaskHandler) cancelWorkflows(
	ctx invokerTaskHandlerContext,
	logger log.Logger,
	metricsHandler metrics.Handler,
	scheduler *Scheduler,
	targets []*commonpb.WorkflowExecution,
) (result executeResult) {
	var wg sync.WaitGroup
	var resultMutex sync.Mutex

	for _, wf := range targets {
		if !ctx.takeNextAction() {
			break
		}

		// Run all cancels concurrently.
		newCtx := ctx.Clone()
		wg.Go(func() {
			err := h.cancelWorkflow(newCtx, scheduler, wf)

			resultMutex.Lock()
			defer resultMutex.Unlock()

			if err != nil {
				logger.Info("failed to cancel workflow", tag.Error(err), tag.WorkflowID(wf.WorkflowId))
				metricsHandler.Counter(metrics.ScheduleCancelWorkflowErrors.Name()).Record(1)
			}

			// Cancels are only attempted once here: transient failures are
			// already retried at the history-client layer (resource.HistoryClient
			// is retry-wrapped), so a single best-effort attempt is intentional.
			// todo: consider splitting these out to individual tasks so they can be retried
			// independently
			result.CompletedCancels = append(result.CompletedCancels, wf)
		})
	}

	wg.Wait()
	return
}

// terminateWorkflows does a best-effort attempt to terminate all workflow executions provided in targets.
func (h *InvokerExecuteTaskHandler) terminateWorkflows(
	ctx invokerTaskHandlerContext,
	logger log.Logger,
	metricsHandler metrics.Handler,
	scheduler *Scheduler,
	targets []*commonpb.WorkflowExecution,
) (result executeResult) {
	var wg sync.WaitGroup
	var resultMutex sync.Mutex

	for _, wf := range targets {
		if !ctx.takeNextAction() {
			break
		}

		// Run all terminates concurrently.
		newCtx := ctx.Clone()
		wg.Go(func() {
			err := h.terminateWorkflow(newCtx, scheduler, wf)

			resultMutex.Lock()
			defer resultMutex.Unlock()

			if err != nil {
				logger.Info("failed to terminate workflow", tag.Error(err), tag.WorkflowID(wf.WorkflowId))
				metricsHandler.Counter(metrics.ScheduleTerminateWorkflowErrors.Name()).Record(1)
			}

			// Terminates are only attempted once here: transient failures are
			// already retried at the history-client layer (resource.HistoryClient
			// is retry-wrapped), so a single best-effort attempt is intentional.
			// todo: consider splitting these out to individual tasks so they can be retried
			// independently
			result.CompletedTerminates = append(result.CompletedTerminates, wf)
		})
	}

	wg.Wait()
	return
}

// startWorkflows executes the provided list of starts, returning a result with their outcomes.
func (h *InvokerExecuteTaskHandler) startWorkflows(
	ctx invokerTaskHandlerContext,
	logger log.Logger,
	metricsHandler metrics.Handler,
	scheduler *Scheduler,
	invoker *Invoker,
	lastCompletionState *schedulerpb.LastCompletionResult,
	schedulerRef []byte,
	timeSkippingConfig *commonpb.TimeSkippingConfig,
	timeSkippingStatePropagation *commonpb.TimeSkippingStatePropagation,
	now time.Time,
) (result executeResult) {
	metricsWithTag := metricsHandler.WithTags(
		metrics.StringTag(metrics.ScheduleActionTypeTag, metrics.ScheduleActionStartWorkflow))

	var wg sync.WaitGroup
	var resultMutex sync.Mutex

	for _, start := range invoker.getEligibleBufferedStarts() {
		// Starts that haven't been executed yet will remain in `BufferedStarts`,
		// without change, so another ExecuteTask will be immediately created to continue
		// processing in a new task.
		if !ctx.takeNextAction() {
			break
		}

		// Clone start before concurrent access. Buffered starts carry the policy
		// resolved when they entered CHASM, including through migration.
		start = common.CloneProto(start)

		// Run all starts concurrently.
		newCtx := ctx.Clone()
		wg.Go(func() {
			err := h.startWorkflow(
				newCtx,
				metricsHandler,
				scheduler,
				start,
				lastCompletionState,
				schedulerRef,
				timeSkippingConfig,
				timeSkippingStatePropagation,
			)

			resultMutex.Lock()
			defer resultMutex.Unlock()

			if err != nil {
				logger.Info("failed to start workflow", tag.Error(err))

				// Don't count "already started" for the error metric or retry, as it is most likely
				// due to misconfiguration. Don't count "busy workflow" either, as it is usually caused
				// by the user's overlapping backfills or triggers and is retried.
				if !isAlreadyStartedError(err) && !isBusyWorkflowError(err) {
					metricsWithTag.Counter(metrics.ScheduleActionErrors.Name()).Record(1)
				}

				if isRetryableError(err) {
					h.applyBackoff(start, err, now)
					result.RetryableStarts = append(result.RetryableStarts, start)
				} else {
					// Drop the start from the buffer.
					result.FailedStarts = append(result.FailedStarts, start)
				}

				return
			}

			metricsWithTag.Counter(metrics.ScheduleActionSuccess.Name()).Record(1)
			result.CompletedStarts = append(result.CompletedStarts, start)
		})
	}

	wg.Wait()
	return
}

func (h *InvokerProcessBufferTaskHandler) Validate(
	ctx chasm.Context,
	invoker *Invoker,
	attrs chasm.TaskInvocation,
	_ *schedulerpb.InvokerProcessBufferTask,
) (bool, error) {
	if invoker.Scheduler.Get(ctx).WorkflowMigration != nil {
		return false, nil
	}
	valid, err := validateTaskHighWaterMark(invoker.GetLastProcessedTime(), attrs.ScheduledTime)
	if err != nil {
		return false, err
	}
	if !valid {
		newTaggedMetricsHandler(h.metricsHandler, invoker.Scheduler.Get(ctx)).
			Counter(metrics.ScheduleInvokerProcessBufferTask.Name()).
			Record(1, metrics.OutcomeTag(outcomeInvalidated), metrics.ReasonTag(invokerProcessBufferInvalidatedStaleHWM))
	}
	return valid, nil
}

func (h *InvokerProcessBufferTaskHandler) Execute(
	ctx chasm.MutableContext,
	invoker *Invoker,
	_ chasm.TaskAttributes,
	_ *schedulerpb.InvokerProcessBufferTask,
) error {
	scheduler := invoker.Scheduler.Get(ctx)
	newTaggedMetricsHandler(h.metricsHandler, scheduler).
		Counter(metrics.ScheduleInvokerProcessBufferTask.Name()).
		Record(1, metrics.OutcomeTag(outcomeFired), metrics.ReasonTag(reasonNone))

	invoker.getOrCreateEventLog(ctx).LogEvent(ctx, "processBufferTask executed")

	// Make sure we have something to start.
	executionInfo := scheduler.Schedule.GetAction().GetStartWorkflow()
	if executionInfo == nil {
		return queueerrors.NewUnprocessableTaskError("schedules must have an Action set")
	}

	// Compute actions to take from the current buffer.
	result := h.processBuffer(ctx, invoker, scheduler)

	// Update Scheduler metadata.
	var totalMissedCatchup int64
	for _, count := range result.missedCatchupByActionRunning {
		totalMissedCatchup += count
	}
	scheduler.recordActionResult(&schedulerActionResult{
		overlapSkipped:      result.overlapSkipped,
		missedCatchupWindow: totalMissedCatchup,
	})
	for overlapPolicy, count := range result.overlapSkippedByPolicy {
		newTaggedMetricsHandler(h.metricsHandler, scheduler).WithTags(
			metrics.StringTag(metrics.ScheduleOverlapPolicyTag, overlapPolicy.String()),
		).Counter(metrics.ScheduleOverlapSkipped.Name()).Record(count)
	}
	for actionRunning, count := range result.missedCatchupByActionRunning {
		newTaggedMetricsHandler(h.metricsHandler, scheduler).WithTags(
			metrics.StringTag(metrics.ScheduleMissedReasonTag, metrics.ScheduleMissedReasonBufferExpired),
			metrics.StringTag(metrics.ScheduleActionRunningTag, fmt.Sprintf("%t", actionRunning)),
		).Counter(metrics.ScheduleMissedCatchupWindow.Name()).Record(count)
	}

	// Update internal state and create new tasks.
	invoker.recordProcessBufferResult(ctx, &result)

	return nil
}

// processBuffer resolves the Invoker's buffered starts that haven't yet begun
// execution. This is where the decision is made to drive execution to
// completion, or skip/drop a start.
func (h *InvokerProcessBufferTaskHandler) processBuffer(
	ctx chasm.MutableContext,
	invoker *Invoker,
	scheduler *Scheduler,
) (result processBufferResult) {
	runningWorkflows := invoker.runningWorkflowExecutions()
	result.missedCatchupByActionRunning = make(map[bool]int64)

	// Processing ignores starts that are already executing or backing off. An existing
	// deferred BUFFER_ONE start still participates so it can reject later starts.
	pendingBufferedStarts := util.FilterSlice(invoker.GetBufferedStarts(), func(start *schedulespb.BufferedStart) bool {
		return start.Attempt == 0 ||
			(start.Attempt == -1 && scheduler.resolveOverlapPolicy(start.GetOverlapPolicy()) == enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE)
	})

	// Resolve overlap policies and trim BufferedStarts that are skipped by policy.
	// A selected start blocks overlapping work even before its RPC records a
	// RunId. Its eventual result will release or reconsider deferred starts.
	action := legacyscheduler.ProcessBuffer(pendingBufferedStarts, invoker.hasPendingOrRunningStart(), scheduler.resolveOverlapPolicy)

	// ProcessBuffer will drop starts by omitting them from NewBuffer. Start with the
	// diff between the input and NewBuffer, and add any executing starts.
	keepStarts := make(map[string]struct{}) // request ID -> is present
	for _, start := range action.NewBuffer {
		keepStarts[start.GetRequestId()] = struct{}{}
	}

	// Combine all available starts.
	readyStarts := action.OverlappingStarts
	if action.NonOverlappingStart != nil {
		readyStarts = append(readyStarts, action.NonOverlappingStart)
	}

	// Update result metrics.
	result.overlapSkipped = action.OverlapSkipped
	result.overlapSkippedByPolicy = action.OverlapSkippedByPolicy

	// Add starting workflows to result, trim others. Catchup-window expiry is
	// checked before useScheduledAction so that a start past its catchup
	// window doesn't consume a LimitedActions slot.
	droppedCounter := newTaggedMetricsHandler(h.metricsHandler, scheduler).
		Counter(metrics.ScheduleBufferedStartDropped.Name())
	now := ctx.Now(invoker)
	for _, start := range readyStarts {
		deadline := h.startWorkflowDeadline(ctx, scheduler, start)
		if now.After(deadline) {
			// Action was buffered in time but expired before execution
			// (e.g., due to overlap deferral, retries, or system delay).
			// Only emit the metric if the schedule would have run this
			// start -- skip paused or action-exhausted schedules.
			if start.Manual || scheduler.useScheduledAction(false) {
				// Determine if a running action contributed: either one is still
				// running, or the previous action's CloseTime (stored in DesiredTime)
				// was already past this start's deadline.
				// Note: if no prior action completed, DesiredTime is zero-valued,
				// so After(deadline) is false, correctly yielding actionRunning=false.
				actionRunning := len(runningWorkflows) > 0 ||
					start.GetDesiredTime().AsTime().After(deadline)
				result.missedCatchupByActionRunning[actionRunning]++
			}
			result.discardStarts = append(result.discardStarts, start)
			droppedCounter.Record(1, metrics.ReasonTag(bufferedStartDroppedMissedCatchup))
			continue
		}

		// Ensure we can take more actions. Manual actions are always allowed.
		if !start.Manual && !scheduler.useScheduledAction(true) {
			// Drop buffered automated actions while paused or out of actions.
			result.discardStarts = append(result.discardStarts, start)
			droppedCounter.Record(1, metrics.ReasonTag(bufferedStartDroppedPausedOrLimited))
			continue
		}

		keepStarts[start.GetRequestId()] = struct{}{}
		result.startWorkflows = append(result.startWorkflows, start)
	}

	result.discardStarts = util.FilterSlice(pendingBufferedStarts, func(start *schedulespb.BufferedStart) bool {
		_, keep := keepStarts[start.GetRequestId()]
		return !keep
	})

	// Catch-up policy stays authoritative after the first StartWorkflowExecution
	// attempt. Attempt-positive starts are excluded from pendingBufferedStarts
	// above (their overlap decision is already made), so without this pass a
	// start that failed retryably would be re-sent by the Execute task -
	// getEligibleBufferedStarts only looks at attempt/run/backoff - potentially
	// long after ActualTime + catchup window. Drop those instead, and account
	// for them exactly as an initially-expired start is accounted for.
	//
	// This runs after discardStarts is rebuilt above, which overwrites the
	// appends made in the readyStarts loop. Every retry wakeup routes through
	// here first: a backed-off start isn't Execute-eligible until
	// LastProcessedTime advances past its BackoffTime, and only
	// recordProcessBufferResult advances that watermark.
	//
	// No LimitedActions refund is issued: the slot was consumed when the start
	// was promoted, and the already-attempted RPC's outcome is uncertain (the
	// workflow may be running). This matches the other post-promotion drop
	// paths (non-retryable failure, attempt-limit exhaustion).
	for _, start := range invoker.GetBufferedStarts() {
		if start.GetAttempt() < 1 || start.GetRunId() != "" || start.GetCompleted() != nil {
			continue
		}
		// startWorkflowDeadline is the single source of truth for the deadline,
		// including the manual-start exemption: manual trigger/backfill starts
		// get a moving one-hour-future deadline, so they never expire here.
		deadline := h.startWorkflowDeadline(ctx, scheduler, start)
		if !now.After(deadline) {
			continue
		}
		// Unlike the attempt-zero path, this isn't gated on useScheduledAction:
		// promotion already established that the schedule wanted this action and
		// spent its slot, so the miss is real regardless of the schedule's
		// current paused/limited state.
		//
		// A running action contributed if one is still running, or if the
		// previous action's CloseTime (stored in DesiredTime) was already past
		// this start's deadline.
		actionRunning := isRunning || start.GetDesiredTime().AsTime().After(deadline)
		result.missedCatchupByActionRunning[actionRunning]++
		result.discardStarts = append(result.discardStarts, start)
		droppedCounter.Record(1, metrics.ReasonTag(bufferedStartDroppedMissedCatchup))
	}

	// Terminate overrides cancel if both are requested.
	if action.NeedTerminate {
		result.terminateWorkflows = runningWorkflows
	} else if action.NeedCancel {
		result.cancelWorkflows = runningWorkflows
	}

	return
}

// applyBackoff updates start's BackoffTime based on err and the retry policy.
// `now` is the framework clock captured at task start - using time.Now would
// diverge from the LastProcessedTime/eligibility comparison in tests.
func (h *InvokerExecuteTaskHandler) applyBackoff(start *schedulespb.BufferedStart, err error, now time.Time) {
	if err == nil {
		return
	}

	var delay time.Duration
	if rateLimitDelay, ok := isRateLimitedError(err); ok {
		delay = rateLimitDelay
	} else {
		// Elapsed time is left at 0 because we bound on number of attempts.
		delay = h.config.RetryPolicy().ComputeNextDelay(0, int(start.Attempt), nil)
	}

	start.BackoffTime = timestamppb.New(now.Add(delay))
}

// startWorkflowDeadline returns the latest time at which a buffered workflow
// should be started, instead of dropped. The deadline puts an upper bound on
// the number of retry attempts per buffered start.
func (h *InvokerProcessBufferTaskHandler) startWorkflowDeadline(
	ctx chasm.Context,
	scheduler *Scheduler,
	start *schedulespb.BufferedStart,
) time.Time {
	var timeout time.Duration

	if start.Manual {
		// For manual starts, use a default value in the future, as the catchup window
		// doesn't apply. Manual starts may only time out through max attempt count,
		// not deadline.
		return ctx.Now(scheduler).Add(time.Hour)
	}

	// Set request deadline based on the schedule's catchup window, which is the
	// latest time that it's acceptable to start this workflow.
	tweakables := h.config.Tweakables(scheduler.Namespace)
	timeout = catchupWindow(scheduler, tweakables)

	timeout = max(timeout, startWorkflowMinDeadline)

	return start.ActualTime.AsTime().Add(timeout)
}

func (h *InvokerExecuteTaskHandler) startWorkflow(
	ctx context.Context,
	metricsHandler metrics.Handler,
	scheduler *Scheduler,
	start *schedulespb.BufferedStart,
	lastCompletionState *schedulerpb.LastCompletionResult,
	schedulerRef []byte,
	timeSkippingConfig *commonpb.TimeSkippingConfig,
	timeSkippingStatePropagation *commonpb.TimeSkippingStatePropagation,
) error {
	requestSpec := scheduler.GetSchedule().GetAction().GetStartWorkflow()

	// Inclusive bound: Attempt is 1-based, so the attempt numbered
	// InvokerMaxStartAttempts is the last one that gets an RPC.
	if start.Attempt > InvokerMaxStartAttempts {
		return errRetryLimitExceeded
	}

	// Get rate limiter permission once per buffered start, on the first attempt only.
	if start.Attempt == 1 {
		delay, err := h.getRateLimiterPermission()
		if err != nil {
			return err
		}
		if delay > 0 {
			return newRateLimitedError(delay)
		}
	}

	reusePolicy := enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE
	if start.Manual {
		reusePolicy = enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
	}

	tracksCompletionResult := internal.TracksCompletionResult(start.GetOverlapPolicy())
	// Nil unless there is a result: SDKs treat any non-nil Payloads as present (V1 parity).
	var lcr *commonpb.Payloads
	continuedFailure := lastCompletionState.Failure
	// Older binaries may have persisted an empty payload from a no-result workflow.
	if tracksCompletionResult && !internal.IsEmptyPayload(lastCompletionState.Success) {
		lcr = &commonpb.Payloads{Payloads: []*commonpb.Payload{lastCompletionState.Success}}
	}
	if !tracksCompletionResult {
		continuedFailure = nil
	}
	var callbacks []*commonpb.Callback
	if tracksCompletionResult {
		callback, err := chasm.GenerateNexusCallback(schedulerRef, start.RequestId, h.config.EncodeInternalTokenWithEnvelope(scheduler.Namespace))
		if err != nil {
			return err
		}
		callbacks = []*commonpb.Callback{callback}
	}
	request := &workflowservice.StartWorkflowExecutionRequest{
		CompletionCallbacks:          callbacks,
		Header:                       requestSpec.Header,
		Identity:                     scheduler.identity(),
		Input:                        requestSpec.Input,
		Memo:                         requestSpec.Memo,
		Namespace:                    scheduler.Namespace,
		RequestId:                    start.RequestId,
		RetryPolicy:                  requestSpec.RetryPolicy,
		SearchAttributes:             scheduler.startWorkflowSearchAttributes(start.NominalTime.AsTime()),
		TaskQueue:                    requestSpec.TaskQueue,
		UserMetadata:                 requestSpec.UserMetadata,
		WorkflowExecutionTimeout:     requestSpec.WorkflowExecutionTimeout,
		WorkflowId:                   start.WorkflowId,
		WorkflowIdReusePolicy:        reusePolicy,
		WorkflowRunTimeout:           requestSpec.WorkflowRunTimeout,
		WorkflowTaskTimeout:          requestSpec.WorkflowTaskTimeout,
		WorkflowType:                 requestSpec.WorkflowType,
		Priority:                     requestSpec.Priority,
		TimeSkippingConfig:           timeSkippingConfig,
		TimeSkippingStatePropagation: timeSkippingStatePropagation,
		ContinuedFailure:             continuedFailure,
		LastCompletionResult:         lcr,
	}
	if h.config.Tweakables(scheduler.Namespace).EnableVersioningOverride {
		request.VersioningOverride = requestSpec.VersioningOverride
	}

	result, err := h.frontendClient.StartWorkflowExecution(ctx, request)
	if err != nil {
		return err
	}
	actualStartTime := h.timeSource.Now()
	// Reconstruct virtual time from wall time.
	actualStartTime = actualStartTime.Add(
		timeSkippingStatePropagation.GetInitialSkippedDuration().AsDuration(),
	)

	// Set metadata on the cloned start. The clone was created in startWorkflows
	// before spawning this goroutine, and will be copied back to the Invoker's
	// BufferedStarts in recordExecuteResult.
	start.RunId = result.RunId
	start.StartTime = timestamppb.New(actualStartTime)
	start.HasCallback = tracksCompletionResult

	// Record time taken from action eligible to workflow started.
	if !start.Manual && !timeSkippingConfig.GetEnabled() {
		desiredTime := cmp.Or(start.DesiredTime, start.ActualTime)
		metricsHandler.
			Timer(metrics.ScheduleActionDelay.Name()).
			Record(actualStartTime.Sub(desiredTime.AsTime()))
		// Record total delay from original schedule time, including any overlap policy wait.
		metricsHandler.
			Timer(metrics.ScheduleActionE2EDelay.Name()).
			Record(actualStartTime.Sub(start.ActualTime.AsTime()))
	}
	return nil
}

func (h *InvokerExecuteTaskHandler) terminateWorkflow(
	ctx context.Context,
	scheduler *Scheduler,
	target *commonpb.WorkflowExecution,
) error {
	request := &historyservice.TerminateWorkflowExecutionRequest{
		NamespaceId: scheduler.NamespaceId,
		TerminateRequest: &workflowservice.TerminateWorkflowExecutionRequest{
			Namespace:           scheduler.Namespace,
			WorkflowExecution:   &commonpb.WorkflowExecution{WorkflowId: target.WorkflowId},
			Reason:              "terminated by schedule overlap policy",
			Identity:            scheduler.identity(),
			FirstExecutionRunId: target.RunId,
		},
	}
	_, err := h.historyClient.TerminateWorkflowExecution(ctx, request)
	return err
}

func (h *InvokerExecuteTaskHandler) cancelWorkflow(
	ctx context.Context,
	scheduler *Scheduler,
	target *commonpb.WorkflowExecution,
) error {
	request := &historyservice.RequestCancelWorkflowExecutionRequest{
		NamespaceId: scheduler.NamespaceId,
		CancelRequest: &workflowservice.RequestCancelWorkflowExecutionRequest{
			Namespace:           scheduler.Namespace,
			WorkflowExecution:   &commonpb.WorkflowExecution{WorkflowId: target.WorkflowId},
			Reason:              "cancelled by schedule overlap policy",
			Identity:            scheduler.identity(),
			FirstExecutionRunId: target.RunId,
		},
	}
	_, err := h.historyClient.RequestCancelWorkflowExecution(ctx, request)
	return err
}

// getRateLimiterPermission returns a delay for which the caller should wait
// before proceeding. If an error is returned, execution should not proceed, and
// reservation should be retried.
func (h *InvokerExecuteTaskHandler) getRateLimiterPermission() (delay time.Duration, err error) {
	// For now, we're only going to rate limit via APS.
	return
}

func isAlreadyStartedError(err error) bool {
	var expectedErr *serviceerror.WorkflowExecutionAlreadyStarted
	return errors.As(err, &expectedErr)
}

func isBusyWorkflowError(err error) bool {
	expectedErr, ok := errors.AsType[*serviceerror.ResourceExhausted](err)
	return ok && expectedErr.Cause == enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW
}

func isRateLimitedError(err error) (time.Duration, bool) {
	if expectedErr, ok := errors.AsType[*rateLimitedError](err); ok {
		return expectedErr.delay, true
	}
	return 0, false
}

func isRetryableError(err error) bool {
	_, rateLimited := isRateLimitedError(err)
	return !errors.Is(err, errRetryLimitExceeded) &&
		(rateLimited ||
			common.IsServiceTransientError(err) ||
			common.IsContextDeadlineExceededErr(err))
}

func newRateLimitedError(delay time.Duration) error {
	return &rateLimitedError{delay}
}

func (r *rateLimitedError) Error() string {
	return fmt.Sprintf("rate limited for %s", r.delay)
}

func (h *InvokerExecuteTaskHandler) newInvokerTaskHandlerContext(
	ctx context.Context,
	scheduler *Scheduler,
) invokerTaskHandlerContext {
	tweakables := h.config.Tweakables(scheduler.Namespace)
	maxActions := tweakables.MaxActionsPerExecution
	if maxActions <= 0 {
		maxActions = DefaultTweakables.MaxActionsPerExecution
	}

	return invokerTaskHandlerContext{
		Context:      ctx,
		actionsTaken: 0,
		maxActions:   maxActions,
	}
}

func (i invokerTaskHandlerContext) Clone() invokerTaskHandlerContext {
	return invokerTaskHandlerContext{
		Context:      i.Context,
		actionsTaken: i.actionsTaken,
		maxActions:   i.maxActions,
	}
}
