package scheduler

import (
	"context"
	"errors"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerinternal "go.temporal.io/server/chasm/lib/scheduler/internal"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	legacyscheduler "go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/protobuf/types/known/timestamppb"
)

//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination spec_processor_mock.go

type (
	// SpecProcessor is used by the Generator and Backfiller to generate buffered
	// actions according to the schedule spec.
	SpecProcessor interface {
		// ProcessTimeRange generates buffered actions according to the schedule spec for
		// the given time range.
		//
		// The parameter manual is propagated to the returned BufferedStarts. When the limit
		// is set to a non-nil pointer, it will be decremented for each buffered start, and
		// manual batches stop at zero or after a lookup needs multiple slices.
		// Automated batches count remaining actions as dropped once full.
		//
		// If backfillID is set, it will be used to generate request IDs.
		ProcessTimeRange(
			scheduler *Scheduler,
			start, end time.Time,
			overlapPolicy enumspb.ScheduleOverlapPolicy,
			workflowID string,
			backfillID string,
			manual bool,
			limit *int,
		) (*ProcessedTimeRange, error)

		// NextTime provides a peek at the next time in the spec following 'after'.
		NextTime(scheduler *Scheduler, after time.Time) (legacyscheduler.GetNextTimeResult, error)
	}

	SpecProcessorImpl struct {
		config         *Config
		metricsHandler metrics.Handler
		logger         log.Logger
		specBuilder    *legacyscheduler.SpecBuilder
	}

	ProcessedTimeRange struct {
		NextWakeupTime time.Time
		LastActionTime time.Time
		BufferedStarts []*schedulespb.BufferedStart
		// DroppedCount is the number of actions that would have been buffered but
		// were dropped due to the limit being reached. Only populated when a limit
		// is provided.
		DroppedCount int64
	}
)

func NewSpecProcessor(
	config *Config,
	metricsHandler metrics.Handler,
	logger log.Logger,
	specBuilder *legacyscheduler.SpecBuilder,
) *SpecProcessorImpl {
	return &SpecProcessorImpl{
		config:         config,
		metricsHandler: metricsHandler,
		logger:         logger,
		specBuilder:    specBuilder,
	}
}

func (s *SpecProcessorImpl) ProcessTimeRange(
	scheduler *Scheduler,
	start, end time.Time,
	overlapPolicy enumspb.ScheduleOverlapPolicy,
	workflowID string,
	backfillID string,
	manual bool,
	limit *int,
) (*ProcessedTimeRange, error) {
	tweakables := s.config.Tweakables(scheduler.Namespace)
	metricsHandler := newTaggedMetricsHandler(s.metricsHandler, scheduler)
	overlapPolicy = scheduler.resolveOverlapPolicy(overlapPolicy)

	s.logger.Debug("ProcessTimeRange",
		tag.Time("start", start),
		tag.Time("end", end),
		tag.Any("overlap-policy", overlapPolicy),
		tag.Bool("manual", manual))

	// Peek at paused/remaining actions state and don't bother if we're not going to
	// take an action now. (Don't count as missed catchup window either.)
	// Skip over entire time range if paused or no actions can be taken.
	//
	// Manual (backfill/patch) runs are always buffered here.
	if !scheduler.useScheduledAction(false) && !manual {
		// Use end as last action time so that we don't reprocess time spent paused.
		next, err := s.NextTime(scheduler, end)
		wakeup, err := s.checkNextScheduleResult(scheduler, metricsHandler, next, err)
		if err != nil {
			return nil, err
		}

		return &ProcessedTimeRange{
			NextWakeupTime: wakeup,
			LastActionTime: end,
			BufferedStarts: nil,
		}, nil
	}

	catchupWindow := catchupWindow(scheduler, tweakables)

	// Preserve the high water mark until an action is processed. NextTime searches
	// nominal times, so advancing to end could skip an action whose nominal time
	// has passed but whose jittered fire time is still in the future. The loop also
	// advances past actions intentionally skipped or dropped.
	lastAction := start
	if !manual && !tweakables.EnableGeneratorJitterFix {
		lastAction = end
	}

	var next legacyscheduler.GetNextTimeResult
	var err error
	var bufferedStarts []*schedulespb.BufferedStart
	var droppedCount int64
	recordedGenerateLatency := false
	// Once the buffer fills, drop further automated actions (counted in
	// droppedCount) instead of buffering. A non-manual limit already <= 0 means
	// the buffer was full on entry, so the whole range drops. Manual (backfill)
	// callers pass a positive limit and break to retry the remainder, never drop.
	limitReached := limit != nil && !manual && *limit <= 0
	computeLimitWarning := false
	for cursor := start; ; {
		var yielded bool
		next, yielded, err = s.nextTime(scheduler, cursor)
		if err != nil || next.Next.IsZero() || next.Next.After(end) {
			break
		}
		cursor = next.Next
		computeLimitWarning = computeLimitWarning || next.ComputeLimitWarning
		lastAction = next.Next

		if scheduler.Info.UpdateTime.AsTime().After(next.Next) && !manual {
			// If we've received an update that took effect after the LastProcessedTime high
			// water mark, discard actions that were scheduled to kick off before the update.
			// Skip this check for manual (backfill) actions since they explicitly request
			// past times.
			s.logger.Info("ProcessBuffer skipped an action due to update time",
				tag.Time("updateTime", scheduler.Info.UpdateTime.AsTime()),
				tag.Time("droppedActionTime", next.Next))
			continue
		}

		// Record generate latency only for the first action in the batch to
		// avoid inflating the metric when catching up over a large time range.
		if !manual && !recordedGenerateLatency {
			metricsHandler.Timer(metrics.ScheduleGenerateLatency.Name()).
				Record(end.Sub(next.Next))
			recordedGenerateLatency = true
		}

		if !manual && end.Sub(next.Next) > catchupWindow {
			s.logger.Info("Schedule missed catchup window",
				tag.Time("now", end),
				tag.Time("time", next.Next))
			// Action's nominal time was already past the catchup window when
			// the generator processed the time range. It was never buffered.
			metricsHandler.WithTags(
				metrics.StringTag(metrics.ScheduleMissedReasonTag, metrics.ScheduleMissedReasonNotBuffered),
				metrics.StringTag(metrics.ScheduleActionRunningTag, metrics.ScheduleActionRunningNone),
			).Counter(metrics.ScheduleMissedCatchupWindow.Name()).Record(1)

			scheduler.Info.MissedCatchupWindow++
			continue
		}

		if limitReached {
			droppedCount++
			continue
		}
		bufferedStarts = append(bufferedStarts, &schedulespb.BufferedStart{
			NominalTime:   timestamppb.New(next.Nominal),
			ActualTime:    timestamppb.New(next.Next),
			OverlapPolicy: overlapPolicy,
			Manual:        manual,
			RequestId:     generateRequestID(scheduler, backfillID, next.Nominal, next.Next),
			WorkflowId:    schedulerinternal.GenerateWorkflowID(workflowID, next.Nominal),
		})

		if limit != nil {
			(*limit)--
			// A backfill can release the transaction after an expensive match.
			// The next task resumes after lastAction, even on a different pod.
			// Automated runs must still account for the whole range.
			if manual && (*limit <= 0 || yielded) {
				break
			}
			if *limit <= 0 {
				limitReached = true
			}
		}
	}

	// Fold any warning seen mid-loop into the terminal result so it isn't lost.
	next.ComputeLimitWarning = next.ComputeLimitWarning || computeLimitWarning
	nextWakeup, err := s.checkNextScheduleResult(scheduler, metricsHandler, next, err)
	if err != nil {
		return nil, err
	}

	return &ProcessedTimeRange{
		NextWakeupTime: nextWakeup,
		LastActionTime: lastAction,
		BufferedStarts: bufferedStarts,
		DroppedCount:   droppedCount,
	}, nil
}

// checkNextScheduleResult resolves a NextTime result/error into a next-wakeup time.
// and handles error cases
func (s *SpecProcessorImpl) checkNextScheduleResult(
	scheduler *Scheduler,
	metricsHandler metrics.Handler,
	next legacyscheduler.GetNextTimeResult,
	err error,
) (time.Time, error) {
	if err == nil {
		// Warn (non-fatal) case: the search went long but still resolved.
		if next.ComputeLimitWarning {
			metricsHandler.Counter(metrics.ScheduleComputeLimitWarning.Name()).Record(1)
			newTaggedLogger(s.logger, scheduler).Warn(
				"schedule spec next-time search crossed the warn threshold; continuing (spec may be over-excluded)")
		}
		return next.Next, nil
	}

	// special case: broken or pathological spec
	// in this particular case, just swallow the error and log.
	// The spec will just degrade to return nothing.
	if errors.Is(err, legacyscheduler.ErrComputeLimitExceeded) {
		metricsHandler.Counter(metrics.ScheduleComputeLimitExceeded.Name()).Record(1)
		newTaggedLogger(s.logger, scheduler).Warn(
			"schedule spec next-time search hit the compute limit; taking no further action until the spec is changed")
		return time.Time{}, nil
	}
	return time.Time{}, err
}

func catchupWindow(s *Scheduler, tweakables Tweakables) time.Duration {
	cw := s.Schedule.GetPolicies().GetCatchupWindow()
	// Only a positive value below the minimum is clamped up
	if cw == nil || cw.AsDuration() <= 0 {
		return tweakables.DefaultCatchupWindow
	}
	return max(cw.AsDuration(), tweakables.MinCatchupWindow)
}

// NextTime returns the next time result, or an error if the schedule cannot be compiled.
func (s *SpecProcessorImpl) NextTime(scheduler *Scheduler, after time.Time) (legacyscheduler.GetNextTimeResult, error) {
	next, _, err := s.nextTime(scheduler, after)
	return next, err
}

func (s *SpecProcessorImpl) nextTime(
	scheduler *Scheduler,
	after time.Time,
) (legacyscheduler.GetNextTimeResult, bool, error) {
	spec, err := scheduler.getCompiledSpec(s.specBuilder)
	if err != nil {
		s.logger.Error("Invalid schedule", tag.Error(err))
		return legacyscheduler.GetNextTimeResult{}, false, err
	}

	return spec.GetNextTimeContext(context.Background(), scheduler.jitterSeed(), after)
}
