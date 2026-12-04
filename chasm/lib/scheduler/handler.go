package scheduler

import (
	"context"
	"errors"
	"fmt"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	legacyscheduler "go.temporal.io/server/service/worker/scheduler"
)

type handler struct {
	schedulerpb.UnimplementedSchedulerServiceServer

	logger      log.Logger
	specBuilder *legacyscheduler.SpecBuilder
}

func newHandler(logger log.Logger, specBuilder *legacyscheduler.SpecBuilder) *handler {
	return &handler{
		logger:      logger,
		specBuilder: specBuilder,
	}
}

// replaceOwnSentinel closes a sentinel that was written on behalf of the same
// CreateSchedule request (by a V1-path frontend during a mixed-version window),
// so the real scheduler can take the key. The CHASM path wins this tiebreak;
// the V1 path defers (see the frontend's createScheduleWorkflow).
func replaceOwnSentinel(ctx context.Context, namespaceID, scheduleID, runID string) error {
	_, _, err := chasm.UpdateComponent(
		ctx,
		chasm.NewComponentRef[*Scheduler](chasm.ExecutionKey{
			NamespaceID: namespaceID,
			BusinessID:  scheduleID,
			RunID:       runID,
		}),
		func(s *Scheduler, ctx chasm.MutableContext, _ struct{}) (struct{}, error) {
			if !s.IsSentinel() {
				return struct{}{}, serviceerror.NewAlreadyExistsf("schedule %q is already registered", scheduleID)
			}
			if !s.Closed {
				s.getOrCreateEventLog(ctx).LogEvent(ctx, "sentinel closed: replaced by CHASM create from the same request")
				s.Closed = true
			}
			return struct{}{}, nil
		},
		struct{}{},
	)
	return err
}

func (h *handler) CreateSchedule(ctx context.Context, req *schedulerpb.CreateScheduleRequest) (resp *schedulerpb.CreateScheduleResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	requestID := req.FrontendRequest.RequestId
	start := func() error {
		_, err := chasm.StartExecution(
			ctx,
			chasm.ExecutionKey{
				NamespaceID: req.NamespaceId,
				BusinessID:  req.FrontendRequest.ScheduleId,
			},
			CreateScheduler,
			req,
			chasm.WithRequestID(requestID),
		)
		return err
	}

	err = start()
	// Cross-path retries "V1 died after phase 1; retry V2" and "both died after
	// phase 1; retry V2" (also the final step of the "retry V1 then V2" cases):
	// the key holds this request's own sentinel.
	var ownSentinelErr *chasm.ExecutionAlreadyStartedError
	if errors.As(err, &ownSentinelErr) &&
		requestID != "" && ownSentinelErr.CurrentRequestID == SentinelRequestID(requestID) {
		h.logger.Info("CreateSchedule cross-path retry: replacing CHASM sentinel written by this request",
			tag.ScheduleID(req.FrontendRequest.ScheduleId),
			tag.WorkflowNamespaceID(req.NamespaceId),
			tag.RequestID(requestID))
		if err = replaceOwnSentinel(ctx, req.NamespaceId, req.FrontendRequest.ScheduleId, ownSentinelErr.CurrentRunID); err == nil {
			err = start()
		}
	}

	var alreadyStartedErr *chasm.ExecutionAlreadyStartedError
	if errors.As(err, &alreadyStartedErr) {
		// Check if the existing schedule is a sentinel.
		//
		// TODO lina@ - this can be removed (as well as all other sentinel business)
		// after fully migrated to CHASM schedulers.
		_, readErr := chasm.ReadComponent(
			ctx,
			chasm.NewComponentRef[*Scheduler](
				chasm.ExecutionKey{
					NamespaceID: req.NamespaceId,
					BusinessID:  req.FrontendRequest.ScheduleId,
				},
			),
			func(s *Scheduler, ctx chasm.Context, _ *struct{}) (*struct{}, error) {
				if s.IsSentinel() {
					return nil, ErrSentinel
				}
				return nil, nil
			},
			(*struct{})(nil),
		)
		if readErr != nil {
			return nil, readErr // Returns ErrSentinel (404) if sentinel
		}
		return nil, serviceerror.NewAlreadyExistsf("schedule %q is already registered", req.FrontendRequest.ScheduleId)
	}

	return &schedulerpb.CreateScheduleResponse{
		FrontendResponse: &workflowservice.CreateScheduleResponse{
			ConflictToken: initialSerializedConflictToken,
		},
	}, err
}

// CreateFromMigrationState creates a CHASM schedule from migrated V1 state.
// Used during migration from workflow-backed schedules to CHASM schedules.
func (h *handler) CreateFromMigrationState(ctx context.Context, req *schedulerpb.CreateFromMigrationStateRequest) (resp *schedulerpb.CreateFromMigrationStateResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	scheduleID := req.GetState().GetSchedulerState().GetScheduleId()
	_, err = chasm.StartExecution(
		ctx,
		chasm.ExecutionKey{
			NamespaceID: req.NamespaceId,
			BusinessID:  scheduleID,
		},
		CreateSchedulerFromMigration,
		req,
	)

	var alreadyStartedErr *chasm.ExecutionAlreadyStartedError
	if errors.As(err, &alreadyStartedErr) {
		// Check if the existing schedule is a sentinel. Sentinels are
		// auto-deleted SentinelIdleTime after schedule creation; the
		// V1 schedule will keep retrying migration until it expires.
		_, readErr := chasm.ReadComponent(
			ctx,
			chasm.NewComponentRef[*Scheduler](
				chasm.ExecutionKey{
					NamespaceID: req.NamespaceId,
					BusinessID:  scheduleID,
				},
			),
			func(s *Scheduler, ctx chasm.Context, _ *struct{}) (*struct{}, error) {
				if s.IsSentinel() {
					return nil, ErrSentinel
				}
				return nil, nil
			},
			(*struct{})(nil),
		)
		if readErr != nil {
			if errors.Is(readErr, ErrSentinel) {
				h.logger.Warn(
					fmt.Sprintf("Migration blocked by sentinel schedule; sentinel will auto-delete %v after schedule creation", SentinelIdleTime),
					tag.NewStringTag("schedule-id", scheduleID),
				)
				return nil, ErrSentinelBlocked
			}
			return nil, readErr
		}
		return nil, serviceerror.NewAlreadyExistsf("schedule %q is already registered", scheduleID)
	}

	return &schedulerpb.CreateFromMigrationStateResponse{}, err
}

func (h *handler) CreateSentinel(ctx context.Context, req *schedulerpb.CreateSentinelRequest) (resp *schedulerpb.CreateSentinelResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	_, err = chasm.StartExecution(
		ctx,
		chasm.ExecutionKey{
			NamespaceID: req.NamespaceId,
			BusinessID:  req.ScheduleId,
		},
		CreateSentinelFn,
		req,
		chasm.WithRequestID(SentinelRequestID(req.RequestId)),
	)

	var alreadyStartedErr *chasm.ExecutionAlreadyStartedError
	if errors.As(err, &alreadyStartedErr) {
		// A real scheduler created by this same CreateSchedule request means an
		// earlier attempt already succeeded on the CHASM path.
		if req.RequestId != "" && alreadyStartedErr.CurrentRequestID == req.RequestId {
			return &schedulerpb.CreateSentinelResponse{CurrentRequestId: alreadyStartedErr.CurrentRequestID}, nil
		}
		// If a sentinel already exists, succeed idempotently.
		// If a real scheduler exists, fail.
		_, readErr := chasm.ReadComponent(
			ctx,
			chasm.NewComponentRef[*Scheduler](
				chasm.ExecutionKey{
					NamespaceID: req.NamespaceId,
					BusinessID:  req.ScheduleId,
				},
			),
			func(s *Scheduler, ctx chasm.Context, _ *struct{}) (*struct{}, error) {
				if s.IsSentinel() {
					return nil, nil
				}
				return nil, serviceerror.NewAlreadyExistsf("schedule %q is already registered", req.ScheduleId)
			},
			(*struct{})(nil),
		)
		if readErr != nil {
			return nil, readErr
		}
		return &schedulerpb.CreateSentinelResponse{CurrentRequestId: alreadyStartedErr.CurrentRequestID}, nil
	}
	if err != nil {
		return nil, err
	}

	return &schedulerpb.CreateSentinelResponse{CurrentRequestId: SentinelRequestID(req.RequestId)}, nil
}

func (h *handler) UpdateSchedule(ctx context.Context, req *schedulerpb.UpdateScheduleRequest) (resp *schedulerpb.UpdateScheduleResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	resp, _, err = chasm.UpdateComponent(
		ctx,
		chasm.NewComponentRef[*Scheduler](
			chasm.ExecutionKey{
				NamespaceID: req.NamespaceId,
				BusinessID:  req.FrontendRequest.ScheduleId,
			},
		),
		(*Scheduler).Update,
		req,
	)
	return resp, err
}

func (h *handler) PatchSchedule(ctx context.Context, req *schedulerpb.PatchScheduleRequest) (resp *schedulerpb.PatchScheduleResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	resp, _, err = chasm.UpdateComponent(
		ctx,
		chasm.NewComponentRef[*Scheduler](
			chasm.ExecutionKey{
				NamespaceID: req.NamespaceId,
				BusinessID:  req.FrontendRequest.ScheduleId,
			},
		),
		(*Scheduler).Patch,
		req,
	)
	return resp, err
}

func (h *handler) DeleteSchedule(ctx context.Context, req *schedulerpb.DeleteScheduleRequest) (resp *schedulerpb.DeleteScheduleResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	resp, _, err = chasm.UpdateComponent(
		ctx,
		chasm.NewComponentRef[*Scheduler](
			chasm.ExecutionKey{
				NamespaceID: req.NamespaceId,
				BusinessID:  req.FrontendRequest.ScheduleId,
			},
		),
		(*Scheduler).Delete,
		req,
	)
	return resp, err
}

func (h *handler) MigrateToWorkflow(ctx context.Context, req *schedulerpb.MigrateToWorkflowRequest) (resp *schedulerpb.MigrateToWorkflowResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	resp, _, err = chasm.UpdateComponent(
		ctx,
		chasm.NewComponentRef[*Scheduler](
			chasm.ExecutionKey{
				NamespaceID: req.NamespaceId,
				BusinessID:  req.ScheduleId,
			},
		),
		(*Scheduler).MigrateToWorkflow,
		req,
	)
	if errors.Is(err, ErrSentinel) {
		return nil, ErrSentinelBlocked
	}
	return resp, err
}

func (h *handler) DescribeSchedule(ctx context.Context, req *schedulerpb.DescribeScheduleRequest) (resp *schedulerpb.DescribeScheduleResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	resp, err = chasm.ReadComponent(
		ctx,
		chasm.NewComponentRef[*Scheduler](
			chasm.ExecutionKey{
				NamespaceID: req.NamespaceId,
				BusinessID:  req.FrontendRequest.ScheduleId,
			},
		),
		func(s *Scheduler, ctx chasm.Context, req *schedulerpb.DescribeScheduleRequest) (*schedulerpb.DescribeScheduleResponse, error) {
			return s.Describe(ctx, req, h.specBuilder)
		},
		req,
	)
	return resp, err
}

func (h *handler) ListScheduleMatchingTimes(ctx context.Context, req *schedulerpb.ListScheduleMatchingTimesRequest) (resp *schedulerpb.ListScheduleMatchingTimesResponse, err error) {
	defer log.CapturePanic(h.logger, &err)

	resp, err = chasm.ReadComponent(
		ctx,
		chasm.NewComponentRef[*Scheduler](
			chasm.ExecutionKey{
				NamespaceID: req.NamespaceId,
				BusinessID:  req.FrontendRequest.ScheduleId,
			},
		),
		func(s *Scheduler, ctx chasm.Context, req *schedulerpb.ListScheduleMatchingTimesRequest) (*schedulerpb.ListScheduleMatchingTimesResponse, error) {
			return s.ListMatchingTimes(ctx, req, h.specBuilder)
		},
		req,
	)
	return resp, err
}
