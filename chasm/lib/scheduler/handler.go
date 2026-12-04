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

func isSchedulerSentinel(ctx context.Context, namespaceID, scheduleID string) (bool, error) {
	return chasm.ReadComponent(
		ctx,
		chasm.NewComponentRef[*Scheduler](
			chasm.ExecutionKey{
				NamespaceID: namespaceID,
				BusinessID:  scheduleID,
			},
		),
		func(s *Scheduler, _ chasm.Context, _ *struct{}) (bool, error) {
			return s.IsSentinel(), nil
		},
		(*struct{})(nil),
	)
}

// replaceSentinel closes a sentinel so the real scheduler can take the key.
// Callers must hold the create: the sentinel is either this request's own, or
// this request holds the V1 key, so the sentinel's V1-path writer cannot win.
func replaceSentinel(ctx context.Context, namespaceID, scheduleID, runID, reason string) error {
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
				s.getOrCreateEventLog(ctx).LogEvent(ctx, "sentinel closed: "+reason)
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
	if alreadyStarted, ok := errors.AsType[*chasm.ExecutionAlreadyStartedError](err); ok && requestID != "" {
		// Cross-path retries "V1 died after phase 1; retry V2" and "both died
		// after phase 1; retry V2" (also the final step of the "retry V1 then V2"
		// cases): the key holds this request's own sentinel.
		ownSentinel := alreadyStarted.CurrentRequestID == SentinelRequestID(requestID)
		// Cross-path race: this request holds the V1 key, so any V1-path
		// request that wrote this sentinel can't finish.
		holdsV1Key := req.GetV1KeyRequestId() == SentinelRequestID(requestID)
		if ownSentinel || holdsV1Key {
			msg, reason := "CreateSchedule cross-path retry: replacing CHASM sentinel written by this request",
				"replaced by CHASM create from the same request"
			if !ownSentinel {
				msg, reason = "CreateSchedule cross-path race: this request holds the V1 key, replacing another request's CHASM sentinel",
					"replaced by CHASM create holding the V1 key"
			}
			h.logger.Info(msg,
				tag.ScheduleID(req.FrontendRequest.ScheduleId),
				tag.WorkflowNamespaceID(req.NamespaceId),
				tag.RequestID(requestID))
			// Fails with AlreadyExists if the key holds a real scheduler.
			if err = replaceSentinel(ctx, req.NamespaceId, req.FrontendRequest.ScheduleId, alreadyStarted.CurrentRunID, reason); err == nil {
				err = start()
			}
		}
	}

	if _, ok := errors.AsType[*chasm.ExecutionAlreadyStartedError](err); ok {
		// Check if the existing schedule is a sentinel.
		//
		// TODO lina@ - this can be removed (as well as all other sentinel business)
		// after fully migrated to CHASM schedulers.
		isSentinel, readErr := isSchedulerSentinel(ctx, req.NamespaceId, req.FrontendRequest.ScheduleId)
		if readErr != nil {
			return nil, readErr
		}
		if isSentinel {
			return nil, ErrSentinel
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

	if _, ok := errors.AsType[*chasm.ExecutionAlreadyStartedError](err); ok {
		// Check if the existing schedule is a sentinel. Sentinels are
		// auto-deleted SentinelIdleTime after schedule creation; the
		// V1 schedule will keep retrying migration until it expires.
		isSentinel, readErr := isSchedulerSentinel(ctx, req.NamespaceId, scheduleID)
		if readErr != nil {
			return nil, readErr
		}
		if isSentinel {
			h.logger.Warn(
				fmt.Sprintf("Migration blocked by sentinel schedule; sentinel will auto-delete %v after schedule creation", SentinelIdleTime),
				tag.NewStringTag("schedule-id", scheduleID),
			)
			return nil, ErrSentinelBlocked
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

	if alreadyStarted, ok := errors.AsType[*chasm.ExecutionAlreadyStartedError](err); ok {
		// A real scheduler created by this same CreateSchedule request means an
		// earlier attempt already succeeded on the CHASM path.
		if req.RequestId != "" && alreadyStarted.CurrentRequestID == req.RequestId {
			return &schedulerpb.CreateSentinelResponse{CurrentRequestId: alreadyStarted.CurrentRequestID}, nil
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
		return &schedulerpb.CreateSentinelResponse{CurrentRequestId: alreadyStarted.CurrentRequestID}, nil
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
		chasm.WithRequestID(req.FrontendRequest.RequestId),
	)
	if errors.Is(err, chasm.ErrRequestIDAlreadyUsed) {
		// A retry of a request that already succeeded.
		return &schedulerpb.UpdateScheduleResponse{
			FrontendResponse: &workflowservice.UpdateScheduleResponse{},
		}, nil
	}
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
		chasm.WithRequestID(req.FrontendRequest.RequestId),
	)
	if errors.Is(err, chasm.ErrRequestIDAlreadyUsed) {
		// A retry of a request that already succeeded.
		return &schedulerpb.PatchScheduleResponse{
			FrontendResponse: &workflowservice.PatchScheduleResponse{},
		}, nil
	}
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
		func(s *Scheduler, ctx chasm.MutableContext, req *schedulerpb.MigrateToWorkflowRequest) (*schedulerpb.MigrateToWorkflowResponse, error) {
			if s.IsSentinel() {
				return nil, ErrSentinelBlocked
			}
			return s.MigrateToWorkflow(ctx, req)
		},
		req,
	)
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
