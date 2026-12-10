//go:build test_dep

package failpointservice

import (
	"context"
	"errors"

	"go.temporal.io/server/api/failpointservice/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/testx/failpoint"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type handler struct {
	failpointservice.UnimplementedFailpointServiceServer

	registrations registrations
	logger        log.Logger
}

func newHandler(registry *failpoint.Registry, logger log.Logger) *handler {
	return &handler{
		registrations: registrations{
			registry: registry,
			owned:    make(map[string][]registration),
		},
		logger: logger,
	}
}

func (h *handler) InjectReturn(_ context.Context, request *failpointservice.InjectReturnRequest) (*failpointservice.InjectReturnResponse, error) {
	target, recurrence, err := parseInjection(request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindFault)
	if err != nil {
		return nil, err
	}
	injected, err := parseReturnError(request.GetErrorName(), request.GetErrorMessage())
	if err != nil {
		return nil, err
	}

	handle := failpoint.New(target.key.Fault)
	handle.Return(injected, recurrence)
	h.registrations.set(target, handle, nil)
	return &failpointservice.InjectReturnResponse{}, nil
}

func (h *handler) InjectBlock(_ context.Context, request *failpointservice.InjectBlockRequest) (*failpointservice.InjectBlockResponse, error) {
	target, recurrence, err := parseInjection(request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindFault)
	if err != nil {
		return nil, err
	}

	handle := failpoint.New(target.key.Fault)
	wait := handle.Block(recurrence)
	h.registrations.set(target, handle, wait)
	return &failpointservice.InjectBlockResponse{}, nil
}

func (h *handler) AwaitBlock(ctx context.Context, request *failpointservice.AwaitBlockRequest) (*failpointservice.AwaitBlockResponse, error) {
	target, err := parseTarget(request.GetTarget(), failpoint.KeyKindFault)
	if err != nil {
		return nil, err
	}
	err = h.registrations.waitForBlock(ctx, target)
	if errors.Is(err, failpoint.ErrNotBlocking) {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return &failpointservice.AwaitBlockResponse{}, nil
}

func (h *handler) InjectPanic(_ context.Context, request *failpointservice.InjectPanicRequest) (*failpointservice.InjectPanicResponse, error) {
	target, recurrence, err := parseInjection(request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindFault)
	if err != nil {
		return nil, err
	}

	handle := failpoint.New(target.key.Fault)
	handle.Panic(errors.New(request.GetMessage()), recurrence)
	h.registrations.set(target, handle, nil)
	return &failpointservice.InjectPanicResponse{}, nil
}

func (h *handler) InjectPause(_ context.Context, request *failpointservice.InjectPauseRequest) (*failpointservice.InjectPauseResponse, error) {
	target, recurrence, err := parseInjection(request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindFault)
	if err != nil {
		return nil, err
	}
	duration, err := parseDuration(request.GetDuration())
	if err != nil {
		return nil, err
	}

	handle := failpoint.New(target.key.Fault)
	handle.Pause(duration, recurrence)
	h.registrations.set(target, handle, nil)
	return &failpointservice.InjectPauseResponse{}, nil
}

func (h *handler) EnableSwitch(_ context.Context, request *failpointservice.EnableSwitchRequest) (*failpointservice.EnableSwitchResponse, error) {
	target, recurrence, err := parseInjection(request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindSwitch)
	if err != nil {
		return nil, err
	}

	h.registrations.set(target, failpoint.New(target.key.Switch).On(recurrence), nil)
	return &failpointservice.EnableSwitchResponse{}, nil
}

func (h *handler) DisableFailpoint(_ context.Context, request *failpointservice.DisableFailpointRequest) (*failpointservice.DisableFailpointResponse, error) {
	target, err := parseTarget(request.GetTarget(), 0)
	if err != nil {
		return nil, err
	}
	h.registrations.disable(target)
	return &failpointservice.DisableFailpointResponse{}, nil
}

func (h *handler) DisableAllFailpoints(context.Context, *failpointservice.DisableAllFailpointsRequest) (*failpointservice.DisableAllFailpointsResponse, error) {
	h.registrations.disableAll()
	return &failpointservice.DisableAllFailpointsResponse{}, nil
}

func (h *handler) ListFailpoints(context.Context, *failpointservice.ListFailpointsRequest) (*failpointservice.ListFailpointsResponse, error) {
	keys := h.registrations.registry.KeyRegistrations()
	response := &failpointservice.ListFailpointsResponse{Failpoints: make([]*failpointservice.FailpointInfo, 0, len(keys))}
	for _, key := range keys {
		response.Failpoints = append(response.Failpoints, describeKey(key))
	}
	return response, nil
}

func (h *handler) ApplyRules(_ context.Context, request *failpointservice.ApplyRulesRequest) (*failpointservice.ApplyRulesResponse, error) {
	set, err := parseRules(request.GetRulesJson())
	if err != nil {
		return nil, err
	}
	if err := h.registrations.registry.SetRules(set); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	h.logger.Info("Applied failpoint rules through FailpointService", tag.NewUInt64("failpoint-seed", set.Seed))
	return &failpointservice.ApplyRulesResponse{}, nil
}
