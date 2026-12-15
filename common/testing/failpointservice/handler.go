//go:build test_dep

package failpointservice

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/failpointservice/v1"
	"go.temporal.io/server/common/testing/failpointrules"
	"go.temporal.io/testx/failpoint"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Controller serves remote failpoint control on the process's gRPC listeners.
type Controller struct {
	failpointservice.UnimplementedFailpointServiceServer

	registrations registrations
	rules         *failpointrules.Controller
}

func newController(registry *failpoint.Registry, rules *failpointrules.Controller) *Controller {
	if registry == nil {
		return nil
	}
	if rules == nil {
		rules = failpointrules.NewController(registry)
	}
	return &Controller{
		registrations: registrations{registry: registry, owned: make(map[string][]registration)},
		rules:         rules,
	}
}

func (h *Controller) close() {
	h.rules.CloseRemote()
	h.registrations.disableAll(true)
}

func (h *Controller) InjectReturn(_ context.Context, request *failpointservice.InjectReturnRequest) (*failpointservice.InjectReturnResponse, error) {
	target, recurrence, err := parseInjection(request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindFault)
	if err != nil {
		return nil, err
	}
	injected, err := parseReturnError(request.GetErrorName(), request.GetErrorMessage())
	if err != nil {
		return nil, err
	}

	handle := failpoint.New(target.key.Fault)
	handle.Return(injected, h.registrations.options(target, handle, recurrence)...)
	if err := h.registrations.set(target, handle, nil); err != nil {
		return nil, err
	}
	return &failpointservice.InjectReturnResponse{}, nil
}

func (h *Controller) InjectBlock(_ context.Context, request *failpointservice.InjectBlockRequest) (*failpointservice.InjectBlockResponse, error) {
	target, recurrence, err := parseInjection(request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindFault)
	if err != nil {
		return nil, err
	}

	handle := failpoint.New(target.key.Fault)
	wait := handle.Block(h.registrations.options(target, handle, recurrence)...)
	if err := h.registrations.set(target, handle, wait); err != nil {
		return nil, err
	}
	return &failpointservice.InjectBlockResponse{}, nil
}

func (h *Controller) AwaitBlock(ctx context.Context, request *failpointservice.AwaitBlockRequest) (*failpointservice.AwaitBlockResponse, error) {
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

func (h *Controller) InjectPanic(_ context.Context, request *failpointservice.InjectPanicRequest) (*failpointservice.InjectPanicResponse, error) {
	target, recurrence, err := parseInjection(request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindFault)
	if err != nil {
		return nil, err
	}

	handle := failpoint.New(target.key.Fault)
	handle.Panic(errors.New(request.GetMessage()), h.registrations.options(target, handle, recurrence)...)
	if err := h.registrations.set(target, handle, nil); err != nil {
		return nil, err
	}
	return &failpointservice.InjectPanicResponse{}, nil
}

func (h *Controller) InjectPause(_ context.Context, request *failpointservice.InjectPauseRequest) (*failpointservice.InjectPauseResponse, error) {
	target, recurrence, err := parseInjection(request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindFault)
	if err != nil {
		return nil, err
	}
	duration, err := parseDuration(request.GetDuration())
	if err != nil {
		return nil, err
	}

	handle := failpoint.New(target.key.Fault)
	handle.Pause(duration, h.registrations.options(target, handle, recurrence)...)
	if err := h.registrations.set(target, handle, nil); err != nil {
		return nil, err
	}
	return &failpointservice.InjectPauseResponse{}, nil
}

func (h *Controller) EnableSwitch(_ context.Context, request *failpointservice.EnableSwitchRequest) (*failpointservice.EnableSwitchResponse, error) {
	target, recurrence, err := parseInjection(request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindSwitch)
	if err != nil {
		return nil, err
	}

	handle := failpoint.New(target.key.Switch)
	handle.On(h.registrations.options(target, handle, recurrence)...)
	if err := h.registrations.set(target, handle, nil); err != nil {
		return nil, err
	}
	return &failpointservice.EnableSwitchResponse{}, nil
}

func (h *Controller) DisableFailpoint(_ context.Context, request *failpointservice.DisableFailpointRequest) (*failpointservice.DisableFailpointResponse, error) {
	target, err := parseTarget(request.GetTarget(), 0)
	if err != nil {
		return nil, err
	}
	h.registrations.disable(target, nil)
	return &failpointservice.DisableFailpointResponse{}, nil
}

func (h *Controller) DisableAllFailpoints(context.Context, *failpointservice.DisableAllFailpointsRequest) (*failpointservice.DisableAllFailpointsResponse, error) {
	h.registrations.disableAll(false)
	return &failpointservice.DisableAllFailpointsResponse{}, nil
}

func (h *Controller) ListFailpoints(_ context.Context, request *failpointservice.ListFailpointsRequest) (*failpointservice.ListFailpointsResponse, error) {
	size := cmp.Or(request.GetPageSize(), 50)
	if size < 0 {
		return nil, status.Error(codes.InvalidArgument, "page_size must be nonnegative")
	}

	keys := failpoint.Keys()
	start := 0
	if token := request.GetPageToken(); token != "" {
		index, ok := slices.BinarySearchFunc(keys, token, func(key failpoint.KeyInfo, name string) int {
			return strings.Compare(key.Name, name)
		})
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid page_token")
		}
		start = index + 1
	}
	end := min(start+int(min(size, 100)), len(keys))
	response := &failpointservice.ListFailpointsResponse{Failpoints: make([]*failpointservice.FailpointInfo, 0, end-start)}
	for _, key := range h.registrations.registry.RegistrationsForKeys(keys[start:end]) {
		response.Failpoints = append(response.Failpoints, describeKey(key))
	}
	if end < len(keys) {
		response.NextPageToken = keys[end-1].Name
	}
	return response, nil
}

func (h *Controller) ApplyRules(_ context.Context, request *failpointservice.ApplyRulesRequest) (*failpointservice.ApplyRulesResponse, error) {
	set, err := parseRules(request.GetRulesJson())
	if err != nil {
		return nil, err
	}
	if err := h.rules.ApplyRemote(set); err != nil {
		return nil, serviceerror.ToStatus(err).Err()
	}
	return &failpointservice.ApplyRulesResponse{}, nil
}
