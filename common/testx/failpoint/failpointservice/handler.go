// Package failpointservice serves the failpoint registry of a process over gRPC, so that a test can
// inject failpoints into a process it did not start. It is for test environments only: whoever can
// reach the service can change, hold, or panic the process. Use NewFromController to share
// a controller with the process's rule configuration source.
package failpointservice

import (
	"cmp"
	"context"
	"slices"
	"strings"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// maxMessageBytes bounds the error and panic messages that remote clients leave in the process.
	maxMessageBytes = 4 << 10
	// maxRulesBytes bounds the JSON of a rule set, which also bounds the work to validate it.
	maxRulesBytes = 256 << 10
	// maxAwaiting bounds the AwaitBlock calls that wait at the same time.
	maxAwaiting = 64
	// maxRequestIDs bounds the request IDs that the service remembers to ignore retries.
	maxRequestIDs = 1024
)

// Option configures the controller built by New.
type Option = failpointcontrol.ControllerOption

// WithDimensions sets the scope dimensions used by injections and rules.
func WithDimensions(dimensions map[string]failpoint.Dimension) Option {
	return failpointcontrol.WithDimensions(dimensions)
}

// Service serves remote failpoint control of a registry.
type Service struct {
	failpointservicev1.UnimplementedFailpointServiceServer

	controller *failpointcontrol.Controller
	requests   requestLog
	awaiting   chan struct{}
}

// New returns the service of registry, or nil without one. Close it when the process stops.
func New(registry *failpoint.Registry, opts ...Option) *Service {
	if registry == nil {
		return nil
	}
	return NewFromController(failpointcontrol.NewController(registry, opts...))
}

// NewFromController serves an existing controller. Closing the service closes the controller.
func NewFromController(controller *failpointcontrol.Controller) *Service {
	if controller == nil {
		return nil
	}
	return &Service{controller: controller, awaiting: make(chan struct{}, maxAwaiting)}
}

// Register serves the remote control of registry on server and returns the function that closes it.
// It registers nothing without a registry.
func Register(server grpc.ServiceRegistrar, registry *failpoint.Registry, opts ...Option) (closeService func()) {
	service := New(registry, opts...)
	if service == nil {
		return func() {}
	}
	failpointservicev1.RegisterFailpointServiceServer(server, service)
	return service.Close
}

// Close removes the registrations and rules that remote control installed and releases its holds.
func (h *Service) Close() {
	if h == nil {
		return
	}
	h.controller.Close()
}

func (h *Service) InjectReturn(ctx context.Context, request *failpointservicev1.InjectReturnRequest) (*failpointservicev1.InjectReturnResponse, error) {
	target := request.GetTarget()
	err := h.requests.once("InjectReturn", request.GetRequestId(), func() error {
		opts, err := h.injectionOptions(target, request.GetRecurrence(), failpoint.KeyKindFault)
		if err != nil {
			return err
		}
		injected, err := parseReturnError(request.GetErrorName(), request.GetErrorMessage())
		if err != nil {
			return h.targetError(target, failpoint.KeyKindFault, err)
		}
		return h.controller.Return(ctx, target.GetKey(), injected, opts...)
	})
	if err != nil {
		return nil, controlStatus(err)
	}
	return &failpointservicev1.InjectReturnResponse{}, nil
}

func (h *Service) InjectBlock(ctx context.Context, request *failpointservicev1.InjectBlockRequest) (*failpointservicev1.InjectBlockResponse, error) {
	target := request.GetTarget()
	err := h.requests.once("InjectBlock", request.GetRequestId(), func() error {
		opts, err := h.injectionOptions(target, request.GetRecurrence(), failpoint.KeyKindFault)
		if err != nil {
			return err
		}
		return h.controller.Block(ctx, target.GetKey(), opts...)
	})
	if err != nil {
		return nil, controlStatus(err)
	}
	return &failpointservicev1.InjectBlockResponse{}, nil
}

func (h *Service) AwaitBlock(ctx context.Context, request *failpointservicev1.AwaitBlockRequest) (*failpointservicev1.AwaitBlockResponse, error) {
	target := request.GetTarget()
	if err := h.controller.ValidateTarget(target.GetKey(), target.GetScope(), failpoint.KeyKindFault); err != nil {
		return nil, controlStatus(err)
	}
	select {
	case h.awaiting <- struct{}{}:
		defer func() { <-h.awaiting }()
	default:
		return nil, status.Errorf(codes.ResourceExhausted, "%d AwaitBlock calls are waiting; wait for one to return", maxAwaiting)
	}
	if err := h.controller.WaitForBlock(ctx, target.GetKey(), failpointcontrol.WithScope(target.GetScope())); err != nil {
		return nil, controlStatus(err)
	}
	return &failpointservicev1.AwaitBlockResponse{}, nil
}

func (h *Service) InjectPanic(ctx context.Context, request *failpointservicev1.InjectPanicRequest) (*failpointservicev1.InjectPanicResponse, error) {
	target := request.GetTarget()
	err := h.requests.once("InjectPanic", request.GetRequestId(), func() error {
		opts, err := h.injectionOptions(target, request.GetRecurrence(), failpoint.KeyKindFault)
		if err != nil {
			return err
		}
		if len(request.GetMessage()) > maxMessageBytes {
			err := status.Errorf(codes.InvalidArgument, "a panic message exceeds %d bytes", maxMessageBytes)
			return h.targetError(target, failpoint.KeyKindFault, err)
		}
		return h.controller.Panic(ctx, target.GetKey(), request.GetMessage(), opts...)
	})
	if err != nil {
		return nil, controlStatus(err)
	}
	return &failpointservicev1.InjectPanicResponse{}, nil
}

func (h *Service) InjectPause(ctx context.Context, request *failpointservicev1.InjectPauseRequest) (*failpointservicev1.InjectPauseResponse, error) {
	target := request.GetTarget()
	err := h.requests.once("InjectPause", request.GetRequestId(), func() error {
		opts, err := h.injectionOptions(target, request.GetRecurrence(), failpoint.KeyKindFault)
		if err != nil {
			return err
		}
		duration, err := parseDuration(request.GetDuration())
		if err != nil {
			return h.targetError(target, failpoint.KeyKindFault, err)
		}
		return h.controller.Pause(ctx, target.GetKey(), duration, opts...)
	})
	if err != nil {
		return nil, controlStatus(err)
	}
	return &failpointservicev1.InjectPauseResponse{}, nil
}

func (h *Service) EnableSwitch(ctx context.Context, request *failpointservicev1.EnableSwitchRequest) (*failpointservicev1.EnableSwitchResponse, error) {
	target := request.GetTarget()
	err := h.requests.once("EnableSwitch", request.GetRequestId(), func() error {
		opts, err := h.injectionOptions(target, request.GetRecurrence(), failpoint.KeyKindSwitch)
		if err != nil {
			return err
		}
		return h.controller.EnableSwitch(ctx, target.GetKey(), opts...)
	})
	if err != nil {
		return nil, controlStatus(err)
	}
	return &failpointservicev1.EnableSwitchResponse{}, nil
}

func (h *Service) DisableFailpoint(ctx context.Context, request *failpointservicev1.DisableFailpointRequest) (*failpointservicev1.DisableFailpointResponse, error) {
	target := request.GetTarget()
	if err := h.controller.Disable(ctx, target.GetKey(), failpointcontrol.WithScope(target.GetScope())); err != nil {
		return nil, controlStatus(err)
	}
	return &failpointservicev1.DisableFailpointResponse{}, nil
}

func (h *Service) DisableAllFailpoints(ctx context.Context, _ *failpointservicev1.DisableAllFailpointsRequest) (*failpointservicev1.DisableAllFailpointsResponse, error) {
	if err := h.controller.DisableAll(ctx); err != nil {
		return nil, controlStatus(err)
	}
	return &failpointservicev1.DisableAllFailpointsResponse{}, nil
}

func (h *Service) ListFailpoints(_ context.Context, request *failpointservicev1.ListFailpointsRequest) (*failpointservicev1.ListFailpointsResponse, error) {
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
	response := &failpointservicev1.ListFailpointsResponse{Failpoints: make([]*failpointservicev1.FailpointInfo, 0, end-start)}
	for _, key := range h.controller.ListKeys(keys[start:end]) {
		response.Failpoints = append(response.Failpoints, describeKey(key))
	}
	if end < len(keys) {
		response.NextPageToken = keys[end-1].Name
	}
	return response, nil
}

func (h *Service) ApplyRules(ctx context.Context, request *failpointservicev1.ApplyRulesRequest) (*failpointservicev1.ApplyRulesResponse, error) {
	spec, err := parseRules(request.GetRulesJson())
	if err != nil {
		return nil, err
	}
	if err := h.controller.ApplyRules(ctx, spec); err != nil {
		return nil, controlStatus(err)
	}
	return &failpointservicev1.ApplyRulesResponse{}, nil
}
