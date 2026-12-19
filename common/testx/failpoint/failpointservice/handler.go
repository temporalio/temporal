// Package failpointservice serves the failpoint registry of a process over gRPC, so that a test can
// inject failpoints into a process it did not start. It is for test environments only: whoever can
// reach the service can change, hold, or panic the process.
package failpointservice

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.temporal.io/testx/failpoint/internal/control"
	controlstatus "go.temporal.io/testx/failpoint/internal/status"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	// maxMessageBytes bounds the error and panic messages that remote clients leave in the process.
	maxMessageBytes = 4 << 10
	// maxRulesBytes bounds the JSON of a rule set, which also bounds the work to validate it.
	maxRulesBytes = 256 << 10
	// maxListPageBytes bounds the entire serialized ListFailpoints response.
	maxListPageBytes = 1 << 20
	// maxAwaiting bounds the AwaitBlock calls that wait at the same time.
	maxAwaiting = 64
)

// Option configures a service.
type Option func(*serviceOptions)

type serviceOptions struct {
	dimensions map[string]failpoint.Dimension
	rules      *failpoint.RuleController
}

// WithDimensions sets the scope dimensions that the operations and the rules may name, by name. Without
// them, an operation with a scope fails.
//
// Each name must be the name of its dimension: ListFailpoints reports scopes by the names of the
// dimensions, so an alias would send a client a scope that the service then rejects. WithDimensions
// panics on a name that differs.
func WithDimensions(dimensions map[string]failpoint.Dimension) Option {
	for name, dimension := range dimensions {
		if name != dimension.Name() {
			//nolint:forbidigo // an alias for a dimension is a programming error
			panic(fmt.Sprintf("failpointservice: dimension %q is registered as %q", dimension.Name(), name))
		}
	}
	snapshot := maps.Clone(dimensions)
	return func(options *serviceOptions) { options.dimensions = snapshot }
}

// WithRuleController shares rule ownership with another configuration source.
// The rule controller must use the service's registry and serves one service lifetime.
// Closing the service closes control rule writes, removes its control rules, and leaves
// configured rules in place.
func WithRuleController(rules *failpoint.RuleController) Option {
	return func(options *serviceOptions) { options.rules = rules }
}

// Service serves remote failpoint control of a registry.
type Service struct {
	failpointservicev1.UnimplementedFailpointServiceServer

	controller *control.Controller
	awaiting   chan struct{}
	closeOnce  sync.Once
}

// New returns the service of registry, or nil without one. Close it when the process stops.
// The service creates and owns its rule controller by default. New panics if a supplied
// rule controller uses a different registry or if registry is FromCtx.
func New(registry *failpoint.Registry, opts ...Option) *Service {
	if registry == nil {
		return nil
	}
	if registry == failpoint.FromCtx {
		//nolint:forbidigo // FromCtx is a programming error for a service.
		panic("failpointservice: a service needs a concrete registry, not FromCtx")
	}
	var options serviceOptions
	for _, opt := range opts {
		opt(&options)
	}
	return &Service{
		controller: control.New(registry, options.dimensions, options.rules),
		awaiting:   make(chan struct{}, maxAwaiting),
	}
}

// Register serves the remote control of registry on server and returns the function that closes it.
// It registers nothing without a registry.
func Register(server grpc.ServiceRegistrar, registry *failpoint.Registry, opts ...Option) (closeService func()) {
	service := New(registry, opts...)
	service.RegisterOn(server)
	return service.Close
}

// RegisterOn exposes the same service on one or more servers. The caller remains responsible for closing it.
func (h *Service) RegisterOn(server grpc.ServiceRegistrar) {
	if h != nil {
		failpointservicev1.RegisterFailpointServiceServer(server, h)
	}
}

// Control returns the in-process control of the same registry, rules, and request IDs.
func (h *Service) Control() failpointcontrol.Control {
	if h == nil {
		return nil
	}
	return h.controller
}

// Close removes the registrations and rules that control installed and releases its holds.
// Listing and removal remain available. Fresh injections return ErrClosed, fresh valid rule
// writes return ErrRulesClosed, and AwaitBlock and fresh UnblockFailpoint calls report ErrNotBlocked.
func (h *Service) Close() {
	if h == nil {
		return
	}
	h.closeOnce.Do(h.controller.Close)
}

func (h *Service) InjectReturn(ctx context.Context, request *failpointservicev1.InjectReturnRequest) (*failpointservicev1.InjectReturnResponse, error) {
	target := request.GetTarget()
	opts, err := h.injectionOptions(target, failpoint.KeyKindFault, request.GetRecurrence(), request.GetRequestId())
	if err != nil {
		return nil, err
	}
	injected, err := parseError(request.GetErrorName(), request.GetErrorMessage(), true)
	if err != nil {
		return nil, h.injectionError(target, failpoint.KeyKindFault, err)
	}
	if err := h.controller.Return(ctx, target.GetKey(), injected, opts...); err != nil {
		return nil, controlstatus.Encode(err)
	}
	return &failpointservicev1.InjectReturnResponse{}, nil
}

func (h *Service) InjectBlock(ctx context.Context, request *failpointservicev1.InjectBlockRequest) (*failpointservicev1.InjectBlockResponse, error) {
	target := request.GetTarget()
	opts, err := h.injectionOptions(target, failpoint.KeyKindFault, request.GetRecurrence(), request.GetRequestId())
	if err != nil {
		return nil, err
	}
	if err := h.controller.Block(ctx, target.GetKey(), opts...); err != nil {
		return nil, controlstatus.Encode(err)
	}
	return &failpointservicev1.InjectBlockResponse{}, nil
}

func (h *Service) AwaitBlock(ctx context.Context, request *failpointservicev1.AwaitBlockRequest) (*failpointservicev1.AwaitBlockResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, controlstatus.Encode(err)
	}
	target := request.GetTarget()
	select {
	case h.awaiting <- struct{}{}:
		defer func() { <-h.awaiting }()
	default:
		if err := h.controller.ValidateTarget(target.GetKey(), target.GetScope(), failpoint.KeyKindFault); err != nil {
			return nil, controlstatus.Encode(err)
		}
		return nil, controlstatus.Limit(fmt.Sprintf("%d AwaitBlock calls are waiting; wait for one to return", maxAwaiting))
	}
	if err := h.controller.WaitBlocked(ctx, target.GetKey(), failpointcontrol.WithScope(target.GetScope())); err != nil {
		return nil, controlstatus.Encode(err)
	}
	return &failpointservicev1.AwaitBlockResponse{}, nil
}

func (h *Service) UnblockFailpoint(ctx context.Context, request *failpointservicev1.UnblockFailpointRequest) (*failpointservicev1.UnblockFailpointResponse, error) {
	target := request.GetTarget()
	injected, err := parseError(request.GetErrorName(), request.GetErrorMessage(), false)
	if err != nil {
		return nil, h.injectionError(target, failpoint.KeyKindFault, err)
	}
	if err := h.controller.UnblockOne(ctx, target.GetKey(), injected, failpointcontrol.WithScope(target.GetScope()), failpointcontrol.WithRequestID(request.GetRequestId())); err != nil {
		return nil, controlstatus.Encode(err)
	}
	return &failpointservicev1.UnblockFailpointResponse{}, nil
}

func (h *Service) InjectPanic(ctx context.Context, request *failpointservicev1.InjectPanicRequest) (*failpointservicev1.InjectPanicResponse, error) {
	target := request.GetTarget()
	opts, err := h.injectionOptions(target, failpoint.KeyKindFault, request.GetRecurrence(), request.GetRequestId())
	if err != nil {
		return nil, err
	}
	if len(request.GetMessage()) > maxMessageBytes {
		return nil, h.injectionError(target, failpoint.KeyKindFault, controlstatus.InvalidArgument(fmt.Sprintf("a panic message exceeds %d bytes", maxMessageBytes)))
	}
	if err := h.controller.Panic(ctx, target.GetKey(), request.GetMessage(), opts...); err != nil {
		return nil, controlstatus.Encode(err)
	}
	return &failpointservicev1.InjectPanicResponse{}, nil
}

func (h *Service) InjectPause(ctx context.Context, request *failpointservicev1.InjectPauseRequest) (*failpointservicev1.InjectPauseResponse, error) {
	target := request.GetTarget()
	opts, err := h.injectionOptions(target, failpoint.KeyKindFault, request.GetRecurrence(), request.GetRequestId())
	if err != nil {
		return nil, err
	}
	duration, err := parseDuration(request.GetDuration())
	if err != nil {
		return nil, h.injectionError(target, failpoint.KeyKindFault, err)
	}
	if err := h.controller.Pause(ctx, target.GetKey(), duration, opts...); err != nil {
		return nil, controlstatus.Encode(err)
	}
	return &failpointservicev1.InjectPauseResponse{}, nil
}

func (h *Service) EnableSwitch(ctx context.Context, request *failpointservicev1.EnableSwitchRequest) (*failpointservicev1.EnableSwitchResponse, error) {
	target := request.GetTarget()
	opts, err := h.injectionOptions(target, failpoint.KeyKindSwitch, request.GetRecurrence(), request.GetRequestId())
	if err != nil {
		return nil, err
	}
	if err := h.controller.EnableSwitch(ctx, target.GetKey(), opts...); err != nil {
		return nil, controlstatus.Encode(err)
	}
	return &failpointservicev1.EnableSwitchResponse{}, nil
}

func (h *Service) RemoveFailpoint(ctx context.Context, request *failpointservicev1.RemoveFailpointRequest) (*failpointservicev1.RemoveFailpointResponse, error) {
	target := request.GetTarget()
	if err := h.controller.Remove(ctx, target.GetKey(), failpointcontrol.WithScope(target.GetScope()), failpointcontrol.WithRequestID(request.GetRequestId())); err != nil {
		return nil, controlstatus.Encode(err)
	}
	return &failpointservicev1.RemoveFailpointResponse{}, nil
}

func (h *Service) RemoveAllFailpoints(ctx context.Context, request *failpointservicev1.RemoveAllFailpointsRequest) (*failpointservicev1.RemoveAllFailpointsResponse, error) {
	if err := h.controller.RemoveAll(ctx, failpointcontrol.WithRequestID(request.GetRequestId())); err != nil {
		return nil, controlstatus.Encode(err)
	}
	return &failpointservicev1.RemoveAllFailpointsResponse{}, nil
}

// ListFailpoints returns a page of up to 1 MiB of serialized data. A key and its registrations
// stay together. If they cannot fit in a page, the RPC returns a listing-limit error.
func (h *Service) ListFailpoints(ctx context.Context, request *failpointservicev1.ListFailpointsRequest) (*failpointservicev1.ListFailpointsResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, controlstatus.Encode(err)
	}
	size := cmp.Or(request.GetPageSize(), 50)
	if size < 0 {
		return nil, controlstatus.InvalidArgument("page_size must be nonnegative")
	}

	keys := failpoint.Keys()
	start := 0
	if token := request.GetPageToken(); token != "" {
		index, ok := slices.BinarySearchFunc(keys, token, func(key failpoint.KeyInfo, name string) int {
			return strings.Compare(key.Name, name)
		})
		if !ok {
			return nil, controlstatus.InvalidArgument("invalid page_token")
		}
		start = index + 1
	}
	end := min(start+int(min(size, 100)), len(keys))
	response := &failpointservicev1.ListFailpointsResponse{Failpoints: make([]*failpointservicev1.FailpointInfo, 0, end-start)}
	pageBytes := 0
	for i := start; i < end; i++ {
		info := describeKey(h.controller.ListKeys(keys[i : i+1])[0])
		entryBytes := protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(info))
		var token string
		tokenBytes := 0
		if i+1 < len(keys) {
			token = info.GetKey()
			tokenBytes = protowire.SizeTag(2) + protowire.SizeBytes(len(token))
		}
		if entryBytes+tokenBytes > maxListPageBytes {
			if i > start {
				break
			}
			return nil, controlstatus.ListingLimit(fmt.Sprintf("listing for failpoint %q exceeds %d bytes", control.DiagnosticKey(info.GetKey()), maxListPageBytes))
		}
		if pageBytes+entryBytes+tokenBytes > maxListPageBytes {
			break
		}
		response.Failpoints = append(response.Failpoints, info)
		response.NextPageToken = token
		pageBytes += entryBytes
	}
	return response, nil
}

func (h *Service) ApplyRules(ctx context.Context, request *failpointservicev1.ApplyRulesRequest) (*failpointservicev1.ApplyRulesResponse, error) {
	spec, err := parseRules(request.GetRulesJson())
	if err != nil {
		return nil, err
	}
	if err := h.controller.ApplyRules(ctx, spec, failpointcontrol.WithRequestID(request.GetRequestId())); err != nil {
		return nil, controlstatus.Encode(err)
	}
	return &failpointservicev1.ApplyRulesResponse{}, nil
}
