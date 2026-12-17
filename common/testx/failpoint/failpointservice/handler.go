// Package failpointservice serves the failpoint registry of a process over gRPC, so that a test can
// inject failpoints into a process it did not start. It is for test environments only: whoever can
// reach the service can change, hold, or panic the process.
package failpointservice

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"go.temporal.io/testx/failpoint"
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
	// maxRules bounds the number of rules of a rule set.
	maxRules = 256
	// maxAwaiting bounds the AwaitBlock calls that wait at the same time.
	maxAwaiting = 64
	// maxRequestIDs bounds the request IDs that the service remembers to ignore retries.
	maxRequestIDs = 1024
)

// Rules is the writer of the rules of the registry that ApplyRules uses. failpoint.RuleController
// is one. ApplyRemote returns failpoint.ErrRulesOwned if another source owns the rules, and
// failpoint.ErrRulesClosed once the service shuts down.
type Rules interface {
	ApplyRemote(failpoint.RuleSet) error
	CloseRemote()
}

// Option configures a service.
type Option func(*Service)

// WithDimensions sets the scope dimensions that the requests and the rules may name, by name. Without
// them, a request with a scope fails.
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
	return func(s *Service) { s.dimensions = dimensions }
}

// WithRules sets the writer of the rules that ApplyRules uses, for a process whose rules also come from
// another source. By default the service owns them.
func WithRules(rules Rules) Option {
	return func(s *Service) { s.rules = rules }
}

// Service serves remote failpoint control of a registry.
type Service struct {
	failpointservicev1.UnimplementedFailpointServiceServer

	registrations registrations
	rules         Rules
	dimensions    map[string]failpoint.Dimension
	requests      requestLog
	awaiting      chan struct{}
}

// New returns the service of registry, or nil without one. Close it when the process stops.
func New(registry *failpoint.Registry, opts ...Option) *Service {
	if registry == nil {
		return nil
	}
	s := &Service{
		registrations: registrations{registry: registry, owned: make(map[string][]registration)},
		awaiting:      make(chan struct{}, maxAwaiting),
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.rules == nil {
		s.rules = failpoint.NewRuleController(registry, s.dimensions)
	}
	return s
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
	h.rules.CloseRemote()
	h.registrations.disableAll(true)
}

func (h *Service) InjectReturn(_ context.Context, request *failpointservicev1.InjectReturnRequest) (*failpointservicev1.InjectReturnResponse, error) {
	err := h.requests.once("InjectReturn", request.GetRequestId(), func() error {
		target, recurrence, err := parseInjection(h.dimensions, request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindFault)
		if err != nil {
			return err
		}
		injected, err := parseReturnError(request.GetErrorName(), request.GetErrorMessage())
		if err != nil {
			return err
		}

		handle := failpoint.New(target.key.Fault)
		handle.Return(injected, h.registrations.options(target, handle, recurrence)...)
		return h.registrations.set(target, handle, nil)
	})
	if err != nil {
		return nil, err
	}
	return &failpointservicev1.InjectReturnResponse{}, nil
}

func (h *Service) InjectBlock(_ context.Context, request *failpointservicev1.InjectBlockRequest) (*failpointservicev1.InjectBlockResponse, error) {
	err := h.requests.once("InjectBlock", request.GetRequestId(), func() error {
		target, recurrence, err := parseInjection(h.dimensions, request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindFault)
		if err != nil {
			return err
		}

		handle := failpoint.New(target.key.Fault)
		wait := handle.Block(h.registrations.options(target, handle, recurrence)...).WaitBlocked
		return h.registrations.set(target, handle, wait)
	})
	if err != nil {
		return nil, err
	}
	return &failpointservicev1.InjectBlockResponse{}, nil
}

func (h *Service) AwaitBlock(ctx context.Context, request *failpointservicev1.AwaitBlockRequest) (*failpointservicev1.AwaitBlockResponse, error) {
	target, err := parseTarget(h.dimensions, request.GetTarget(), failpoint.KeyKindFault)
	if err != nil {
		return nil, err
	}
	select {
	case h.awaiting <- struct{}{}:
		defer func() { <-h.awaiting }()
	default:
		return nil, status.Errorf(codes.ResourceExhausted, "%d AwaitBlock calls are waiting; wait for one to return", maxAwaiting)
	}
	err = h.registrations.waitForBlock(ctx, target)
	if errors.Is(err, failpoint.ErrNotBlocked) {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return &failpointservicev1.AwaitBlockResponse{}, nil
}

func (h *Service) InjectPanic(_ context.Context, request *failpointservicev1.InjectPanicRequest) (*failpointservicev1.InjectPanicResponse, error) {
	err := h.requests.once("InjectPanic", request.GetRequestId(), func() error {
		target, recurrence, err := parseInjection(h.dimensions, request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindFault)
		if err != nil {
			return err
		}

		if len(request.GetMessage()) > maxMessageBytes {
			return status.Errorf(codes.InvalidArgument, "a panic message exceeds %d bytes", maxMessageBytes)
		}
		handle := failpoint.New(target.key.Fault)
		handle.Panic(errors.New(request.GetMessage()), h.registrations.options(target, handle, recurrence)...)
		return h.registrations.set(target, handle, nil)
	})
	if err != nil {
		return nil, err
	}
	return &failpointservicev1.InjectPanicResponse{}, nil
}

func (h *Service) InjectPause(_ context.Context, request *failpointservicev1.InjectPauseRequest) (*failpointservicev1.InjectPauseResponse, error) {
	err := h.requests.once("InjectPause", request.GetRequestId(), func() error {
		target, recurrence, err := parseInjection(h.dimensions, request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindFault)
		if err != nil {
			return err
		}
		duration, err := parseDuration(request.GetDuration())
		if err != nil {
			return err
		}

		handle := failpoint.New(target.key.Fault)
		handle.Pause(duration, h.registrations.options(target, handle, recurrence)...)
		return h.registrations.set(target, handle, nil)
	})
	if err != nil {
		return nil, err
	}
	return &failpointservicev1.InjectPauseResponse{}, nil
}

func (h *Service) EnableSwitch(_ context.Context, request *failpointservicev1.EnableSwitchRequest) (*failpointservicev1.EnableSwitchResponse, error) {
	err := h.requests.once("EnableSwitch", request.GetRequestId(), func() error {
		target, recurrence, err := parseInjection(h.dimensions, request.GetTarget(), request.GetRecurrence(), failpoint.KeyKindSwitch)
		if err != nil {
			return err
		}

		handle := failpoint.New(target.key.Switch)
		handle.On(h.registrations.options(target, handle, recurrence)...)
		return h.registrations.set(target, handle, nil)
	})
	if err != nil {
		return nil, err
	}
	return &failpointservicev1.EnableSwitchResponse{}, nil
}

func (h *Service) DisableFailpoint(_ context.Context, request *failpointservicev1.DisableFailpointRequest) (*failpointservicev1.DisableFailpointResponse, error) {
	target, err := parseTarget(h.dimensions, request.GetTarget(), 0)
	if err != nil {
		return nil, err
	}
	h.registrations.disable(target, nil)
	return &failpointservicev1.DisableFailpointResponse{}, nil
}

func (h *Service) DisableAllFailpoints(context.Context, *failpointservicev1.DisableAllFailpointsRequest) (*failpointservicev1.DisableAllFailpointsResponse, error) {
	h.registrations.disableAll(false)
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
	for _, key := range h.registrations.registry.RegistrationsForKeys(keys[start:end]) {
		response.Failpoints = append(response.Failpoints, describeKey(key))
	}
	if end < len(keys) {
		response.NextPageToken = keys[end-1].Name
	}
	return response, nil
}

func (h *Service) ApplyRules(_ context.Context, request *failpointservicev1.ApplyRulesRequest) (*failpointservicev1.ApplyRulesResponse, error) {
	set, err := parseRules(h.dimensions, request.GetRulesJson())
	if err != nil {
		return nil, err
	}
	if err := h.rules.ApplyRemote(set); err != nil {
		return nil, ruleError(err)
	}
	return &failpointservicev1.ApplyRulesResponse{}, nil
}

// ruleError maps the error of the writer of the rules to a status. A status the writer chose, and the end of
// the context, stay as they are.
func ruleError(err error) error {
	switch {
	case errors.Is(err, failpoint.ErrRulesOwned):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, failpoint.ErrRulesClosed):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, failpoint.ErrInvalidRules):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	}
	if st, ok := status.FromError(err); ok {
		return st.Err()
	}
	return status.Error(codes.Internal, err.Error())
}

// requestLog remembers the request IDs that the service handled, so that a retry of a request whose response
// was lost does not run it twice. It forgets the oldest IDs beyond maxRequestIDs.
type requestLog struct {
	mu       sync.Mutex
	done     map[string]struct{}
	order    []string
	inflight map[string]struct{}
}

// once runs do unless a request with the same ID and method already succeeded, and then reports success without
// running it. A request without an ID always runs. A failure is not remembered, so the client can retry it.
func (l *requestLog) once(method, id string, do func() error) error {
	if id == "" {
		return do()
	}
	key := method + "/" + id
	l.mu.Lock()
	if _, ok := l.done[key]; ok {
		l.mu.Unlock()
		return nil
	}
	if _, ok := l.inflight[key]; ok {
		l.mu.Unlock()
		return status.Error(codes.Aborted, "the request is still running; retry it")
	}
	if l.inflight == nil {
		l.inflight = make(map[string]struct{})
	}
	l.inflight[key] = struct{}{}
	l.mu.Unlock()

	err := do()

	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.inflight, key)
	if err != nil {
		return err
	}
	if l.done == nil {
		l.done = make(map[string]struct{})
	}
	l.done[key] = struct{}{}
	l.order = append(l.order, key)
	if len(l.order) > maxRequestIDs {
		delete(l.done, l.order[0])
		l.order = l.order[1:]
	}
	return nil
}
