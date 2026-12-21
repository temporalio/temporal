package interceptor

import (
	"context"
	"strings"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/api"
	"go.temporal.io/server/common/draft"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/namespace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const draftFilteringFailure = "draft field omission failed"

type DraftFieldsInterceptor struct {
	enabled      dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]string]
	registry     namespace.Registry
	logger       log.Logger
	omit         func(any, *draft.Selection) (bool, error)
	isEnabled    func(*draft.Selection, string) (bool, error)
	draftMethods map[string]string
}

type DraftFieldsInterceptorOption func(*DraftFieldsInterceptor)

// WithDraftMethods overrides the registered draft_method map (primarily for tests).
func WithDraftMethods(methods map[string]string) DraftFieldsInterceptorOption {
	return func(i *DraftFieldsInterceptor) {
		i.draftMethods = methods
	}
}

type draftInvocationKey struct{}
type draftInvocation struct{ selection *draft.Selection }

func NewDraftFieldsInterceptor(
	enabled dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]string],
	registry namespace.Registry,
	logger log.Logger,
	omit func(any, *draft.Selection) (bool, error),
	opts ...DraftFieldsInterceptorOption,
) *DraftFieldsInterceptor {
	i := &DraftFieldsInterceptor{
		enabled:      enabled,
		registry:     registry,
		logger:       logger,
		omit:         omit,
		isEnabled:    draft.IsEnabled,
		draftMethods: draft.Methods(),
	}
	for _, opt := range opts {
		opt(i)
	}
	return i
}

func draftMethod(method string) bool {
	return strings.HasPrefix(method, api.WorkflowServicePrefix) || strings.HasPrefix(method, api.OperatorServicePrefix)
}

func (i *DraftFieldsInterceptor) selection(req any) *draft.Selection {
	var name, id string
	if named, ok := req.(NamespaceNameGetter); ok {
		name = named.GetNamespace()
	}
	if identified, ok := req.(NamespaceIDGetter); ok {
		id = identified.GetNamespaceId()
	}
	if described, ok := req.(*workflowservice.DescribeNamespaceRequest); ok {
		id = described.GetId()
	}
	return draft.NewSelection(func() []string {
		if name != "" {
			return i.enabled(name)
		}
		if id != "" {
			name, err := i.registry.GetNamespaceName(namespace.ID(id))
			if err != nil {
				return nil
			}
			return i.enabled(name.String())
		}
		return i.enabled("")
	})
}

func (i *DraftFieldsInterceptor) omitRoot(msg any, selection *draft.Selection, method string) error {
	if _, ok := msg.(proto.Message); !ok {
		return nil
	}
	if _, err := i.omit(msg, selection); err != nil {
		i.logger.Error(draftFilteringFailure, tag.Operation(method))
		return status.Error(codes.Internal, draftFilteringFailure)
	}
	return nil
}

// OutgoingIntercept wraps the full chain, including successful early returns.
func (i *DraftFieldsInterceptor) OutgoingIntercept(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if !draftMethod(info.FullMethod) {
		return handler(ctx, req)
	}
	invocation := &draftInvocation{selection: i.selection(req)}
	ctx = context.WithValue(ctx, draftInvocationKey{}, invocation)
	resp, err := handler(ctx, req)
	if err != nil {
		return resp, err
	}
	if err := i.omitRoot(resp, invocation.selection, info.FullMethod); err != nil {
		return nil, err
	}
	return resp, nil
}

// IncomingIntercept runs immediately after existing namespace normalization.
// For draft_method RPCs, request omission is deferred to MethodIntercept (after
// authorization and the method gate) so req.Namespace on a draft_message
// request stays intact for logging, metrics, and authorization, and dynamic
// config is not evaluated before authorization.
func (i *DraftFieldsInterceptor) IncomingIntercept(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if !draftMethod(info.FullMethod) {
		return handler(ctx, req)
	}
	selection := i.selection(req)
	if invocation, ok := ctx.Value(draftInvocationKey{}).(*draftInvocation); ok {
		invocation.selection = selection
	}
	if _, isDraftMethod := i.draftMethods[info.FullMethod]; isDraftMethod {
		return handler(ctx, req)
	}
	if err := i.omitRoot(req, selection, info.FullMethod); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

// MethodIntercept gates unary draft_method RPCs after authorization and before
// handover, redirection, telemetry, and handler execution. For enabled
// draft_method RPCs, it performs the deferred request omission so any nested
// disabled draft fields are stripped before downstream interceptors and the
// handler execute.
func (i *DraftFieldsInterceptor) MethodIntercept(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if len(i.draftMethods) == 0 || !draftMethod(info.FullMethod) {
		return handler(ctx, req)
	}
	feature, ok := i.draftMethods[info.FullMethod]
	if !ok {
		return handler(ctx, req)
	}
	var selection *draft.Selection
	if invocation, ok := ctx.Value(draftInvocationKey{}).(*draftInvocation); ok && invocation != nil && invocation.selection != nil {
		selection = invocation.selection
	} else {
		selection = i.selection(req)
	}
	allowed, err := i.isEnabled(selection, feature)
	if err != nil {
		i.logger.Error("draft method check failed", tag.Error(err), tag.String("method", info.FullMethod))
		return nil, status.Error(codes.Internal, draftFilteringFailure)
	}
	if !allowed {
		return nil, status.Errorf(codes.Unimplemented, "unknown method %s", info.FullMethod)
	}
	if err := i.omitRoot(req, selection, info.FullMethod); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}
