package interceptor

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common/draft"
	"go.temporal.io/server/common/draft/testfixture"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/tasktoken"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

const draftTestMethod = "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo"

type draftNamedRequest struct {
	*testfixture.Message
	name string
}

func (r *draftNamedRequest) GetNamespace() string { return r.name }

type draftUnaffectedRequest struct {
	*emptypb.Empty
	name string
}

func (r *draftUnaffectedRequest) GetNamespace() string { return r.name }

func TestDraftFieldsResponseOnlyNamespaceBinding(t *testing.T) {
	reads := 0
	i := NewDraftFieldsInterceptor(func(name string) []string {
		reads++
		require.Equal(t, "disabled", name)
		return nil
	}, nil, log.NewNoopLogger(), draft.Omit)
	req := &draftUnaffectedRequest{Empty: &emptypb.Empty{}, name: "disabled"}
	response := draftMessage()
	_, err := draftInvoke(i, req, nil, func(context.Context, any) (any, error) {
		require.Zero(t, reads)
		req.name = "enabled"
		return response, nil
	})
	require.NoError(t, err)
	require.Empty(t, response.FeatureA)
	require.Equal(t, 1, reads)
}

func draftMessage() *testfixture.Message {
	return &testfixture.Message{Stable: "stable", FeatureA: "a", FeatureB: "b"}
}

func draftInvoke(i *DraftFieldsInterceptor, req any, middle grpc.UnaryServerInterceptor, handler grpc.UnaryHandler) (any, error) {
	info := &grpc.UnaryServerInfo{FullMethod: draftTestMethod}
	return i.OutgoingIntercept(context.Background(), req, info, func(ctx context.Context, req any) (any, error) {
		next := func(ctx context.Context, req any) (any, error) { return i.IncomingIntercept(ctx, req, info, handler) }
		if middle != nil {
			return middle(ctx, req, info, next)
		}
		return next(ctx, req)
	})
}

func TestDraftFieldsSelections(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled []string
		a, b    string
	}{
		{"empty", nil, "", ""}, {"a", []string{"feature-a"}, "a", ""},
		{"b", []string{"feature-b"}, "", "b"}, {"both", []string{"feature-a", "feature-b"}, "a", "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			configured := tc.enabled
			i := NewDraftFieldsInterceptor(func(name string) []string { reads++; require.Equal(t, "tenant", name); return configured }, nil, log.NewNoopLogger(), draft.Omit)
			req := &draftNamedRequest{Message: draftMessage(), name: "tenant"}
			response := draftMessage()
			out, err := draftInvoke(i, req, nil, func(_ context.Context, got any) (any, error) {
				require.Same(t, req, got)
				require.Equal(t, tc.a, req.FeatureA)
				require.Equal(t, tc.b, req.FeatureB)
				configured = []string{"feature-a", "feature-b"}
				return response, nil
			})
			require.NoError(t, err)
			require.Same(t, response, out)
			require.Equal(t, tc.a, response.FeatureA)
			require.Equal(t, tc.b, response.FeatureB)
			require.Equal(t, "stable", req.Stable)
			require.Equal(t, "stable", response.Stable)
			require.Equal(t, 1, reads)
		})
	}
}

func TestDraftFieldsNamespacePolicy(t *testing.T) {
	registry := namespace.NewMockRegistry(gomock.NewController(t))
	registry.EXPECT().GetNamespaceName(namespace.ID("known")).Return(namespace.Name("enabled"), nil)
	registry.EXPECT().GetNamespaceName(namespace.ID("missing")).Return(namespace.EmptyName, serviceerror.NewNamespaceNotFound("missing"))
	registry.EXPECT().GetNamespaceName(namespace.ID("describe-known")).Return(namespace.Name("disabled"), nil)
	registry.EXPECT().GetNamespaceName(namespace.ID("describe-missing")).Return(namespace.EmptyName, serviceerror.NewNamespaceNotFound("describe-missing"))
	for _, tc := range []struct {
		name       string
		req        any
		want       string
		configName string
		reads      int
	}{
		{"enabled", &draftNamedRequest{Message: draftMessage(), name: "enabled"}, "a", "enabled", 1},
		{"disabled", &draftNamedRequest{Message: draftMessage(), name: "disabled"}, "", "disabled", 1},
		{"global", &workflowservice.GetSystemInfoRequest{}, "a", "", 1},
		{"known-id", &operatorservice.DeleteNamespaceRequest{NamespaceId: "known"}, "a", "enabled", 1},
		{"unknown-id", &operatorservice.DeleteNamespaceRequest{NamespaceId: "missing"}, "", "", 0},
		{"describe-id", &workflowservice.DescribeNamespaceRequest{Id: "describe-known"}, "", "disabled", 1},
		{"describe-unknown-id", &workflowservice.DescribeNamespaceRequest{Id: "describe-missing"}, "", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			i := NewDraftFieldsInterceptor(func(name string) []string {
				reads++
				require.Equal(t, tc.configName, name)
				if name == "disabled" {
					return nil
				}
				return []string{"feature-a"}
			}, registry, log.NewNoopLogger(), draft.Omit)
			response := draftMessage()
			_, err := draftInvoke(i, tc.req, nil, func(context.Context, any) (any, error) { return response, nil })
			require.NoError(t, err)
			require.Equal(t, tc.want, response.FeatureA)
			require.Equal(t, tc.reads, reads)
		})
	}
}

func TestDraftFieldsNamespaceNormalization(t *testing.T) {
	for _, query := range []bool{false, true} {
		for _, enabled := range []bool{false, true} {
			registry := namespace.NewMockRegistry(gomock.NewController(t))
			registry.EXPECT().GetNamespaceByID(namespace.ID("id")).Return(namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Name: "normalized"}, nil, "local"), nil)
			serializer := tasktoken.NewSerializer()
			var req any
			if query {
				token, err := serializer.SerializeQueryTaskToken(&tokenspb.QueryTask{NamespaceId: "id"})
				require.NoError(t, err)
				req = &workflowservice.RespondQueryTaskCompletedRequest{TaskToken: token}
			} else {
				token, err := serializer.Serialize(&tokenspb.Task{NamespaceId: "id"})
				require.NoError(t, err)
				req = &workflowservice.RespondActivityTaskCompletedRequest{TaskToken: token}
			}
			reads := 0
			i := NewDraftFieldsInterceptor(func(name string) []string {
				reads++
				require.Equal(t, "normalized", name)
				if enabled {
					return []string{"feature-a"}
				}
				return nil
			}, registry, log.NewNoopLogger(), draft.Omit)
			validator := NewNamespaceValidatorInterceptor(registry, dynamicconfig.GetBoolPropertyFn(false), dynamicconfig.GetIntPropertyFn(100), nil)
			response := draftMessage()
			_, err := draftInvoke(i, req, validator.NamespaceValidateIntercept, func(context.Context, any) (any, error) { return response, nil })
			require.NoError(t, err)
			require.Equal(t, 1, reads)
			if enabled {
				require.Equal(t, "a", response.FeatureA)
			} else {
				require.Empty(t, response.FeatureA)
			}
		}
	}
}

func TestDraftFieldsFailuresAndPassthrough(t *testing.T) {
	i := NewDraftFieldsInterceptor(func(string) []string { t.Fatal("unexpected config lookup"); return nil }, nil, log.NewNoopLogger(), draft.Omit)
	validator := NewNamespaceValidatorInterceptor(nil, dynamicconfig.GetBoolPropertyFn(false), dynamicconfig.GetIntPropertyFn(100), nil)
	_, err := draftInvoke(i, &workflowservice.RespondActivityTaskCompletedRequest{TaskToken: []byte{255}}, validator.NamespaceValidateIntercept, func(context.Context, any) (any, error) { t.Fatal("handler ran"); return nil, nil })
	require.Error(t, err)
	for _, method := range []string{draftTestMethod, "/temporal.server.api.adminservice.v1.AdminService/Test"} {
		out, err := i.OutgoingIntercept(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, any) (any, error) { return &emptypb.Empty{}, nil })
		require.NoError(t, err)
		require.IsType(t, &emptypb.Empty{}, out)
	}
	original := errors.New("handler error")
	out, err := draftInvoke(i, nil, nil, func(context.Context, any) (any, error) { return draftMessage(), original })
	require.Same(t, original, err)
	require.NotNil(t, out)
	require.PanicsWithValue(t, "handler panic", func() {
		_, _ = draftInvoke(i, nil, nil, func(context.Context, any) (any, error) { panic("handler panic") })
	})
	i.omit = func(any, *draft.Selection) (bool, error) { return true, errors.New("sensitive payload") }
	out, err = draftInvoke(i, draftMessage(), nil, func(context.Context, any) (any, error) { t.Fatal("handler ran"); return nil, nil })
	require.Nil(t, out)
	require.Equal(t, codes.Internal, status.Code(err))
	require.NotContains(t, err.Error(), "sensitive")
}

func TestDraftFieldsOmissionBeforeValidation(t *testing.T) {
	i := NewDraftFieldsInterceptor(func(string) []string { return nil }, nil, log.NewNoopLogger(), draft.Omit)
	_, err := draftInvoke(i, draftMessage(), nil, func(_ context.Context, req any) (any, error) {
		if req.(*testfixture.Message).FeatureA == "" {
			return nil, status.Error(codes.InvalidArgument, "required field missing")
		}
		t.Fatal("disabled field reached validation")
		return nil, nil
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestDraftFieldsConfigPanic(t *testing.T) {
	for _, incoming := range []bool{false, true} {
		i := NewDraftFieldsInterceptor(func(string) []string { panic("sensitive config") }, nil, log.NewNoopLogger(), draft.Omit)
		var req any = &emptypb.Empty{}
		if incoming {
			req = draftMessage()
		}
		called := false
		out, err := draftInvoke(i, req, nil, func(context.Context, any) (any, error) {
			called = true
			return draftMessage(), nil
		})
		require.Equal(t, !incoming, called)
		require.Nil(t, out)
		require.Equal(t, codes.Internal, status.Code(err))
		require.NotContains(t, err.Error(), "sensitive")
	}
}

func TestDraftFieldsExcludedAndNonProto(t *testing.T) {
	i := NewDraftFieldsInterceptor(func(string) []string { t.Fatal("unexpected config lookup"); return nil }, nil, log.NewNoopLogger(), draft.Omit)
	for _, method := range []string{"/temporal.server.api.adminservice.v1.AdminService/Test", "/temporal.api.workflowservice.v1.WorkflowServiceExtra/Test"} {
		root := draftMessage()
		out, err := i.OutgoingIntercept(t.Context(), root, &grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, req any) (any, error) {
			return i.IncomingIntercept(ctx, req, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, any) (any, error) { return root, nil })
		})
		require.NoError(t, err)
		require.Same(t, root, out)
		require.Equal(t, "a", root.FeatureA)
	}
	out, err := draftInvoke(i, "request", nil, func(context.Context, any) (any, error) { return "response", nil })
	require.NoError(t, err)
	require.Equal(t, "response", out)
}

func draftInvokeWithMethod(
	i *DraftFieldsInterceptor,
	method string,
	req any,
	beforeIncoming grpc.UnaryServerInterceptor,
	betweenIncomingAndMethod grpc.UnaryServerInterceptor,
	handler grpc.UnaryHandler,
) (any, error) {
	info := &grpc.UnaryServerInfo{FullMethod: method}
	return i.OutgoingIntercept(context.Background(), req, info, func(ctx context.Context, req any) (any, error) {
		afterIncoming := func(ctx context.Context, req any) (any, error) {
			return i.MethodIntercept(ctx, req, info, handler)
		}
		if betweenIncomingAndMethod != nil {
			prev := afterIncoming
			afterIncoming = func(ctx context.Context, req any) (any, error) {
				return betweenIncomingAndMethod(ctx, req, info, prev)
			}
		}
		incoming := func(ctx context.Context, req any) (any, error) {
			return i.IncomingIntercept(ctx, req, info, afterIncoming)
		}
		if beforeIncoming != nil {
			return beforeIncoming(ctx, req, info, incoming)
		}
		return incoming(ctx, req)
	})
}

func TestDraftFieldsMethodDisabled(t *testing.T) {
	const draftRPC = "/temporal.api.workflowservice.v1.WorkflowService/DraftRPC"
	const feature = "secret-draft-rpc-feature"
	reads := 0
	i := NewDraftFieldsInterceptor(
		func(name string) []string {
			reads++
			require.Equal(t, "tenant", name)
			return nil
		},
		nil,
		log.NewNoopLogger(),
		draft.Omit,
		WithDraftMethods(map[string]string{draftRPC: feature}),
	)
	req := &draftUnaffectedRequest{Empty: &emptypb.Empty{}, name: "tenant"}
	out, err := draftInvokeWithMethod(i, draftRPC, req, nil, nil, func(context.Context, any) (any, error) {
		t.Fatal("disabled draft_method must not invoke handler")
		return nil, nil
	})
	require.Nil(t, out)
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.Equal(t, "unknown method "+draftRPC, status.Convert(err).Message())
	require.NotContains(t, err.Error(), feature)
	require.Equal(t, 1, reads)
}

func TestDraftFieldsMethodEnabledSharesSelection(t *testing.T) {
	const draftRPC = "/temporal.api.workflowservice.v1.WorkflowService/DraftRPC"
	reads := 0
	configured := []string{"feature-a"}
	var omitSelections []*draft.Selection
	spyOmit := func(msg any, s *draft.Selection) (bool, error) {
		omitSelections = append(omitSelections, s)
		return draft.Omit(msg, s)
	}
	i := NewDraftFieldsInterceptor(
		func(name string) []string {
			reads++
			require.Equal(t, "tenant", name)
			return configured
		},
		nil,
		log.NewNoopLogger(),
		spyOmit,
		WithDraftMethods(map[string]string{draftRPC: "feature-a"}),
	)
	req := &draftNamedRequest{Message: draftMessage(), name: "tenant"}
	response := draftMessage()
	out, err := draftInvokeWithMethod(i, draftRPC, req, nil, nil, func(_ context.Context, got any) (any, error) {
		require.Same(t, req, got)
		require.Equal(t, "a", req.FeatureA)
		require.Empty(t, req.FeatureB)
		// Mutate config after snapshot: OutgoingIntercept must reuse the same Selection.
		configured = nil
		return response, nil
	})
	require.NoError(t, err)
	require.Same(t, response, out)
	require.Equal(t, "a", response.FeatureA)
	require.Empty(t, response.FeatureB)
	require.Len(t, omitSelections, 2)
	require.Same(t, omitSelections[0], omitSelections[1])
	require.Equal(t, 1, reads)
}

func TestDraftFieldsMethodPassthrough(t *testing.T) {
	const draftRPC = "/temporal.api.workflowservice.v1.WorkflowService/DraftRPC"
	const uncoveredRPC = "/temporal.server.api.adminservice.v1.AdminService/DraftRPC"
	i := NewDraftFieldsInterceptor(
		func(string) []string {
			t.Fatal("unexpected config lookup")
			return nil
		},
		nil,
		log.NewNoopLogger(),
		draft.Omit,
		WithDraftMethods(map[string]string{
			draftRPC:     "feature-a",
			uncoveredRPC: "feature-a",
		}),
	)
	for _, method := range []string{draftTestMethod, uncoveredRPC} {
		t.Run(method, func(t *testing.T) {
			called := false
			out, err := draftInvokeWithMethod(i, method, &emptypb.Empty{}, nil, nil, func(context.Context, any) (any, error) {
				called = true
				return &emptypb.Empty{}, nil
			})
			require.NoError(t, err)
			require.True(t, called)
			require.IsType(t, &emptypb.Empty{}, out)
		})
	}
}

func TestDraftFieldsMethodNamespaceless(t *testing.T) {
	const draftRPC = "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo"
	for _, tc := range []struct {
		name    string
		enabled []string
		want    codes.Code
	}{
		{name: "disabled", enabled: nil, want: codes.Unimplemented},
		{name: "enabled", enabled: []string{"global-feature"}, want: codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			i := NewDraftFieldsInterceptor(
				func(name string) []string {
					reads++
					require.Empty(t, name)
					return tc.enabled
				},
				nil,
				log.NewNoopLogger(),
				draft.Omit,
				WithDraftMethods(map[string]string{draftRPC: "global-feature"}),
			)
			called := false
			_, err := draftInvokeWithMethod(i, draftRPC, &workflowservice.GetSystemInfoRequest{}, nil, nil, func(context.Context, any) (any, error) {
				called = true
				return &workflowservice.GetSystemInfoResponse{}, nil
			})
			require.Equal(t, tc.want, status.Code(err))
			require.Equal(t, tc.want == codes.OK, called)
			require.Equal(t, 1, reads)
		})
	}
}

func TestDraftFieldsMethodConfigPanic(t *testing.T) {
	const draftRPC = "/temporal.api.workflowservice.v1.WorkflowService/DraftRPC"
	i := NewDraftFieldsInterceptor(
		func(string) []string { panic("sensitive config secret") },
		nil,
		log.NewNoopLogger(),
		draft.Omit,
		WithDraftMethods(map[string]string{draftRPC: "feature-a"}),
	)
	out, err := draftInvokeWithMethod(i, draftRPC, &emptypb.Empty{}, nil, nil, func(context.Context, any) (any, error) {
		t.Fatal("handler must not run on panicking config loader")
		return nil, nil
	})
	require.Nil(t, out)
	require.Equal(t, codes.Internal, status.Code(err))
	require.NotContains(t, err.Error(), "sensitive")
}

func TestDraftFieldsMethodAuthBeforeGate(t *testing.T) {
	const draftRPC = "/temporal.api.workflowservice.v1.WorkflowService/DraftRPC"
	i := NewDraftFieldsInterceptor(
		func(string) []string {
			t.Fatal("MethodIntercept must not evaluate dynamic config when auth denies")
			return nil
		},
		nil,
		log.NewNoopLogger(),
		draft.Omit,
		WithDraftMethods(map[string]string{draftRPC: "feature-a"}),
	)
	denyAuth := func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
		return nil, status.Error(codes.PermissionDenied, "unauthorized")
	}
	out, err := draftInvokeWithMethod(i, draftRPC, &emptypb.Empty{}, nil, denyAuth, func(context.Context, any) (any, error) {
		t.Fatal("handler must not run when auth denies")
		return nil, nil
	})
	require.Nil(t, out)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

// draftMessageRequest mirrors generated OmitDraftFields for a draft_message
// request carrying Namespace and a secondary nested draft field.
type draftMessageRequest struct {
	*workflowservice.StartWorkflowExecutionRequest
	rootFeature      string
	secondaryFeature string
	nested           *testfixture.Message
}

func (r *draftMessageRequest) OmitDraftFields(enabled func(string) bool) {
	if r == nil {
		return
	}
	if !enabled(r.rootFeature) {
		proto.Reset(r)
		r.nested = nil
		return
	}
	if r.secondaryFeature != "" && !enabled(r.secondaryFeature) {
		r.Identity = ""
	}
	if r.nested != nil {
		r.nested.OmitDraftFields(enabled)
	}
}

func TestDraftFieldsMethodDraftMessageRequest(t *testing.T) {
	const draftRPC = "/temporal.api.workflowservice.v1.WorkflowService/DraftRPC"
	const rootFeature = "feature-a"
	const secondaryFeature = "feature-b"

	newReq := func() *draftMessageRequest {
		return &draftMessageRequest{
			StartWorkflowExecutionRequest: &workflowservice.StartWorkflowExecutionRequest{
				Namespace:  "my-ns",
				WorkflowId: "wf-1",
				Identity:   "secondary-secret",
			},
			rootFeature:      rootFeature,
			secondaryFeature: secondaryFeature,
			nested:           draftMessage(),
		}
	}

	t.Run("unauthorized caller on disabled draft_method preserves namespace and skips config", func(t *testing.T) {
		reads := 0
		i := NewDraftFieldsInterceptor(
			func(string) []string {
				reads++
				return nil
			},
			nil,
			log.NewNoopLogger(),
			draft.Omit,
			WithDraftMethods(map[string]string{draftRPC: rootFeature}),
		)
		req := newReq()
		var authNamespace string
		denyAuth := func(_ context.Context, got any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
			authNamespace = got.(NamespaceNameGetter).GetNamespace()
			return nil, status.Error(codes.PermissionDenied, "unauthorized")
		}
		out, err := draftInvokeWithMethod(i, draftRPC, req, nil, denyAuth, func(context.Context, any) (any, error) {
			t.Fatal("handler must not run when auth denies")
			return nil, nil
		})
		require.Nil(t, out)
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		require.Equal(t, "my-ns", authNamespace)
		require.Equal(t, "my-ns", req.GetNamespace())
		require.Zero(t, reads)
	})

	t.Run("authorized caller on disabled draft_method sees namespace then gets unimplemented", func(t *testing.T) {
		reads := 0
		i := NewDraftFieldsInterceptor(
			func(name string) []string {
				reads++
				require.Equal(t, "my-ns", name)
				return nil
			},
			nil,
			log.NewNoopLogger(),
			draft.Omit,
			WithDraftMethods(map[string]string{draftRPC: rootFeature}),
		)
		req := newReq()
		var authNamespace string
		allowAuth := func(ctx context.Context, got any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			authNamespace = got.(NamespaceNameGetter).GetNamespace()
			return next(ctx, got)
		}
		out, err := draftInvokeWithMethod(i, draftRPC, req, nil, allowAuth, func(context.Context, any) (any, error) {
			t.Fatal("disabled draft_method must not invoke handler")
			return nil, nil
		})
		require.Nil(t, out)
		require.Equal(t, codes.Unimplemented, status.Code(err))
		require.NotContains(t, err.Error(), rootFeature)
		require.Equal(t, "my-ns", authNamespace)
		require.Equal(t, 1, reads)
	})

	t.Run("authorized caller on enabled draft_method omits secondary disabled fields in MethodIntercept", func(t *testing.T) {
		reads := 0
		i := NewDraftFieldsInterceptor(
			func(name string) []string {
				reads++
				require.Equal(t, "my-ns", name)
				return []string{rootFeature}
			},
			nil,
			log.NewNoopLogger(),
			draft.Omit,
			WithDraftMethods(map[string]string{draftRPC: rootFeature}),
		)
		req := newReq()
		var authNamespace string
		allowAuth := func(ctx context.Context, got any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			typed := got.(*draftMessageRequest)
			authNamespace = typed.GetNamespace()
			// Request omission is deferred to MethodIntercept, so secondary fields are still intact during auth.
			require.Equal(t, "secondary-secret", typed.GetIdentity())
			require.Equal(t, "b", typed.nested.FeatureB)
			return next(ctx, got)
		}
		handlerCalled := false
		response := draftMessage()
		out, err := draftInvokeWithMethod(i, draftRPC, req, nil, allowAuth, func(_ context.Context, got any) (any, error) {
			handlerCalled = true
			typed := got.(*draftMessageRequest)
			require.Same(t, req, typed)
			require.Equal(t, "my-ns", typed.GetNamespace())
			require.Equal(t, "wf-1", typed.GetWorkflowId())
			require.Empty(t, typed.GetIdentity())
			require.Equal(t, "stable", typed.nested.Stable)
			require.Equal(t, "a", typed.nested.FeatureA)
			require.Empty(t, typed.nested.FeatureB)
			return response, nil
		})
		require.NoError(t, err)
		require.True(t, handlerCalled)
		require.Same(t, response, out)
		require.Equal(t, "my-ns", authNamespace)
		require.Equal(t, "a", response.FeatureA)
		require.Empty(t, response.FeatureB)
		require.Equal(t, 1, reads)
	})
}
