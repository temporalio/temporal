package frontend

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/draft"
	"go.temporal.io/server/common/draft/testfixture"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/common/testing/protorequire"
	"go.uber.org/fx"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestDraftFieldsHTTPBoundary(t *testing.T) {
	for _, early := range []bool{false, true} {
		handlerCalls := 0
		dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{
			dynamicconfig.FrontendEnabledDraftFeatureAPIs.Key(): []string{"feature-b"},
		}, log.NewNoopLogger())
		source := draftBoundaryResponse("preview")
		var roots []any
		var selections []*draft.Selection
		spy := func(root any, selection *draft.Selection) (bool, error) {
			roots = append(roots, root)
			selections = append(selections, selection)
			require.True(t, selection.Enabled("feature-b"))
			require.False(t, selection.Enabled(draftExampleFeature))
			return draft.Omit(root, selection)
		}
		custom := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			protorequire.ProtoEqual(t, &workflowservice.DescribeNamespaceRequest{Namespace: "namespace"}, req.(*workflowservice.DescribeNamespaceRequest))
			if early {
				return source, nil
			}
			return handler(ctx, req)
		}
		registry := namespace.NewMockRegistry(gomock.NewController(t))
		registry.EXPECT().GetNamespace(namespace.Name("namespace")).Return(namespace.NewLocalNamespaceForTest(
			&persistencespb.NamespaceInfo{Name: "namespace", State: enumspb.NAMESPACE_STATE_REGISTERED}, nil, "local",
		), nil).AnyTimes()
		options := draftBoundaryOptions(t, dc, registry, custom, fx.Decorate(
			func(cfg *Config, registry namespace.Registry, logger log.Logger) *interceptor.DraftFieldsInterceptor {
				return interceptor.NewDraftFieldsInterceptor(cfg.EnabledDraftFeatureAPIs, registry, logger, spy)
			},
		))
		svc := &draftHTTPService{response: source, calls: &handlerCalls}
		conn := newInlineClientConn(map[string]any{"temporal.api.workflowservice.v1.WorkflowService": svc}, options.UnaryInterceptors, metrics.NoopMetricsHandler, registry)
		req := &workflowservice.DescribeNamespaceRequest{Namespace: "namespace", PreviewNote: "preview"}
		reply := &testfixture.Parent{}
		err := conn.Invoke(metadata.NewOutgoingContext(t.Context(), metadata.MD{}), workflowservice.WorkflowService_DescribeNamespace_FullMethodName, req, reply)
		require.NoError(t, err)
		require.Len(t, roots, 2)
		require.Same(t, req, roots[0])
		require.NotSame(t, source, roots[1])
		require.Same(t, selections[0], selections[1])
		protorequire.ProtoEqual(t, draftBoundaryResponse("preview"), source)
		protorequire.ProtoEqual(t, draftBoundaryResponse(""), reply)
		_, marshaler := newTemporalProtoMarshaler("", false)
		encoded, err := marshaler.Marshal(reply)
		require.NoError(t, err)
		require.JSONEq(t, `{"message":{"stable":"kept"}}`, string(encoded))
		if early {
			require.Zero(t, handlerCalls)
		} else {
			require.Equal(t, 1, handlerCalls)
		}
	}
}

type draftHTTPService struct {
	response *testfixture.Parent
	calls    *int
}

func (s *draftHTTPService) DescribeNamespace(context.Context, *workflowservice.DescribeNamespaceRequest) (*testfixture.Parent, error) {
	*s.calls++
	return s.response, nil
}
