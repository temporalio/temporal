package failpointservice

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/testx/failpoint"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.uber.org/fx"
	"google.golang.org/grpc"
)

var controlServiceNames = []primitives.ServiceName{
	primitives.FrontendService,
	primitives.InternalFrontendService,
	primitives.HistoryService,
	primitives.MatchingService,
}

func TestRegistrationWithoutRegistry(t *testing.T) {
	t.Parallel()

	for _, service := range controlServiceNames {
		t.Run(string(service), func(t *testing.T) {
			t.Parallel()
			server := newRegistrationTestServer(t, service, nil, nil, authorization.NewDefaultAuthorizer())
			require.NotContains(t, server.GetServiceInfo(), failpointservicev1.FailpointService_ServiceDesc.ServiceName)
		})
	}
}

func newRegistrationTestServer(
	t *testing.T,
	service primitives.ServiceName,
	registry *failpoint.Registry,
	controlService *Service,
	authorizer authorization.Authorizer,
	interceptors ...grpc.UnaryServerInterceptor,
) *grpc.Server {
	t.Helper()
	logger := log.NewNoopLogger()
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{}, logger)
	serviceErrors := interceptor.NewServiceErrorInterceptor(
		dynamicconfig.MaxServiceErrorMessageLength.Get(dc), metrics.NoopMetricsHandler, logger,
	)
	interceptors = append([]grpc.UnaryServerInterceptor{serviceErrors.Intercept}, interceptors...)
	module := Module
	switch service {
	case primitives.HistoryService, primitives.MatchingService:
		module = InternodeModule
	default:
		auth := authorization.NewInterceptor(
			authorization.NewInternalClaimMapper(), authorizer, metrics.NoopMetricsHandler,
			logger, nil, nil, "", "", nil, func() bool { return false }, nil, nil,
		)
		interceptors = append(interceptors, auth.Intercept)
	}
	if faults := grpcfaults.UnaryServerInterceptor(registry, nil); faults != nil {
		interceptors = append(interceptors, faults)
	}
	var server *grpc.Server
	require.NoError(t, fx.New(
		fx.NopLogger,
		fx.Supply(
			&config.Config{},
			dc,
			[]grpc.ServerOption{grpc.ChainUnaryInterceptor(interceptors...)},
		),
		fx.Provide(
			func() *failpoint.Registry { return registry },
			func() *Service { return controlService },
			func() authorization.Authorizer { return authorizer },
			func() log.Logger { return logger },
			func() metrics.Handler { return metrics.NoopMetricsHandler },
			func(options []grpc.ServerOption) *grpc.Server { return grpc.NewServer(options...) },
		),
		module,
		fx.Populate(&server),
	).Err())
	t.Cleanup(server.Stop)
	return server
}
