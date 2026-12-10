//go:build test_dep

package failpointservice

import (
	"context"
	"strings"

	"go.temporal.io/server/api/failpointservice/v1"
	"go.temporal.io/server/common/api"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
	"google.golang.org/grpc"
)

// Module registers the failpoint service on a test server with a failpoint registry.
var Module = fx.Invoke(register)

// InternodeModule also authorizes failpoint RPCs on servers that lack an authorization interceptor.
var InternodeModule = fx.Options(Module, fx.Decorate(authorizeInternodeControl))

func register(server *grpc.Server, registry *failpoint.Registry, logger log.Logger) {
	if registry != nil {
		failpointservice.RegisterFailpointServiceServer(server, newHandler(registry, logger))
	}
}

func authorizeInternodeControl(
	options []grpc.ServerOption,
	registry *failpoint.Registry,
	cfg *config.Config,
	dc *dynamicconfig.Collection,
	authorizer authorization.Authorizer,
	logger log.Logger,
	metricsHandler metrics.Handler,
) []grpc.ServerOption {
	if registry == nil {
		return options
	}
	auth := authorization.NewInterceptor(
		authorization.NewInternalClaimMapper(),
		authorizer,
		metricsHandler,
		logger,
		nil,
		nil,
		cfg.Global.Authorization.AuthHeaderName,
		cfg.Global.Authorization.AuthExtraHeaderName,
		dynamicconfig.ExposeAuthorizerErrors.Get(dc),
		dynamicconfig.EnableCrossNamespaceCommands.Get(dc),
		dynamicconfig.EnablePrincipalHeader.Get(dc),
		nil,
	)
	return append(options, grpc.ChainUnaryInterceptor(func(
		ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler,
	) (any, error) {
		if strings.HasPrefix(info.FullMethod, api.FailpointServicePrefix) {
			return auth.Intercept(ctx, req, info, handler)
		}
		return handler(ctx, req)
	}))
}
