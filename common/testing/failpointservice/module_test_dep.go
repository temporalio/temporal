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
	"go.temporal.io/server/common/testing/failpointrules"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
	"google.golang.org/grpc"
)

// Module registers the failpoint service on a test server with a failpoint registry.
var Module = fx.Invoke(register)

// InternodeModule also authorizes failpoint RPCs on servers that lack an authorization interceptor.
var InternodeModule = fx.Options(Module, fx.Decorate(authorizeInternodeControl))

// ProcessModule provides one controller for the server process and closes it before service drain
// when installed after the server's lifecycle hook.
var ProcessModule = fx.Options(
	fx.Provide(func(registry *failpoint.Registry, rules *failpointrules.Controller) *Controller {
		return newController(registry, rules)
	}),
	fx.Invoke(func(lc fx.Lifecycle, controller *Controller) {
		if controller != nil {
			lc.Append(fx.StopHook(controller.close))
		}
	}),
)

type registerParams struct {
	fx.In
	Server     *grpc.Server
	Registry   *failpoint.Registry
	Lifecycle  fx.Lifecycle
	Controller *Controller `optional:"true"`
}

func register(p registerParams) {
	controller := p.Controller
	if controller == nil && p.Registry != nil {
		controller = newController(p.Registry, nil)
		p.Lifecycle.Append(fx.StopHook(controller.close))
	}
	if controller != nil {
		failpointservice.RegisterFailpointServiceServer(p.Server, controller)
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
