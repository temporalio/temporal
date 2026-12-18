package failpointservice

import (
	"context"
	"strings"

	"go.temporal.io/server/common/api"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	xfailpointservice "go.temporal.io/testx/failpoint/failpointservice"
	"go.uber.org/fx"
	"google.golang.org/grpc"
)

// Module registers the failpoint service on a server with a failpoint registry.
var Module = fx.Invoke(func(p struct {
	fx.In
	Server    *grpc.Server
	Registry  *failpoint.Registry
	Lifecycle fx.Lifecycle
	Service   *Service `optional:"true"`
}) {
	service := p.Service
	if service == nil && p.Registry != nil {
		service = xfailpointservice.New(p.Registry, xfailpointservice.WithDimensions(failpointscope.RuleDimensions))
		p.Lifecycle.Append(fx.StopHook(service.Close))
	}
	service.RegisterOn(p.Server)
})

// InternodeModule also authorizes failpoint RPCs on servers that lack an authorization interceptor.
var InternodeModule = fx.Options(Module, fx.Decorate(authorizeInternodeControl))

// ProcessModule provides one failpoint service for the server process and closes it before service drain
// when installed after the server's lifecycle hook.
// The service uses the same scope dimensions and rules as dynamic config.
var ProcessModule = fx.Options(
	fx.Provide(func(registry *failpoint.Registry, rules *failpoint.RuleController) *Service {
		return xfailpointservice.New(registry,
			xfailpointservice.WithDimensions(failpointscope.RuleDimensions),
			xfailpointservice.WithRuleController(rules))
	}),
	fx.Invoke(func(lc fx.Lifecycle, service *Service) {
		if service != nil {
			lc.Append(fx.StopHook(service.Close))
		}
	}),
)

// Service serves remote failpoint control on the gRPC listeners of the process.
type Service = xfailpointservice.Service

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
