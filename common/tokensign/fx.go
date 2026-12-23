package tokensign

import (
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.uber.org/fx"
)

// Module provides a [Signer] to a service. The [KeyProvider] comes from the server's key source
// (for example the localfile package's Module); without one, nothing is signed.
var Module = fx.Options(
	fx.Provide(SignerProvider),
)

type signerParams struct {
	fx.In

	Keys              KeyProvider `optional:"true"`
	NamespaceRegistry namespace.Registry
	Collection        *dynamicconfig.Collection
	TimeSource        clock.TimeSource
	MetricsHandler    metrics.Handler
	Logger            log.Logger
}

// SignerProvider builds the default [Signer] from the service's dependencies.
func SignerProvider(p signerParams) Signer {
	return NewSigner(
		p.Keys,
		p.NamespaceRegistry,
		ModeSetting.Get(p.Collection),
		p.TimeSource,
		p.MetricsHandler,
		p.Logger,
	)
}
