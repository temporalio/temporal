package localfile

import (
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/tokensign"
	"go.uber.org/fx"
)

// Module provides the OSS [tokensign.KeyProvider] from a [Config]. It belongs in the server's
// top-level graph, so a process loads and rereads the key file once for all its services.
var Module = fx.Options(
	fx.Provide(KeyProviderProvider),
)

type providerParams struct {
	fx.In

	Config    Config `optional:"true"`
	Logger    log.Logger
	Lifecycle fx.Lifecycle
}

// KeyProviderProvider loads the key file, failing startup if it is configured but cannot be
// loaded. With no key file configured it provides a nil provider, and nothing is signed.
//
// Running without a key file is logged at Info, not Warn: signing is off by default, so
// nothing is less protected than before. The warning that matters comes from the Signer,
// which logs an error and counts tokensign_signing_key_missing once a token kind is moved to a
// mode that needs keys.
func KeyProviderProvider(p providerParams) (tokensign.KeyProvider, error) {
	if p.Config.KeyFile == "" {
		p.Logger.Info("No token signing key file configured; tokens the server hands out are not signed.")
		return nil, nil
	}
	provider, err := New(p.Config, p.Logger)
	if err != nil {
		return nil, err
	}
	p.Lifecycle.Append(fx.StartStopHook(provider.Start, provider.Stop))
	return provider, nil
}
