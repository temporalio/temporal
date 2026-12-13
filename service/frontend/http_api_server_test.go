package frontend

import (
	"crypto/tls"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/rpc/encryption"
)

func TestHTTPServerTLSConfig(t *testing.T) {
	t.Parallel()

	frontendTLS := &tls.Config{MinVersion: tls.VersionTLS12}
	internodeTLS := &tls.Config{MinVersion: tls.VersionTLS12, ClientAuth: tls.RequireAndVerifyClientCert}
	provider := &encryption.FixedTLSConfigProvider{
		FrontendServerConfig:  frontendTLS,
		InternodeServerConfig: internodeTLS,
	}

	for _, tt := range []struct {
		name        string
		serviceName primitives.ServiceName
		provider    encryption.TLSConfigProvider
		want        *tls.Config
	}{
		{"public frontend", primitives.FrontendService, provider, frontendTLS},
		{"internal frontend", primitives.InternalFrontendService, provider, internodeTLS},
		{"internode TLS only", primitives.InternalFrontendService, &encryption.FixedTLSConfigProvider{InternodeServerConfig: internodeTLS}, internodeTLS},
		{"frontend TLS only", primitives.InternalFrontendService, &encryption.FixedTLSConfigProvider{FrontendServerConfig: frontendTLS}, nil},
		{"TLS disabled", primitives.InternalFrontendService, &encryption.FixedTLSConfigProvider{}, nil},
		{"no provider", primitives.InternalFrontendService, nil, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := httpServerTLSConfig(tt.serviceName, tt.provider)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestHTTPServerTLSConfigInternodeLoadError(t *testing.T) {
	t.Parallel()

	loadErr := errors.New("failed to load internode TLS")
	provider := &failingInternodeTLSProvider{
		FixedTLSConfigProvider: encryption.FixedTLSConfigProvider{
			FrontendServerConfig: &tls.Config{MinVersion: tls.VersionTLS12},
		},
		err: loadErr,
	}
	got, err := httpServerTLSConfig(primitives.InternalFrontendService, provider)
	require.ErrorIs(t, err, loadErr)
	require.Nil(t, got)
}

type failingInternodeTLSProvider struct {
	encryption.FixedTLSConfigProvider
	err error
}

func (p *failingInternodeTLSProvider) GetInternodeServerConfig() (*tls.Config, error) {
	return nil, p.err
}
