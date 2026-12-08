package temporal_test

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/testing/freeport"
	"go.temporal.io/server/temporal"
	"go.temporal.io/server/tests/testutils"
)

func TestInternalFrontendHTTPS(t *testing.T) {
	// Not parallel: this branch's setTestPorts assigns fixed service ports.
	frontendTLS, frontendClient := testServerTLSProfile(t)
	internodeTLS, internodeClient := testServerTLSProfile(t)
	cfg := loadConfig(t)
	cfg.Global.TLS.Frontend = frontendTLS
	cfg.Global.TLS.Internode = internodeTLS
	rpc := startInternalFrontendTestServer(t, cfg)

	httpClient := &http.Client{
		Transport: &http.Transport{TLSClientConfig: internodeClient.Clone()},
		Timeout:   5 * time.Second,
	}
	t.Cleanup(httpClient.CloseIdleConnections)
	url := fmt.Sprintf("https://127.0.0.1:%d/api/v1/namespaces", rpc.HTTPPort)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	require.NoError(t, err)
	response, err := httpClient.Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Equal(t, internodeClient.Certificates[0].Certificate[0], response.TLS.PeerCertificates[0].Raw)

	for _, tc := range []struct {
		name        string
		certificate tls.Certificate
		wantAlert   string
	}{
		{name: "missing client certificate", wantAlert: "remote error: tls: certificate required"},
		{
			name:        "frontend CA client certificate",
			certificate: frontendClient.Certificates[0],
			wantAlert:   "remote error: tls: unknown certificate authority",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			clientTLS := internodeClient.Clone()
			clientTLS.MinVersion = tls.VersionTLS13
			// Bypass automatic certificate selection so the frontend certificate is sent.
			clientTLS.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
				return &tc.certificate, nil
			}
			httpClient := &http.Client{
				Transport: &http.Transport{TLSClientConfig: clientTLS},
				Timeout:   5 * time.Second,
			}
			t.Cleanup(httpClient.CloseIdleConnections)
			response, err := httpClient.Do(request.Clone(t.Context()))
			if response != nil {
				_ = response.Body.Close()
			}
			require.ErrorContains(t, err, tc.wantAlert)
		})
	}
}

func startInternalFrontendTestServer(t *testing.T, cfg *config.Config) config.RPC {
	t.Helper()
	internalFrontend := string(primitives.InternalFrontendService)
	rpc := config.RPC{
		BindOnLocalHost: true,
		GRPCPort:        freeport.MustGetFreePort(),
		MembershipPort:  freeport.MustGetFreePort(),
		HTTPPort:        freeport.MustGetFreePort(),
	}
	cfg.Services[internalFrontend] = config.Service{RPC: rpc}
	server, err := temporal.NewServer(
		temporal.WithConfig(cfg),
		temporal.ForServices(slices.Concat(temporal.DefaultServices, []string{internalFrontend})),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, server.Stop()) })
	require.NoError(t, server.Start())
	return rpc
}

func testServerTLSProfile(t *testing.T) (config.GroupTLS, *tls.Config) {
	t.Helper()
	const serverName = "localhost"
	chain, err := testutils.GenerateTestChain(t.TempDir(), serverName)
	require.NoError(t, err)
	cert, err := tls.LoadX509KeyPair(chain.CertPubFile, chain.CertKeyFile)
	require.NoError(t, err)
	ca, err := os.ReadFile(chain.CaPubFile)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(ca))
	return config.GroupTLS{
		Server: config.ServerTLS{
			CertFile: chain.CertPubFile, KeyFile: chain.CertKeyFile,
			RequireClientAuth: true, ClientCAFiles: []string{chain.CaPubFile},
		},
		Client: config.ClientTLS{ServerName: serverName, RootCAFiles: []string{chain.CaPubFile}},
	}, &tls.Config{ServerName: serverName, RootCAs: roots, Certificates: []tls.Certificate{cert}}
}
