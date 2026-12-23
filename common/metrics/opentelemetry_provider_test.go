package metrics

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/tests/testutils"
	"go.temporal.io/testx/freeport"
)

func TestPrometheusScrape(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		scheme   string
		path     string
		startTLS bool
	}{
		{name: "default HTTP", scheme: "http", path: "/metrics"},
		{name: "opt-in HTTPS", scheme: "https", path: "/custom/metrics", startTLS: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := &PrometheusConfig{
				Framework:     FrameworkOpentelemetry,
				ListenAddress: fmt.Sprintf("127.0.0.1:%d", freeport.MustGetFreePort()),
			}
			client := &http.Client{Timeout: time.Second}
			if tc.startTLS {
				chain, err := testutils.GenerateTestChain(t.TempDir(), "localhost")
				require.NoError(t, err)
				cfg.TLS = &PrometheusTLSConfig{CertFile: chain.CertPubFile, KeyFile: chain.CertKeyFile}
				cfg.HandlerPath = tc.path

				ca, err := os.ReadFile(chain.CaPubFile)
				require.NoError(t, err)
				roots := x509.NewCertPool()
				require.True(t, roots.AppendCertsFromPEM(ca))
				client.Transport = &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}
				t.Cleanup(client.CloseIdleConnections)
			}
			logger := log.NewTestLogger()
			handler, err := MetricsHandlerFromConfig(logger, &Config{Prometheus: cfg})
			require.NoError(t, err)
			t.Cleanup(func() { handler.Stop(logger) })
			handler.Counter("prometheus_scrape_counter").Record(3)

			url := tc.scheme + "://" + cfg.ListenAddress + tc.path
			await.Require(t.Context(), t, func(t *await.T) {
				req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
				require.NoError(t, err)
				resp, err := client.Do(req)
				require.NoError(t, err)
				defer func() { _ = resp.Body.Close() }()
				require.Equal(t, http.StatusOK, resp.StatusCode)
				body, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.Regexp(t, `(?m)^prometheus_scrape_counter_total(?:\{[^}\n]*\})? 3$`, string(body))
			}, await.Timeout(5*time.Second), await.PollFixed(20*time.Millisecond))
		})
	}
}

func TestPrometheusTLSConfigErrors(t *testing.T) {
	t.Parallel()

	missingFile := filepath.Join(t.TempDir(), "missing.pem")
	for _, tc := range []struct {
		name, framework, listenAddress, certFile, keyFile, wantErr string
		statsd                                                     *StatsdConfig
	}{
		{name: "default framework", certFile: missingFile, keyFile: missingFile, wantErr: "requires the OpenTelemetry framework"},
		{name: "tally framework", framework: FrameworkTally, certFile: missingFile, keyFile: missingFile, wantErr: "requires the OpenTelemetry framework"},
		{name: "statsd takes precedence", framework: FrameworkOpentelemetry, statsd: &StatsdConfig{Framework: FrameworkOpentelemetry}, wantErr: "cannot be used when OpenTelemetry StatsD is selected"},
		{name: "omitted address", framework: FrameworkOpentelemetry, certFile: missingFile, keyFile: missingFile, wantErr: "requires a listenAddress"},
		{name: "omitted key", framework: FrameworkOpentelemetry, listenAddress: "127.0.0.1:0", certFile: missingFile, wantErr: "requires both certFile and keyFile"},
		{name: "unreadable certificate", framework: FrameworkOpentelemetry, listenAddress: "127.0.0.1:0", certFile: missingFile, keyFile: missingFile, wantErr: "load Prometheus TLS certificate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			handler, err := MetricsHandlerFromConfig(log.NewTestLogger(), &Config{
				Statsd: tc.statsd,
				Prometheus: &PrometheusConfig{
					Framework:     tc.framework,
					ListenAddress: tc.listenAddress,
					TLS:           &PrometheusTLSConfig{CertFile: tc.certFile, KeyFile: tc.keyFile},
				},
			})
			require.ErrorContains(t, err, tc.wantErr)
			require.Nil(t, handler)
		})
	}
}
