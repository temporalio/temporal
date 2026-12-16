package authorization

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/testx/await"
)

const httpTestWait = 2 * time.Second

func newTestJWKS(t *testing.T) []byte {
	t.Helper()
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	body, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{
		{Key: &privateKey.PublicKey, KeyID: "key-1", Algorithm: "RS256", Use: "sig"},
	}})
	require.NoError(t, err)
	return body
}

func newTestKeyProviderConfig(uri string, refresh time.Duration) *config.Authorization {
	return &config.Authorization{JWTKeyProvider: config.JWTKeyProvider{
		KeySourceURIs:   []string{uri},
		RefreshInterval: refresh,
	}}
}

// FetchTimeout from the config bounds each request; when it is not set the default applies.
func TestKeyProvider_FetchTimeoutFromConfig(t *testing.T) {
	cfg := newTestKeyProviderConfig("", 0)
	cfg.JWTKeyProvider.FetchTimeout = 5 * time.Second
	provider := NewDefaultTokenKeyProvider(cfg, log.NewNoopLogger())
	t.Cleanup(provider.Close)
	require.Equal(t, 5*time.Second, provider.httpClient.Timeout)

	provider = NewDefaultTokenKeyProvider(newTestKeyProviderConfig("", 0), log.NewNoopLogger())
	t.Cleanup(provider.Close)
	require.Equal(t, defaultKeyFetchTimeout, provider.httpClient.Timeout)
}

// Close must not wait for a stuck refresh request: the refresh goroutine can only receive on the
// stop channel after the request returns, so Close cancels the request first.
func TestKeyProvider_CloseDoesNotBlockOnInFlightRefresh(t *testing.T) {
	release := make(chan struct{})
	var requests atomic.Int32
	body := newTestJWKS(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			_, _ = w.Write(body) // the initial load succeeds
			return
		}
		<-release // later refresh requests never answer
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })

	provider := NewDefaultTokenKeyProvider(newTestKeyProviderConfig(server.URL, 50*time.Millisecond), log.NewNoopLogger())
	await.RequireTrue(t, func() bool { return requests.Load() >= 2 },
		await.Timeout(httpTestWait), await.Messagef("refresh request should have been issued"))

	closed := make(chan struct{})
	go func() {
		provider.Close()
		close(closed)
	}()

	select {
	case <-closed:
	case <-time.After(httpTestWait):
		t.Fatalf("Close() still blocked %v after a refresh request got stuck", httpTestWait)
	}
}

// A non-200 response is rejected and the keys loaded earlier are kept. Without the status check, a
// JSON error body decodes into an empty key set that replaces the working keys.
func TestKeyProvider_ErrorStatusKeepsExistingKeys(t *testing.T) {
	testCases := []struct {
		name   string
		status int
		body   string
	}{
		{name: "503 with JSON body", status: http.StatusServiceUnavailable, body: `{"message":"Service Unavailable"}`},
		{name: "404 with JSON body", status: http.StatusNotFound, body: `{"error":"not found"}`},
		{name: "500 with empty body", status: http.StatusInternalServerError},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var fail atomic.Bool
			body := newTestJWKS(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if fail.Load() {
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(tc.body))
					return
				}
				_, _ = w.Write(body)
			}))
			t.Cleanup(server.Close)

			provider := NewDefaultTokenKeyProvider(newTestKeyProviderConfig(server.URL, 0), log.NewNoopLogger())
			t.Cleanup(provider.Close)
			key, err := provider.RsaKey("RS256", "key-1")
			require.NoError(t, err)

			fail.Store(true)
			err = provider.updateKeys()
			require.EqualError(t, err, fmt.Sprintf("unexpected HTTP status %d from %s", tc.status, server.URL))

			keyAfterRefresh, err := provider.RsaKey("RS256", "key-1")
			require.NoError(t, err)
			require.Same(t, key, keyAfterRefresh)
		})
	}
}

func TestKeyProvider_LoadsKeysOverHTTP(t *testing.T) {
	body := newTestJWKS(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)

	provider := NewDefaultTokenKeyProvider(newTestKeyProviderConfig(server.URL, 0), log.NewNoopLogger())
	t.Cleanup(provider.Close)

	_, err := provider.RsaKey("RS256", "key-1")
	require.NoError(t, err)
}
