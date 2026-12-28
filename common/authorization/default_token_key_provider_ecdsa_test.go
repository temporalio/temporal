package authorization

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-jose/go-jose/v4"
	"github.com/golang-jwt/jwt/v4"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
)

func TestDefaultTokenKeyProviderECDSA(t *testing.T) {
	t.Parallel()

	newKey := func(curve elliptic.Curve) *ecdsa.PrivateKey {
		key, err := ecdsa.GenerateKey(curve, rand.Reader)
		require.NoError(t, err)
		return key
	}
	p256, p384, p521 := newKey(elliptic.P256()), newKey(elliptic.P384()), newKey(elliptic.P521())

	jwks, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{
		{Key: &p256.PublicKey, KeyID: "p256", Algorithm: "ES256", Use: "sig"},
		{Key: &p384.PublicKey, KeyID: "p384", Algorithm: "ES384", Use: "sig"},
		{Key: &p521.PublicKey, KeyID: "p521", Algorithm: "ES512", Use: "sig"},
	}})
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "jwks.json")
	require.NoError(t, os.WriteFile(path, jwks, 0600))

	cfg := &config.Authorization{JWTKeyProvider: config.JWTKeyProvider{KeySourceURIs: []string{"file://" + path}}}
	provider := NewDefaultTokenKeyProvider(cfg, log.NewNoopLogger())
	t.Cleanup(provider.Close)
	mapper := NewDefaultJWTClaimMapper(provider, cfg, log.NewNoopLogger())

	for _, tc := range []struct {
		name       string
		method     jwt.SigningMethod
		signingKey *ecdsa.PrivateKey
		keyID      string
		wantError  string
	}{
		{name: "ES256", method: jwt.SigningMethodES256, signingKey: p256, keyID: "p256"},
		{name: "ES384", method: jwt.SigningMethodES384, signingKey: p384, keyID: "p384"},
		{name: "ES384 signed by another key", method: jwt.SigningMethodES384, signingKey: newKey(elliptic.P384()), keyID: "p384", wantError: "verification error"},
		{name: "ES384 with a P-256 key ID", method: jwt.SigningMethodES384, signingKey: p384, keyID: "p256", wantError: "verification error"},
		{name: "ES384 with an unknown key ID", method: jwt.SigningMethodES384, signingKey: p384, keyID: "unknown", wantError: "ECDSA key not found"},
		{name: "ES512 is not supported", method: jwt.SigningMethodES512, signingKey: p521, keyID: "p521", wantError: "signing method ES512 is invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			token := jwt.NewWithClaims(tc.method, jwt.MapClaims{
				"sub":         "user",
				"permissions": []string{"default:write"},
			})
			token.Header["kid"] = tc.keyID
			signed, err := token.SignedString(tc.signingKey)
			require.NoError(t, err)

			claims, err := mapper.GetClaims(&AuthInfo{AuthToken: "Bearer " + signed})
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, map[string]Role{"default": RoleWriter}, claims.Namespaces)
		})
	}
}
