package tokensigntest

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/tokensign"
)

const (
	// SuiteKind is the token kind the provider suite looks keys up with.
	SuiteKind tokensign.Kind = "tokensigntest"
	// SuiteNamespaceID is the namespace ID the provider suite looks keys up with. A provider that
	// scopes keys by namespace must make the suite's keys available for it.
	SuiteNamespaceID = "tokensigntest-namespace-id"
)

// KeySpec describes one key the provider suite asks a [ProviderFactory] to hold.
type KeySpec struct {
	ID     string
	Secret []byte
	State  tokensign.KeyState
}

// ProviderFactory returns a provider holding exactly the given HMAC-SHA256 keys for
// [SuiteKind] and [SuiteNamespaceID].
type ProviderFactory func(t *testing.T, keys []KeySpec) tokensign.KeyProvider

// hmacVector is RFC 4231 test case 6: a key longer than the hash's block size.
var hmacVector = struct {
	secret []byte
	msg    []byte
	mac    string
}{
	secret: bytes.Repeat([]byte{0xaa}, 131),
	msg:    []byte("Test Using Larger Than Block-Size Key - Hash Key First"),
	mac:    "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54",
}

// RunProviderSuite checks that a [tokensign.KeyProvider] follows the interface's contract:
// known-answer signatures, one active key, verify-only and revoked keys, and the errors for
// unknown keys. Every provider, in OSS or Cloud, must pass it.
func RunProviderSuite(t *testing.T, newProvider ProviderFactory) {
	other := func(t *testing.T) KeySpec {
		return KeySpec{ID: RandomKeyID(t), Secret: RandomSecret(t), State: tokensign.KeyStateVerifyOnly}
	}

	t.Run("KnownAnswer", func(t *testing.T) {
		p := newProvider(t, []KeySpec{{ID: "kat", Secret: hmacVector.secret, State: tokensign.KeyStateActive}})
		key, err := p.SigningKey(t.Context(), SuiteKind, SuiteNamespaceID)
		require.NoError(t, err)
		require.Equal(t, "kat", key.ID())
		require.Equal(t, tokensign.AlgorithmHMACSHA256, key.Algorithm())
		sig, err := key.Sign(hmacVector.msg)
		require.NoError(t, err)
		require.Equal(t, hmacVector.mac, hex.EncodeToString(sig))

		vk, err := p.VerifyingKey(t.Context(), SuiteKind, SuiteNamespaceID, "kat")
		require.NoError(t, err)
		require.NoError(t, vk.Verify(hmacVector.msg, sig))
		sig[0] ^= 1
		require.Error(t, vk.Verify(hmacVector.msg, sig))
	})

	t.Run("SignsWithActiveKeyOnly", func(t *testing.T) {
		active := KeySpec{ID: RandomKeyID(t), Secret: RandomSecret(t), State: tokensign.KeyStateActive}
		p := newProvider(t, []KeySpec{other(t), active, other(t)})
		key, err := p.SigningKey(t.Context(), SuiteKind, SuiteNamespaceID)
		require.NoError(t, err)
		require.Equal(t, active.ID, key.ID())
	})

	t.Run("VerifyOnlyKeyVerifies", func(t *testing.T) {
		old := other(t)
		p := newProvider(t, []KeySpec{old, {ID: RandomKeyID(t), Secret: RandomSecret(t), State: tokensign.KeyStateActive}})
		signer, err := tokensign.NewHMACKey(old.ID, old.Secret)
		require.NoError(t, err)
		sig, err := signer.Sign([]byte("msg"))
		require.NoError(t, err)

		vk, err := p.VerifyingKey(t.Context(), SuiteKind, SuiteNamespaceID, old.ID)
		require.NoError(t, err)
		require.NoError(t, vk.Verify([]byte("msg"), sig))
	})

	t.Run("NoActiveKey", func(t *testing.T) {
		p := newProvider(t, []KeySpec{other(t)})
		_, err := p.SigningKey(t.Context(), SuiteKind, SuiteNamespaceID)
		require.ErrorIs(t, err, tokensign.ErrUnknownKey)
	})

	t.Run("RevokedKey", func(t *testing.T) {
		revoked := KeySpec{ID: RandomKeyID(t), Secret: RandomSecret(t), State: tokensign.KeyStateRevoked}
		p := newProvider(t, []KeySpec{revoked})
		_, err := p.VerifyingKey(t.Context(), SuiteKind, SuiteNamespaceID, revoked.ID)
		require.ErrorIs(t, err, tokensign.ErrKeyRevoked)
		_, err = p.SigningKey(t.Context(), SuiteKind, SuiteNamespaceID)
		require.ErrorIs(t, err, tokensign.ErrUnknownKey)
	})

	t.Run("UnknownKey", func(t *testing.T) {
		p := newProvider(t, []KeySpec{{ID: RandomKeyID(t), Secret: RandomSecret(t), State: tokensign.KeyStateActive}})
		_, err := p.VerifyingKey(t.Context(), SuiteKind, SuiteNamespaceID, "no-such-key")
		require.ErrorIs(t, err, tokensign.ErrUnknownKey)
	})
}
