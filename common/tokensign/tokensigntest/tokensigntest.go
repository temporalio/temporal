// Package tokensigntest provides test helpers for code that signs or verifies tokens with
// tokensign, and the provider test suite every [tokensign.KeyProvider] must pass.
package tokensigntest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/tokensign"
)

// Keys is an in-memory [tokensign.KeyProvider] whose keys a test can add and change. It ignores
// kind and namespace, like a single shared keyring.
type Keys struct {
	mu      sync.Mutex
	entries []tokensign.KeyringEntry
	keyring *tokensign.Keyring
}

var _ tokensign.KeyProvider = (*Keys)(nil)

// NewKeys returns a provider holding one active key, whose ID it also returns.
func NewKeys(t testing.TB) (*Keys, string) {
	t.Helper()
	k := &Keys{}
	id := k.AddKey(t, tokensign.KeyStateActive)
	return k, id
}

// AddKey adds a key with a random ID and secret in the given state, and returns its ID.
func (k *Keys) AddKey(t testing.TB, state tokensign.KeyState) string {
	t.Helper()
	id := RandomKeyID(t)
	k.AddHMACKey(t, id, RandomSecret(t), state)
	return id
}

// AddHMACKey adds an HMAC key with the given ID and secret.
func (k *Keys) AddHMACKey(t testing.TB, id string, secret []byte, state tokensign.KeyState) {
	t.Helper()
	key, err := tokensign.NewHMACKey(id, secret)
	require.NoError(t, err)
	k.mu.Lock()
	defer k.mu.Unlock()
	k.rebuild(t, append(k.entries, tokensign.KeyringEntry{Key: key, State: state}))
}

// SetState changes a key's state, for example to rotate or revoke it.
func (k *Keys) SetState(t testing.TB, id string, state tokensign.KeyState) {
	t.Helper()
	k.mu.Lock()
	defer k.mu.Unlock()
	entries := append([]tokensign.KeyringEntry(nil), k.entries...)
	for i := range entries {
		if entries[i].Key.ID() == id {
			entries[i].State = state
			k.rebuild(t, entries)
			return
		}
	}
	require.FailNow(t, "tokensigntest: no key with ID "+id)
}

func (k *Keys) rebuild(t testing.TB, entries []tokensign.KeyringEntry) {
	kr, err := tokensign.NewKeyring(entries...)
	require.NoError(t, err)
	k.entries = entries
	k.keyring = kr
}

func (k *Keys) current() *tokensign.Keyring {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.keyring
}

func (k *Keys) SigningKey(context.Context, tokensign.Kind, string) (tokensign.SigningKey, error) {
	return k.current().SigningKey()
}

func (k *Keys) VerifyingKey(_ context.Context, _ tokensign.Kind, _, keyID string) (tokensign.VerifyingKey, error) {
	return k.current().VerifyingKey(keyID)
}

// RandomSecret returns a new HMAC secret of the minimum length.
func RandomSecret(t testing.TB) []byte {
	t.Helper()
	b := make([]byte, tokensign.MinHMACSecretLen)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return b
}

// RandomKeyID returns a new random key ID.
func RandomKeyID(t testing.TB) string {
	t.Helper()
	b := make([]byte, 8)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return hex.EncodeToString(b)
}

// NewSigner returns the default [tokensign.Signer] for tests. Every namespace ID is treated as
// hosted, with a name equal to its ID, and modes apply to every namespace. timeSource may be nil
// for real time.
func NewSigner(
	t testing.TB,
	keys tokensign.KeyProvider,
	modes map[tokensign.Kind]tokensign.Mode,
	timeSource clock.TimeSource,
) tokensign.Signer {
	t.Helper()
	if timeSource == nil {
		timeSource = clock.NewRealTimeSource()
	}
	return tokensign.NewSigner(
		keys,
		EveryNamespace{},
		func(string) map[tokensign.Kind]tokensign.Mode { return modes },
		timeSource,
		metrics.NoopMetricsHandler,
		log.NewNoopLogger(),
	)
}

// EveryNamespace is a [tokensign.NamespaceRegistry] that hosts every namespace, naming each
// after its ID.
type EveryNamespace struct{}

func (EveryNamespace) GetNamespaceName(id namespace.ID) (namespace.Name, error) {
	return namespace.Name(id.String()), nil
}
