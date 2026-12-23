package tokensign_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/tokensign"
)

func hmacKey(t *testing.T, id string) tokensign.SigningKey {
	key, err := tokensign.NewHMACKey(id, bytes.Repeat([]byte{0x5a}, tokensign.MinHMACSecretLen))
	require.NoError(t, err)
	return key
}

func TestNewHMACKey(t *testing.T) {
	_, err := tokensign.NewHMACKey("", make([]byte, tokensign.MinHMACSecretLen))
	require.Error(t, err)
	_, err = tokensign.NewHMACKey("id", make([]byte, tokensign.MinHMACSecretLen-1))
	require.Error(t, err)

	secret := bytes.Repeat([]byte{0x5a}, tokensign.MinHMACSecretLen)
	key, err := tokensign.NewHMACKey("id", secret)
	require.NoError(t, err)
	sig, err := key.Sign([]byte("msg"))
	require.NoError(t, err)

	// The key holds its own copy of the secret.
	secret[0] ^= 1
	require.NoError(t, key.Verify([]byte("msg"), sig))
}

func TestHMACKey_FormattingHidesSecret(t *testing.T) {
	key := hmacKey(t, "my-key")
	for _, s := range []string{fmt.Sprint(key), fmt.Sprintf("%v", key), fmt.Sprintf("%+v", key), fmt.Sprintf("%#v", key)} {
		require.Contains(t, s, "my-key")
		require.NotContains(t, s, "ZZZZ") // 0x5a
		require.NotContains(t, s, "90")   // 0x5a in decimal, as %v prints a byte slice
	}
}

func TestNewKeyring_Validation(t *testing.T) {
	a, b := hmacKey(t, "a"), hmacKey(t, "b")

	_, err := tokensign.NewKeyring(
		tokensign.KeyringEntry{Key: a, State: tokensign.KeyStateActive},
		tokensign.KeyringEntry{Key: b, State: tokensign.KeyStateActive})
	require.ErrorContains(t, err, "both active")

	_, err = tokensign.NewKeyring(
		tokensign.KeyringEntry{Key: a, State: tokensign.KeyStateActive},
		tokensign.KeyringEntry{Key: hmacKey(t, "a"), State: tokensign.KeyStateRevoked})
	require.ErrorContains(t, err, "duplicate")

	for _, state := range []tokensign.KeyState{tokensign.KeyStateUnknown, tokensign.KeyState(99)} {
		_, err = tokensign.NewKeyring(tokensign.KeyringEntry{Key: a, State: state})
		require.ErrorContains(t, err, "invalid state", "state %v", state)
	}

	_, err = tokensign.NewKeyring(tokensign.KeyringEntry{State: tokensign.KeyStateActive})
	require.Error(t, err)

	kr, err := tokensign.NewKeyring()
	require.NoError(t, err)
	_, err = kr.SigningKey()
	require.ErrorIs(t, err, tokensign.ErrUnknownKey)
}

func TestParseKeyState(t *testing.T) {
	for _, s := range []tokensign.KeyState{tokensign.KeyStateActive, tokensign.KeyStateVerifyOnly, tokensign.KeyStateRevoked} {
		got, err := tokensign.ParseKeyState(s.String())
		require.NoError(t, err)
		require.Equal(t, s, got)
	}
	got, err := tokensign.ParseKeyState("Verify-Only")
	require.NoError(t, err)
	require.Equal(t, tokensign.KeyStateVerifyOnly, got)
	for _, bad := range []string{"retired", "", tokensign.KeyStateUnknown.String()} {
		got, err = tokensign.ParseKeyState(bad)
		require.ErrorContains(t, err, "unknown key state", "input %q", bad)
		require.Equal(t, tokensign.KeyStateUnknown, got)
	}
}
