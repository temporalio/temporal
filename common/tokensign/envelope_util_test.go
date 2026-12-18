package tokensign_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/tokensign"
	"go.temporal.io/server/common/tokensign/tokensigntest"
)

func TestInspectUnverified(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	s := tokensigntest.NewSigner(t, keys, modes(tokensign.ModeSign), nil)
	token, err := s.Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
	require.NoError(t, err)

	claims, err := tokensign.InspectUnverified(token)
	require.NoError(t, err)
	require.Equal(t, tokensign.UnverifiedClaims{RoutingNamespaceID: testNS}, claims)

	// An unsigned or malformed token has no namespace to route on.
	for _, bad := range [][]byte{nil, testPayload, {0x00}, append([]byte{0x00}, "garbage"...)} {
		_, err = tokensign.InspectUnverified(bad)
		require.ErrorIs(t, err, tokensign.ErrInvalidToken)
	}
}
