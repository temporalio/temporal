package nexus

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common/tokensign"
	"go.temporal.io/server/common/tokensign/tokensigntest"
	"google.golang.org/protobuf/proto"
)

func TestCallbackTokenGenerator_DecodeCompletion(t *testing.T) {
	g := NewCallbackTokenGenerator(tokensigntest.NewSigner(t, nil, nil, nil))
	validRef, err := (&persistencespb.ChasmComponentRef{NamespaceId: "ns-id", BusinessId: "wf-id", RunId: "run-id"}).Marshal()
	require.NoError(t, err)

	for _, tc := range []struct {
		name       string
		completion *tokenspb.NexusOperationCompletion
		wantErr    string
	}{
		{
			name: "valid HSM",
			completion: &tokenspb.NexusOperationCompletion{
				NamespaceId: "ns-id",
				WorkflowId:  "wf-id",
				RunId:       "run-id",
				Ref:         &persistencespb.StateMachineRef{},
			},
		},
		{
			name: "valid CHASM",
			completion: &tokenspb.NexusOperationCompletion{
				ComponentRef: validRef,
			},
		},
		{
			name: "mixed with namespace id",
			completion: &tokenspb.NexusOperationCompletion{
				NamespaceId:  "ns-id",
				ComponentRef: []byte("component-ref"),
			},
			wantErr: "both HSM and CHASM",
		},
		{
			name: "mixed with workflow id",
			completion: &tokenspb.NexusOperationCompletion{
				WorkflowId:   "wf-id",
				ComponentRef: []byte("component-ref"),
			},
			wantErr: "both HSM and CHASM",
		},
		{
			name: "mixed with run id",
			completion: &tokenspb.NexusOperationCompletion{
				RunId:        "run-id",
				ComponentRef: []byte("component-ref"),
			},
			wantErr: "both HSM and CHASM",
		},
		{
			name: "mixed with ref",
			completion: &tokenspb.NexusOperationCompletion{
				Ref:          &persistencespb.StateMachineRef{},
				ComponentRef: []byte("component-ref"),
			},
			wantErr: "both HSM and CHASM",
		},
		{
			name:       "empty",
			completion: &tokenspb.NexusOperationCompletion{},
			wantErr:    "either all HSM fields or a component ref",
		},
	} {
		// Tokenize refuses completions it cannot bind to a namespace, so encode invalid ones
		// by hand, as a client crafting a token would.
		tokenString := unsignedCallbackToken(t, tc.completion)

		token, err := DecodeCallbackToken(tokenString)
		require.NoError(t, err, tc.name)

		completion, err := g.DecodeCompletion(t.Context(), token)
		if tc.wantErr == "" {
			require.NoError(t, err, tc.name)
			require.NotNil(t, completion, tc.name)
			continue
		}

		require.ErrorContains(t, err, tc.wantErr, tc.name)
		var invalidArgumentErr *serviceerror.InvalidArgument
		require.ErrorAs(t, err, &invalidArgumentErr, tc.name)
		require.Nil(t, completion, tc.name)
	}
}

// unsignedCallbackToken encodes a completion as an unsigned (version 1) callback token without
// validating it.
func unsignedCallbackToken(t *testing.T, completion *tokenspb.NexusOperationCompletion) string {
	b, err := proto.Marshal(completion)
	require.NoError(t, err)
	token, err := json.Marshal(CallbackToken{Version: TokenVersion, Data: base64.URLEncoding.EncodeToString(b)})
	require.NoError(t, err)
	return string(token)
}

func signingTestCompletion(t *testing.T, namespaceID string) *tokenspb.NexusOperationCompletion {
	ref, err := (&persistencespb.ChasmComponentRef{NamespaceId: namespaceID, BusinessId: "wf-id", RunId: "run-id"}).Marshal()
	require.NoError(t, err)
	return &tokenspb.NexusOperationCompletion{ComponentRef: ref, RequestId: "request-id"}
}

func callbackTokenModes(m tokensign.Mode) map[tokensign.Kind]tokensign.Mode {
	return map[tokensign.Kind]tokensign.Mode{CallbackTokenKind: m}
}

func TestCallbackTokenGenerator_VersionFollowsMode(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	for _, tc := range []struct {
		mode    tokensign.Mode
		version int
	}{
		{tokensign.ModeOff, TokenVersion},
		{tokensign.ModeVerify, TokenVersion},
		{tokensign.ModeSign, TokenVersionSigned},
		{tokensign.ModeEnforce, TokenVersionSigned},
	} {
		t.Run(string(tc.mode), func(t *testing.T) {
			g := NewCallbackTokenGenerator(tokensigntest.NewSigner(t, keys, callbackTokenModes(tc.mode), nil))
			want := signingTestCompletion(t, "ns-id")
			encoded, err := g.Tokenize(t.Context(), want)
			require.NoError(t, err)

			token, err := DecodeCallbackToken(encoded)
			require.NoError(t, err)
			require.Equal(t, tc.version, token.Version)

			got, err := g.DecodeCompletion(t.Context(), token)
			require.NoError(t, err)
			require.True(t, proto.Equal(want, got))

			ns, err := CallbackTokenNamespace(encoded)
			require.NoError(t, err)
			require.Equal(t, "ns-id", ns)
		})
	}
}

// A signed token keeps verifying after its kind is rolled back to an earlier mode, and an
// unsigned one is rejected only in enforce.
func TestCallbackTokenGenerator_Rollout(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	mint := func(mode tokensign.Mode) *CallbackToken {
		g := NewCallbackTokenGenerator(tokensigntest.NewSigner(t, keys, callbackTokenModes(mode), nil))
		encoded, err := g.Tokenize(t.Context(), signingTestCompletion(t, "ns-id"))
		require.NoError(t, err)
		token, err := DecodeCallbackToken(encoded)
		require.NoError(t, err)
		return token
	}
	unsigned, signed := mint(tokensign.ModeOff), mint(tokensign.ModeEnforce)

	for _, mode := range []tokensign.Mode{tokensign.ModeOff, tokensign.ModeVerify, tokensign.ModeSign, tokensign.ModeEnforce} {
		g := NewCallbackTokenGenerator(tokensigntest.NewSigner(t, keys, callbackTokenModes(mode), nil))
		_, err := g.DecodeCompletion(t.Context(), signed)
		require.NoError(t, err, mode)

		_, err = g.DecodeCompletion(t.Context(), unsigned)
		if mode == tokensign.ModeEnforce {
			require.ErrorIs(t, err, tokensign.ErrInvalidToken, mode)
		} else {
			require.NoError(t, err, mode)
		}
	}
}

func TestCallbackTokenGenerator_RejectsForgeries(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	signer := tokensigntest.NewSigner(t, keys, callbackTokenModes(tokensign.ModeSign), nil)
	g := NewCallbackTokenGenerator(signer)
	encode := func(version int, data []byte) *CallbackToken {
		return &CallbackToken{Version: version, Data: base64.URLEncoding.EncodeToString(data)}
	}
	completion, err := proto.Marshal(signingTestCompletion(t, "ns-id"))
	require.NoError(t, err)
	signed, err := signer.Sign(t.Context(), CallbackTokenKind, "ns-id", completion, tokensign.Lifetime{})
	require.NoError(t, err)

	t.Run("signed data labeled unsigned", func(t *testing.T) {
		_, err := g.DecodeCompletion(t.Context(), encode(TokenVersion, signed))
		require.ErrorIs(t, err, tokensign.ErrInvalidToken)
	})
	t.Run("unsigned data labeled signed", func(t *testing.T) {
		_, err := g.DecodeCompletion(t.Context(), encode(TokenVersionSigned, completion))
		require.ErrorIs(t, err, tokensign.ErrInvalidToken)
	})
	t.Run("edited signed token", func(t *testing.T) {
		edited := bytes.Clone(signed)
		edited[len(edited)-1] ^= 1
		_, err := g.DecodeCompletion(t.Context(), encode(TokenVersionSigned, edited))
		require.ErrorIs(t, err, tokensign.ErrInvalidToken)
	})
	t.Run("signed for another namespace than it targets", func(t *testing.T) {
		other, err := signer.Sign(t.Context(), CallbackTokenKind, "other-ns-id", completion, tokensign.Lifetime{})
		require.NoError(t, err)
		_, err = g.DecodeCompletion(t.Context(), encode(TokenVersionSigned, other))
		require.ErrorIs(t, err, tokensign.ErrInvalidToken)
	})
	t.Run("signed as another kind", func(t *testing.T) {
		other, err := signer.Sign(t.Context(), "other-kind", "ns-id", completion, tokensign.Lifetime{})
		require.NoError(t, err)
		_, err = g.DecodeCompletion(t.Context(), encode(TokenVersionSigned, other))
		require.ErrorIs(t, err, tokensign.ErrInvalidToken)
	})
	t.Run("key not delivered yet", func(t *testing.T) {
		elsewhere, _ := tokensigntest.NewKeys(t)
		g := NewCallbackTokenGenerator(tokensigntest.NewSigner(t, elsewhere, callbackTokenModes(tokensign.ModeSign), nil))
		_, err := g.DecodeCompletion(t.Context(), encode(TokenVersionSigned, signed))
		require.ErrorIs(t, err, tokensign.ErrUnknownKey)
	})
}

func TestCallbackTokenHandlerError(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want nexus.HandlerErrorType
	}{
		{fmt.Errorf("wrapped: %w", tokensign.ErrUnknownKey), nexus.HandlerErrorTypeUnavailable},
		{serviceerror.NewUnavailable("registry down"), nexus.HandlerErrorTypeUnavailable},
		{fmt.Errorf("wrapped: %w", tokensign.ErrInvalidToken), nexus.HandlerErrorTypeBadRequest},
		{tokensign.ErrExpired, nexus.HandlerErrorTypeBadRequest},
		{tokensign.ErrKeyRevoked, nexus.HandlerErrorTypeBadRequest},
		{serviceerror.NewInvalidArgument("malformed"), nexus.HandlerErrorTypeBadRequest},
		{fmt.Errorf("%w: %w", tokensign.ErrInvalidToken, serviceerror.NewNamespaceNotFound("ns")), nexus.HandlerErrorTypeNotFound},
	} {
		var handlerErr *nexus.HandlerError
		require.ErrorAs(t, CallbackTokenHandlerError(tc.err), &handlerErr)
		require.Equal(t, tc.want, handlerErr.Type, "%v", tc.err)
	}
}

func TestTokenize_RequiresTargetNamespace(t *testing.T) {
	g := NewCallbackTokenGenerator(tokensigntest.NewSigner(t, nil, nil, nil))
	_, err := g.Tokenize(t.Context(), &tokenspb.NexusOperationCompletion{RequestId: "request-id"})
	require.Error(t, err)
}
