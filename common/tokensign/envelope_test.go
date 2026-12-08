package tokensign

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func testKey(t *testing.T) SigningKey {
	key, err := NewHMACKey("test-key", bytes.Repeat([]byte{7}, MinHMACSecretLen))
	require.NoError(t, err)
	return key
}

// Today's unsigned tokens are serialized protobuf messages, which never start with the marker.
func TestIsSigned_UnsignedTokensNeverMatch(t *testing.T) {
	for _, m := range []proto.Message{
		&tokenspb.Task{NamespaceId: "ns", WorkflowId: "wf"},
		&tokenspb.QueryTask{NamespaceId: "ns", TaskQueue: "tq"},
		&tokenspb.NexusTask{NamespaceId: "ns"},
		&tokenspb.HistoryContinuation{RunId: "run"},
		&tokenspb.SignedToken{Body: []byte("b"), Signature: []byte("s")},
	} {
		b, err := proto.Marshal(m)
		require.NoError(t, err)
		require.False(t, IsSigned(b), "%T", m)
	}
	require.False(t, IsSigned(nil))
}

func TestDecode_RejectsMalleableEnvelopes(t *testing.T) {
	token, err := encode(testKey(t), "kind", "ns", []byte("payload"), Lifetime{})
	require.NoError(t, err)
	_, _, err = decode(token)
	require.NoError(t, err)

	// An unknown field appended after the signature: still parses, and the signature still
	// covers the same body, so only the canonical-envelope check stops it.
	withUnknown := protowire.AppendTag(bytes.Clone(token), 99, protowire.BytesType)
	withUnknown = protowire.AppendBytes(withUnknown, []byte("x"))
	_, _, err = decode(withUnknown)
	require.ErrorIs(t, err, ErrInvalidToken)

	// A repeated body field: protobuf keeps the last one, so prepending a decoy changes the
	// bytes without changing what verifies.
	var env tokenspb.SignedToken
	require.NoError(t, proto.Unmarshal(token[1:], &env))
	decoy := protowire.AppendTag([]byte{signedMarker}, 1, protowire.BytesType)
	decoy = protowire.AppendBytes(decoy, []byte("decoy"))
	decoy = append(decoy, token[1:]...)
	_, _, err = decode(decoy)
	require.ErrorIs(t, err, ErrInvalidToken)
}

func TestDecode_RejectsUnknownVersion(t *testing.T) {
	key := testKey(t)
	body, err := proto.Marshal(&tokenspb.SignedToken_Body{Version: formatVersion + 1, KeyId: key.ID(), NamespaceId: "ns"})
	require.NoError(t, err)
	sig, err := key.Sign(signedBytes("kind", "ns", body))
	require.NoError(t, err)
	env, err := marshalEnvelope(&tokenspb.SignedToken{Body: body, Signature: sig})
	require.NoError(t, err)

	_, _, err = decode(append([]byte{signedMarker}, env...))
	require.ErrorIs(t, err, ErrInvalidToken)
}

// Length prefixes keep a byte from moving between kind, namespace, and body.
func TestSignedBytes_Unambiguous(t *testing.T) {
	require.NotEqual(t,
		signedBytes("ab", "c", []byte("d")),
		signedBytes("a", "bc", []byte("d")))
	require.NotEqual(t,
		signedBytes("a", "b", []byte("cd")),
		signedBytes("a", "bc", []byte("d")))
}
