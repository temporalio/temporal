package tokensign

import (
	"bytes"
	"encoding/binary"
	"fmt"

	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// signedMarker starts every signed token. No serialized protobuf message starts with this
	// byte (it would be field number 0), so it tells a signed token from today's unsigned ones
	// without a trial parse.
	signedMarker byte = 0x00
	// formatVersion is the only SignedToken.Body version this release reads or writes.
	//
	// Bump it with every change to SignedToken or SignedToken.Body, including a new field. The
	// version then tells a verifier exactly which fields the minting server knew about, so it
	// can tell a field that is unset because it did not exist yet from one deliberately left
	// at its zero value. It also means a verifier never silently ignores a field it was meant
	// to enforce: protobuf skips unknown fields, so an older verifier would accept a token
	// while dropping a restriction a newer field adds, instead of rejecting a version it does
	// not know.
	//
	// A new version is minted only once every server that could receive the token can verify
	// it, the same rollout rule that applies to turning signing on. Keep verifying old
	// versions for as long as tokens minted with them can still come back.
	formatVersion = 1
	// signatureContext starts every signature input, so a signature over a token never
	// verifies as a signature over anything else made with the same key.
	signatureContext = "temporal.tokensign.v1\x00"
)

// IsSigned reports whether token is in the signed format. It does not verify anything.
// Callers that carry tokens as text use it to choose their own signed-format marker.
func IsSigned(token []byte) bool {
	return len(token) > 0 && token[0] == signedMarker
}

// RoutingNamespace returns the namespace ID a signed token claims, unverified, so a caller can
// route the token to the process that holds its key. It returns nothing else. [Signer.Verify]
// checks the same field against the namespace it is given.
//
// It returns [ErrInvalidToken] for an unsigned or malformed token.
func RoutingNamespace(token []byte) (namespaceID string, err error) {
	_, body, err := decode(token)
	if err != nil {
		return "", err
	}
	return body.GetNamespaceId(), nil
}

// encode builds a signed token. key signs the body bytes together with kind and namespaceID.
func encode(key SigningKey, kind Kind, namespaceID string, payload []byte, life Lifetime) ([]byte, error) {
	body := &tokenspb.SignedToken_Body{
		Version:     formatVersion,
		KeyId:       key.ID(),
		Payload:     payload,
		NamespaceId: namespaceID,
	}
	if !life.NotBefore.IsZero() {
		body.StartTime = timestamppb.New(life.NotBefore)
	}
	if !life.ExpiresAt.IsZero() {
		body.ExpireTime = timestamppb.New(life.ExpiresAt)
	}
	bodyBytes, err := proto.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("tokensign: marshal body: %w", err)
	}
	sig, err := key.Sign(signedBytes(kind, namespaceID, bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("tokensign: sign with key %q: %w", key.ID(), err)
	}
	env, err := marshalEnvelope(&tokenspb.SignedToken{Body: bodyBytes, Signature: sig})
	if err != nil {
		return nil, fmt.Errorf("tokensign: marshal envelope: %w", err)
	}
	return append([]byte{signedMarker}, env...), nil
}

// decode parses a signed token without checking its signature. Only the envelope's own
// structure and the body's version are checked here.
func decode(token []byte) (*tokenspb.SignedToken, *tokenspb.SignedToken_Body, error) {
	if !IsSigned(token) {
		return nil, nil, ErrInvalidToken
	}
	var env tokenspb.SignedToken
	if err := proto.Unmarshal(token[1:], &env); err != nil {
		return nil, nil, ErrInvalidToken
	}
	// The signature covers the body, not the envelope around it. Require the envelope to be
	// exactly what encode writes, so a holder cannot make a second, different token that
	// still verifies: no unknown fields (which re-marshaling would keep), and no repeated or
	// reordered fields (which re-marshaling would drop or sort).
	//
	// This strictness does not block forward compatibility:
	//   - Fields a token format needs belong in the signed body, never the envelope. Anything
	//     in the envelope is unauthenticated, so a holder could change it freely.
	//   - Format changes are versioned (see formatVersion) and rolled out like signing itself:
	//     a server mints a new format only once every server that could receive the token can
	//     verify it. So a verifier never meets an envelope it should accept but cannot parse.
	if len(env.ProtoReflect().GetUnknown()) > 0 {
		return nil, nil, ErrInvalidToken
	}
	canonical, err := marshalEnvelope(&env)
	if err != nil || !bytes.Equal(canonical, token[1:]) {
		return nil, nil, ErrInvalidToken
	}
	var body tokenspb.SignedToken_Body
	if err := proto.Unmarshal(env.GetBody(), &body); err != nil {
		return nil, nil, ErrInvalidToken
	}
	if body.GetVersion() != formatVersion {
		return nil, nil, ErrInvalidToken
	}
	return &env, &body, nil
}

func marshalEnvelope(env *tokenspb.SignedToken) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(env)
}

// signedBytes is the signature input: a fixed context string, then kind, namespaceID, and the
// body bytes, each length-prefixed so no two inputs encode alike.
func signedBytes(kind Kind, namespaceID string, body []byte) []byte {
	b := make([]byte, 0, len(signatureContext)+len(kind)+len(namespaceID)+len(body)+3*binary.MaxVarintLen64)
	b = append(b, signatureContext...)
	for _, p := range [][]byte{[]byte(kind), []byte(namespaceID), body} {
		b = binary.AppendUvarint(b, uint64(len(p)))
		b = append(b, p...)
	}
	return b
}
