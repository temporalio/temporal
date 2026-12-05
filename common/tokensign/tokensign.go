// Package tokensign signs the tokens Temporal server hands out and verifies them when they
// come back, so the server can tell whether a holder edited one.
//
// Feature code calls [Signer] and nothing else, apart from [InspectUnverified] when a token has
// to be routed to the process that holds its key. Keys come from a [KeyProvider] plugin; the
// algorithm belongs to the key, never to the token or the caller.
//
// Each token kind moves through the rollout [Mode]s set in dynamic config by [ModeSetting].
package tokensign

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrInvalidToken is returned for a malformed or edited token, one signed for another kind or
	// namespace, or one naming a namespace this process does not host. Reject; never retry.
	ErrInvalidToken = errors.New("tokensign: invalid token")
	// ErrExpired is returned outside the token's [Lifetime]. Reject; the holder needs a new token.
	ErrExpired = errors.New("tokensign: token expired or not yet valid")
	// ErrUnknownKey is returned while a hosted namespace's key has not reached this process, and
	// by [KeyProvider.SigningKey] when there is no active key. Retryable.
	ErrUnknownKey = errors.New("tokensign: unknown key")
	// ErrKeyRevoked is returned when the token's key was revoked. Permanent; never retry.
	ErrKeyRevoked = errors.New("tokensign: key revoked")
)

// Kind names a kind of token and is bound into every signature: a token signed as one kind
// never verifies as another.
type Kind string

// Lifetime bounds a token's validity. A zero field leaves that bound unset, so the zero
// value never expires.
type Lifetime struct {
	NotBefore time.Time
	ExpiresAt time.Time
}

// Signer is the only API features call, apart from [InspectUnverified] for routing.
//
// namespaceID is the namespace the server is about to act in. It selects the key and the
// rollout mode, and is bound into the signature. Callers still check the payload.
type Signer interface {
	// Sign returns token unchanged when the token kind's mode does not sign, and a signed
	// token otherwise.
	Sign(ctx context.Context, kind Kind, namespaceID string, payload []byte, life Lifetime) (token []byte, err error)
	// Verify checks a signed token in every mode, and rejects one that fails verification in
	// every mode except [ModeOff], which accepts it if it is well-formed. It accepts an
	// unsigned token, returning it unchanged as the payload, in every mode except [ModeEnforce].
	Verify(ctx context.Context, kind Kind, namespaceID string, token []byte) (Payload, error)
}

// VerifyingKey checks signatures. For HMAC the verifying and signing keys are the same secret.
type VerifyingKey interface {
	// ID is stamped into every token the key signs.
	ID() string
	// Algorithm names the signature algorithm, for example [AlgorithmHMACSHA256].
	Algorithm() string
	// Verify returns nil if sig is a valid signature of msg, and an error otherwise.
	Verify(msg, sig []byte) error
}

// SigningKey also signs. It is a handle, like [crypto.Signer]: it never exposes secret bytes,
// so HSM, KMS, and post-quantum keys can plug in. A process that only verifies with an
// asymmetric key never holds the signing key.
type SigningKey interface {
	VerifyingKey
	Sign(msg []byte) (sig []byte, err error)
}

// KeyProvider is the plugin that supplies keys. It answers from memory, without a network
// call. Keys are looked up by kind and namespaceID, so key scope can narrow without a
// format change.
//
// SigningKey returns [ErrUnknownKey] when there is no active key. VerifyingKey returns
// [ErrUnknownKey] for a key ID it has not received and [ErrKeyRevoked] for a revoked key: a
// revoked key stays known, so that its tokens are rejected permanently rather than retried.
type KeyProvider interface {
	SigningKey(ctx context.Context, kind Kind, namespaceID string) (SigningKey, error)
	VerifyingKey(ctx context.Context, kind Kind, namespaceID, keyID string) (VerifyingKey, error)
}

// Payload is a token's contents after [Signer.Verify] accepted it. Only Verify creates one, so
// unverified bytes do not type-check where a decoder expects a Payload.
//
// While a token kind is rolling out, Verify also accepts unsigned tokens, so a Payload means
// "accepted under the current mode", which is "signature verified" only in [ModeEnforce].
type Payload struct{ b []byte }

// Bytes returns the accepted contents. Callers must not modify them.
func (p Payload) Bytes() []byte { return p.b }
