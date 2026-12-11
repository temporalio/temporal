package tokensign

import (
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
)

const (
	// AlgorithmHMACSHA256 is the algorithm of keys created by [NewHMACKey].
	AlgorithmHMACSHA256 = "HMAC-SHA256"
	// MinHMACSecretLen is the shortest secret [NewHMACKey] accepts, in bytes.
	MinHMACSecretLen = 32
)

type hmacKey struct {
	id     string
	secret []byte
}

var _ SigningKey = (*hmacKey)(nil)

// NewHMACKey returns an HMAC-SHA256 key. The secret must be at least [MinHMACSecretLen] bytes
// from a cryptographically secure source. The key keeps its own copy of the secret.
func NewHMACKey(id string, secret []byte) (SigningKey, error) {
	if id == "" {
		return nil, errors.New("tokensign: key ID is empty")
	}
	if len(secret) < MinHMACSecretLen {
		return nil, fmt.Errorf("tokensign: key %q: secret is %d bytes, need at least %d", id, len(secret), MinHMACSecretLen)
	}
	return &hmacKey{id: id, secret: append([]byte(nil), secret...)}, nil
}

func (k *hmacKey) ID() string        { return k.id }
func (k *hmacKey) Algorithm() string { return AlgorithmHMACSHA256 }

func (k *hmacKey) Sign(msg []byte) ([]byte, error) {
	return k.mac(msg), nil
}

// Verify compares in constant time.
func (k *hmacKey) Verify(msg, sig []byte) error {
	if !hmac.Equal(k.mac(msg), sig) {
		return ErrInvalidToken
	}
	return nil
}

func (k *hmacKey) mac(msg []byte) []byte {
	m := hmac.New(sha256.New, k.secret)
	_, _ = m.Write(msg) // hash.Hash.Write never returns an error.
	return m.Sum(nil)
}

// String and GoString keep the secret out of logs and %v / %#v output.
func (k *hmacKey) String() string   { return fmt.Sprintf("%s key %q", AlgorithmHMACSHA256, k.id) }
func (k *hmacKey) GoString() string { return k.String() }
