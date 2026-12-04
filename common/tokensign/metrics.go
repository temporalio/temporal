package tokensign

import (
	"errors"

	"go.temporal.io/server/common/metrics"
)

var (
	metricSignRequests = metrics.NewCounterDef(
		"tokensign_sign_requests",
		metrics.WithDescription("Tokens minted through tokensign, by namespace, token kind, rollout mode, and whether the token was signed."),
	)
	metricVerifyRequests = metrics.NewCounterDef(
		"tokensign_verify_requests",
		metrics.WithDescription("Tokens checked by tokensign, by namespace, token kind, rollout mode, and outcome. In sign mode, the unsigned count must hold at zero before the kind moves to enforce. In off mode, an accepted_* outcome is a signed token that failed verification and was accepted anyway."),
	)
	metricSigningKeyMissing = metrics.NewCounterDef(
		"tokensign_signing_key_missing",
		metrics.WithDescription("Sign calls that found no active signing key for the namespace while the token kind is in verify, sign, or enforce mode. Must be zero before a kind moves to sign."),
	)
)

const (
	outcomeSigned           = "signed"
	outcomeUnsigned         = "unsigned"
	outcomeRejectedUnsigned = "rejected_unsigned"
	outcomeInvalid          = "invalid"
	outcomeExpired          = "expired"
	outcomeUnknownKey       = "unknown_key"
	outcomeRevoked          = "revoked"
	outcomeError            = "error"
	// outcomeAcceptedPrefix prefixes the failure outcome of a signed token that ModeOff
	// accepted anyway, for example "accepted_invalid" or "accepted_unknown_key".
	outcomeAcceptedPrefix = "accepted_"
)

func outcomeOf(err error) string {
	switch {
	case errors.Is(err, ErrInvalidToken):
		return outcomeInvalid
	case errors.Is(err, ErrExpired):
		return outcomeExpired
	case errors.Is(err, ErrUnknownKey):
		return outcomeUnknownKey
	case errors.Is(err, ErrKeyRevoked):
		return outcomeRevoked
	default:
		return outcomeError
	}
}
