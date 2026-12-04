package tokensign

// This file holds the only way to read a token's contents without verifying it ([IsSigned]
// looks only at the leading marker byte). It is a deliberate exception to "verify before using
// anything in a token". Everything it exposes is a field of [UnverifiedClaims], so the full
// list of what a caller may read unverified is in one place. Add a field only when a caller
// cannot work without it, and review it with that in mind.

// UnverifiedClaims are the only parts of a signed token that may be read before
// [Signer.Verify]. Nothing here is authenticated: a holder can set every field to anything.
// Use each field only for its stated purpose, never to decide what a token authorizes.
type UnverifiedClaims struct {
	// RoutingNamespaceID is the namespace the token claims it was minted for. Use it only to
	// route the token to a process that holds that namespace's key. [Signer.Verify] checks it
	// against the namespace it is given, so a token edited to name another namespace fails
	// there.
	RoutingNamespaceID string
}

// InspectUnverified returns the [UnverifiedClaims] of a signed token without checking its
// signature. It returns [ErrInvalidToken] for an unsigned or malformed token.
func InspectUnverified(token []byte) (UnverifiedClaims, error) {
	_, body, err := decode(token)
	if err != nil {
		return UnverifiedClaims{}, err
	}
	return UnverifiedClaims{RoutingNamespaceID: body.GetNamespaceId()}, nil
}
