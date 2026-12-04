package tokensign

// This file holds the only functions that read a token's contents without verifying it
// ([IsSigned] looks only at the leading marker byte). Each one is a deliberate exception to
// "verify before using anything in a token": it returns the least a caller needs, and its
// result must never be trusted for anything beyond its stated purpose. Keep additions here
// rare, and review them with that in mind.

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
