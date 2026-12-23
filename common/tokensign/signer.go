package tokensign

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/api/serviceerror"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
)

// clockSkew is allowed on both bounds of a token's [Lifetime].
const clockSkew = time.Minute

// NamespaceRegistry is the part of [namespace.Registry] the signer uses: to check that this
// process hosts a namespace, and to read the namespace-scoped rollout mode.
type NamespaceRegistry interface {
	GetNamespaceName(id namespace.ID) (namespace.Name, error)
}

type signer struct {
	keys           KeyProvider
	namespaces     NamespaceRegistry
	modes          dynamicconfig.TypedPropertyFnWithNamespaceFilter[map[Kind]Mode]
	timeSource     clock.TimeSource
	metricsHandler metrics.Handler
	logger         log.Logger
}

var _ Signer = (*signer)(nil)

// NewSigner returns the default [Signer]. keys may be nil, which behaves as a provider that
// holds no keys: tokens are minted unsigned until [ModeEnforce], where Sign fails, and signed
// tokens fail to verify with [ErrUnknownKey].
func NewSigner(
	keys KeyProvider,
	namespaces NamespaceRegistry,
	modes dynamicconfig.TypedPropertyFnWithNamespaceFilter[map[Kind]Mode],
	timeSource clock.TimeSource,
	metricsHandler metrics.Handler,
	logger log.Logger,
) Signer {
	if keys == nil {
		keys = noKeys{}
	}
	return &signer{
		keys:           keys,
		namespaces:     namespaces,
		modes:          modes,
		timeSource:     timeSource,
		metricsHandler: metricsHandler,
		logger:         log.NewThrottledLogger(logger, func() float64 { return 1 }),
	}
}

func (s *signer) Sign(ctx context.Context, kind Kind, namespaceID string, payload []byte, life Lifetime) ([]byte, error) {
	if kind == "" {
		return nil, errors.New("tokensign: token kind is required")
	}
	if namespaceID == "" {
		return nil, errors.New("tokensign: namespace ID is required")
	}
	// Verify ExpiresAt is after NotBefore, if both are set.
	if !life.NotBefore.IsZero() && !life.ExpiresAt.IsZero() {
		if !life.ExpiresAt.After(life.NotBefore) {
			return nil, fmt.Errorf("tokensign: lifetime expires at %v, not after its start %v", life.ExpiresAt, life.NotBefore)
		}
	}
	nsName, err := s.namespaces.GetNamespaceName(namespace.ID(namespaceID))
	if err != nil {
		return nil, err
	}
	mode := s.mode(kind, nsName)
	recordOutcome := func(outcome string) {
		metricSignRequests.With(s.metricsHandler).Record(1, s.tags(kind, nsName, mode, outcome)...)
	}

	if !mode.signs() {
		if mode == ModeVerify {
			// Report a missing key now, so it is found before the kind moves to ModeSign.
			if _, err := s.keys.SigningKey(ctx, kind, namespaceID); err != nil {
				s.reportMissingKey(kind, nsName, mode, err)
			}
		}
		recordOutcome(outcomeUnsigned)
		return payload, nil
	}

	key, err := s.keys.SigningKey(ctx, kind, namespaceID)
	if err != nil {
		s.reportMissingKey(kind, nsName, mode, err)
		if mode == ModeSign && errors.Is(err, ErrUnknownKey) {
			// Keys come before tokens: with no active key, ModeSign mints unsigned.
			recordOutcome(outcomeUnsigned)
			return payload, nil
		}
		recordOutcome(outcomeError)
		return nil, err
	}
	token, err := encode(key, kind, namespaceID, payload, life)
	if err != nil {
		recordOutcome(outcomeError)
		return nil, err
	}
	recordOutcome(outcomeSigned)
	return token, nil
}

func (s *signer) Verify(ctx context.Context, kind Kind, namespaceID string, token []byte) (Payload, error) {
	nsName, err := s.hostedNamespace(namespaceID)
	if err != nil {
		metricVerifyRequests.With(s.metricsHandler).Record(1, s.tags(kind, "", "", outcomeOf(err))...)
		return Payload{}, err
	}
	mode := s.mode(kind, nsName)

	var (
		p       Payload
		outcome = outcomeSigned
	)
	if IsSigned(token) {
		var body *tokenspb.SignedToken_Body
		body, err = s.verifySigned(ctx, kind, namespaceID, token)
		switch {
		case err == nil:
			p = Payload{b: body.GetPayload()}
		case body != nil && mode == ModeOff:
			// ModeOff accepts unsigned tokens, so rejecting a well-formed signed token that
			// fails verification would protect nothing. Accepting it makes ModeOff the escape
			// hatch for key problems (a missing, wrong, or revoked key). The failure is still
			// counted and logged. A malformed token (body == nil) has no payload to accept.
			outcome = outcomeAcceptedPrefix + outcomeOf(err)
			s.logger.Warn("Accepted a signed token that failed verification because its token kind is off",
				tag.String("token-kind", string(kind)),
				tag.WorkflowNamespace(nsName.String()),
				tag.Error(err),
			)
			p, err = Payload{b: body.GetPayload()}, nil
		default:
			// Rejected: err is returned and counted below.
		}
	} else {
		outcome = outcomeUnsigned
		if mode == ModeEnforce {
			err = ErrInvalidToken
			outcome = outcomeRejectedUnsigned
		} else {
			// An unsigned token is never parsed here; the caller decodes it as today.
			p = Payload{b: token}
		}
	}
	if err != nil && outcome == outcomeSigned {
		outcome = outcomeOf(err)
	}
	metricVerifyRequests.With(s.metricsHandler).Record(1, s.tags(kind, nsName, mode, outcome)...)
	return p, err
}

// verifySigned checks a signed token and returns its body. The body is returned alongside a
// verification error too, so ModeOff can accept a well-formed token that fails verification;
// it is nil only when the token is malformed. Callers must not use the payload of a body
// returned with an error unless the mode allows it.
//
// Nothing in the payload is used until the signature check passes. Only the body's version
// and key ID are read before then, and only to pick the key.
func (s *signer) verifySigned(ctx context.Context, kind Kind, namespaceID string, token []byte) (*tokenspb.SignedToken_Body, error) {
	env, body, err := decode(token)
	if err != nil {
		return nil, err
	}
	key, err := s.keys.VerifyingKey(ctx, kind, namespaceID, body.GetKeyId())
	if err != nil {
		return body, err // ErrUnknownKey: retry. ErrKeyRevoked: reject.
	}
	if err := key.Verify(signedBytes(kind, namespaceID, env.GetBody()), env.GetSignature()); err != nil {
		// Edited, or moved to another kind or namespace. Every failure is the same rejection,
		// so a caller learns nothing about why.
		return body, ErrInvalidToken
	}
	if body.GetNamespaceId() != namespaceID {
		return body, ErrInvalidToken
	}
	now := s.timeSource.Now()
	if nb := body.GetStartTime(); nb != nil && now.Add(clockSkew).Before(nb.AsTime()) {
		return body, ErrExpired
	}
	if exp := body.GetExpireTime(); exp != nil && !now.Add(-clockSkew).Before(exp.AsTime()) {
		return body, ErrExpired
	}
	return body, nil
}

// hostedNamespace returns the namespace's name. If this process does not know the namespace,
// the error wraps both ErrInvalidToken and the registry's NamespaceNotFound: it is the same
// rejection as a bad signature, never the retryable ErrUnknownKey, and a caller whose API
// already reports unknown namespaces can still report this one the same way. Other registry
// errors, which are transient, are returned unchanged.
func (s *signer) hostedNamespace(namespaceID string) (namespace.Name, error) {
	if namespaceID == "" {
		return "", ErrInvalidToken
	}
	name, err := s.namespaces.GetNamespaceName(namespace.ID(namespaceID))
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.NamespaceNotFound](err); ok {
			return "", fmt.Errorf("%w: %w", ErrInvalidToken, err)
		}
		return "", err
	}
	return name, nil
}

func (s *signer) mode(kind Kind, nsName namespace.Name) Mode {
	if m, ok := s.modes(nsName.String())[kind]; ok {
		return m
	}
	return ModeOff
}

func (s *signer) reportMissingKey(kind Kind, nsName namespace.Name, mode Mode, err error) {
	metricSigningKeyMissing.With(s.metricsHandler).Record(1, s.tags(kind, nsName, mode, outcomeOf(err))...)
	s.logger.Error("No active token signing key",
		tag.String("token-kind", string(kind)),
		tag.WorkflowNamespace(nsName.String()),
		tag.String("token-signing-mode", string(mode)),
		tag.Error(err),
	)
}

func (s *signer) tags(kind Kind, nsName namespace.Name, mode Mode, outcome string) []metrics.Tag {
	modeTag := string(mode)
	if modeTag == "" {
		modeTag = "unknown"
	}
	return []metrics.Tag{
		metrics.NamespaceTag(nsName.String()),
		metrics.StringTag("token_kind", string(kind)),
		metrics.StringTag("token_signing_mode", modeTag),
		metrics.OutcomeTag(outcome),
	}
}

// noKeys is the provider used when none is configured.
type noKeys struct{}

func (noKeys) SigningKey(context.Context, Kind, string) (SigningKey, error) {
	return nil, ErrUnknownKey
}

func (noKeys) VerifyingKey(context.Context, Kind, string, string) (VerifyingKey, error) {
	return nil, ErrUnknownKey
}

// ToServiceError maps an error from [Signer] to the gRPC error a token's holder sees.
// ErrUnknownKey becomes Unavailable so the holder retries. ErrInvalidToken, ErrExpired, and
// ErrKeyRevoked all become the same InvalidArgument, so the reply does not say which check
// failed. Other errors are returned unchanged.
func ToServiceError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrUnknownKey):
		return serviceerror.NewUnavailable("token signing key is not available yet")
	case errors.Is(err, ErrInvalidToken), errors.Is(err, ErrExpired), errors.Is(err, ErrKeyRevoked):
		return serviceerror.NewInvalidArgument("invalid token")
	default:
		return err
	}
}
