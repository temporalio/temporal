package tokensign_test

import (
	"bytes"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/tokensign"
	"go.temporal.io/server/common/tokensign/tokensigntest"
)

const (
	testKind  tokensign.Kind = "test-kind"
	otherKind tokensign.Kind = "other-kind"
	testNS                   = "ns-id-1"
	otherNS                  = "ns-id-2"
)

var testPayload = []byte("today's token bytes")

func modes(m tokensign.Mode) map[tokensign.Kind]tokensign.Mode {
	return map[tokensign.Kind]tokensign.Mode{testKind: m, otherKind: m}
}

func TestSign_ByMode(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	for _, tc := range []struct {
		mode   tokensign.Mode
		signed bool
	}{
		{tokensign.ModeOff, false},
		{tokensign.ModeVerify, false},
		{tokensign.ModeSign, true},
		{tokensign.ModeEnforce, true},
	} {
		t.Run(string(tc.mode), func(t *testing.T) {
			s := tokensigntest.NewSigner(t, keys, modes(tc.mode), nil)
			token, err := s.Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
			require.NoError(t, err)
			require.Equal(t, tc.signed, tokensign.IsSigned(token))
			if !tc.signed {
				require.Equal(t, testPayload, token)
			}
		})
	}
}

func TestSign_KindNotInSettingIsOff(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	s := tokensigntest.NewSigner(t, keys, map[tokensign.Kind]tokensign.Mode{otherKind: tokensign.ModeEnforce}, nil)
	token, err := s.Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
	require.NoError(t, err)
	require.Equal(t, testPayload, token)
}

func TestSign_InvalidArguments(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	s := tokensigntest.NewSigner(t, keys, modes(tokensign.ModeSign), nil)
	now := time.Now()

	_, err := s.Sign(t.Context(), "", testNS, testPayload, tokensign.Lifetime{})
	require.Error(t, err)
	_, err = s.Sign(t.Context(), testKind, "", testPayload, tokensign.Lifetime{})
	require.Error(t, err)
	_, err = s.Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{NotBefore: now, ExpiresAt: now})
	require.Error(t, err)
}

// Every mode accepts what every later mode minted, so rolling a kind back never rejects a token.
func TestVerify_ModeMatrix(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	signed, err := tokensigntest.NewSigner(t, keys, modes(tokensign.ModeEnforce), nil).
		Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
	require.NoError(t, err)

	for _, tc := range []struct {
		mode           tokensign.Mode
		acceptUnsigned bool
	}{
		{tokensign.ModeOff, true},
		{tokensign.ModeVerify, true},
		{tokensign.ModeSign, true},
		{tokensign.ModeEnforce, false},
	} {
		t.Run(string(tc.mode), func(t *testing.T) {
			s := tokensigntest.NewSigner(t, keys, modes(tc.mode), nil)

			p, err := s.Verify(t.Context(), testKind, testNS, signed)
			require.NoError(t, err)
			require.Equal(t, testPayload, p.Bytes())

			p, err = s.Verify(t.Context(), testKind, testNS, testPayload)
			if tc.acceptUnsigned {
				require.NoError(t, err)
				require.Equal(t, testPayload, p.Bytes())
			} else {
				require.ErrorIs(t, err, tokensign.ErrInvalidToken)
			}
		})
	}
}

// TestVerify_OffAcceptsUnverifiable checks that ModeOff accepts a well-formed signed token that
// fails verification, since it accepts unsigned tokens anyway, while every other mode rejects
// it. A malformed token is rejected in every mode.
func TestVerify_OffAcceptsUnverifiable(t *testing.T) {
	ts := clock.NewEventTimeSource().Update(time.Now())
	keys, _ := tokensigntest.NewKeys(t)
	mint := tokensigntest.NewSigner(t, keys, modes(tokensign.ModeEnforce), ts)
	sign := func(ns string, life tokensign.Lifetime) []byte {
		token, err := mint.Sign(t.Context(), testKind, ns, testPayload, life)
		require.NoError(t, err)
		return token
	}

	// A key the verifier has never seen.
	elsewhere, _ := tokensigntest.NewKeys(t)
	unknownKey, err := tokensigntest.NewSigner(t, elsewhere, modes(tokensign.ModeEnforce), ts).
		Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
	require.NoError(t, err)

	// The last byte is in the signature, so flipping it keeps the envelope well-formed.
	badSignature := bytes.Clone(sign(testNS, tokensign.Lifetime{}))
	badSignature[len(badSignature)-1] ^= 1

	expired := sign(testNS, tokensign.Lifetime{ExpiresAt: ts.Now().Add(time.Hour)})
	otherNamespace := sign(otherNS, tokensign.Lifetime{})

	// A key the verifier holds as revoked: minted elsewhere where it is active.
	revokedID, revokedSecret := tokensigntest.RandomKeyID(t), tokensigntest.RandomSecret(t)
	revokedKeys, defaultID := tokensigntest.NewKeys(t)
	revokedKeys.SetState(t, defaultID, tokensign.KeyStateVerifyOnly)
	revokedKeys.AddHMACKey(t, revokedID, revokedSecret, tokensign.KeyStateActive)
	revoked, err := tokensigntest.NewSigner(t, revokedKeys, modes(tokensign.ModeEnforce), ts).
		Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
	require.NoError(t, err)
	keys.AddHMACKey(t, revokedID, revokedSecret, tokensign.KeyStateRevoked)

	ts.Update(ts.Now().Add(2 * time.Hour))

	unverifiable := map[string]struct {
		token   []byte
		outcome string
	}{
		"unknown key":     {unknownKey, "accepted_unknown_key"},
		"bad signature":   {badSignature, "accepted_invalid"},
		"expired":         {expired, "accepted_expired"},
		"revoked key":     {revoked, "accepted_revoked"},
		"other namespace": {otherNamespace, "accepted_invalid"},
	}
	malformed := [][]byte{{0x00}, append([]byte{0x00}, "garbage"...)}

	for _, mode := range []tokensign.Mode{tokensign.ModeOff, tokensign.ModeVerify, tokensign.ModeSign, tokensign.ModeEnforce} {
		t.Run(string(mode), func(t *testing.T) {
			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			defer handler.StopCapture(capture)
			s := tokensign.NewSigner(keys, tokensigntest.EveryNamespace{}, func(string) map[tokensign.Kind]tokensign.Mode {
				return modes(mode)
			}, ts, handler, log.NewNoopLogger())

			for name, tc := range unverifiable {
				p, err := s.Verify(t.Context(), testKind, testNS, tc.token)
				if mode == tokensign.ModeOff {
					require.NoError(t, err, name)
					require.Equal(t, testPayload, p.Bytes(), name)
				} else {
					require.Error(t, err, name)
				}
			}
			for _, token := range malformed {
				_, err := s.Verify(t.Context(), testKind, testNS, token)
				require.ErrorIs(t, err, tokensign.ErrInvalidToken)
			}

			if mode == tokensign.ModeOff {
				var got []string
				for _, r := range capture.Snapshot()["tokensign_verify_requests"] {
					got = append(got, r.Tags["outcome"])
				}
				var want []string
				for _, tc := range unverifiable {
					want = append(want, tc.outcome)
				}
				want = append(want, "invalid", "invalid")
				require.ElementsMatch(t, want, got)
			}
		})
	}
}

func TestVerify_BoundToKindAndNamespace(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	s := tokensigntest.NewSigner(t, keys, modes(tokensign.ModeEnforce), nil)
	token, err := s.Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
	require.NoError(t, err)

	_, err = s.Verify(t.Context(), otherKind, testNS, token)
	require.ErrorIs(t, err, tokensign.ErrInvalidToken)
	_, err = s.Verify(t.Context(), testKind, otherNS, token)
	require.ErrorIs(t, err, tokensign.ErrInvalidToken)
}

func TestVerify_EveryEditIsRejected(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	s := tokensigntest.NewSigner(t, keys, modes(tokensign.ModeEnforce), nil)
	token, err := s.Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
	require.NoError(t, err)

	// Flip each bit after the marker in turn. No edited token may verify.
	for i := 1; i < len(token); i++ {
		for bit := range 8 {
			edited := bytes.Clone(token)
			edited[i] ^= 1 << bit
			_, err := s.Verify(t.Context(), testKind, testNS, edited)
			require.Error(t, err, "byte %d bit %d", i, bit)
		}
	}
	// Appending or truncating is an edit too.
	_, err = s.Verify(t.Context(), testKind, testNS, append(bytes.Clone(token), 0))
	require.ErrorIs(t, err, tokensign.ErrInvalidToken)
	_, err = s.Verify(t.Context(), testKind, testNS, token[:len(token)-1])
	require.ErrorIs(t, err, tokensign.ErrInvalidToken)
}

func TestVerify_Lifetime(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	ts := clock.NewEventTimeSource().Update(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	s := tokensigntest.NewSigner(t, keys, modes(tokensign.ModeEnforce), ts)
	start := ts.Now()

	token, err := s.Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{
		NotBefore: start.Add(time.Hour),
		ExpiresAt: start.Add(2 * time.Hour),
	})
	require.NoError(t, err)

	for _, tc := range []struct {
		name string
		at   time.Duration
		err  error
	}{
		{"well before start", 0, tokensign.ErrExpired},
		{"just outside skew before start", time.Hour - time.Minute - time.Second, tokensign.ErrExpired},
		{"within skew before start", time.Hour - 30*time.Second, nil},
		{"valid", 90 * time.Minute, nil},
		{"within skew after expiry", 2*time.Hour + 30*time.Second, nil},
		{"at expiry plus skew", 2*time.Hour + time.Minute, tokensign.ErrExpired},
		{"well after expiry", 3 * time.Hour, tokensign.ErrExpired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts.Update(start.Add(tc.at))
			_, err := s.Verify(t.Context(), testKind, testNS, token)
			if tc.err == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.err)
			}
		})
	}
}

func TestVerify_ZeroLifetimeNeverExpires(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	ts := clock.NewEventTimeSource().Update(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	s := tokensigntest.NewSigner(t, keys, modes(tokensign.ModeEnforce), ts)
	token, err := s.Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
	require.NoError(t, err)

	ts.Update(ts.Now().AddDate(100, 0, 0))
	_, err = s.Verify(t.Context(), testKind, testNS, token)
	require.NoError(t, err)
}

// Rotation: deliver K2 verify-only, switch, retire K1. No valid token is rejected until K1 is
// removed or revoked.
func TestVerify_Rotation(t *testing.T) {
	keys, k1 := tokensigntest.NewKeys(t)
	s := tokensigntest.NewSigner(t, keys, modes(tokensign.ModeEnforce), nil)
	sign := func() []byte {
		token, err := s.Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
		require.NoError(t, err)
		return token
	}
	verify := func(token []byte) error {
		_, err := s.Verify(t.Context(), testKind, testNS, token)
		return err
	}

	byK1 := sign()
	k2 := keys.AddKey(t, tokensign.KeyStateVerifyOnly)
	require.NoError(t, verify(byK1))

	keys.SetState(t, k1, tokensign.KeyStateVerifyOnly)
	keys.SetState(t, k2, tokensign.KeyStateActive)
	byK2 := sign()
	require.NoError(t, verify(byK1))
	require.NoError(t, verify(byK2))

	keys.SetState(t, k1, tokensign.KeyStateRevoked)
	require.ErrorIs(t, verify(byK1), tokensign.ErrKeyRevoked)
	require.NoError(t, verify(byK2))
}

func TestVerify_UnknownKeyIsRetryable(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	token, err := tokensigntest.NewSigner(t, keys, modes(tokensign.ModeEnforce), nil).
		Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
	require.NoError(t, err)

	elsewhere, _ := tokensigntest.NewKeys(t)
	_, err = tokensigntest.NewSigner(t, elsewhere, modes(tokensign.ModeEnforce), nil).
		Verify(t.Context(), testKind, testNS, token)
	require.ErrorIs(t, err, tokensign.ErrUnknownKey)
}

func TestNoKeyProvider(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	signed, err := tokensigntest.NewSigner(t, keys, modes(tokensign.ModeEnforce), nil).
		Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
	require.NoError(t, err)

	t.Run("sign mints unsigned", func(t *testing.T) {
		s := tokensigntest.NewSigner(t, nil, modes(tokensign.ModeSign), nil)
		token, err := s.Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
		require.NoError(t, err)
		require.Equal(t, testPayload, token)
	})
	t.Run("enforce fails rather than mint unsigned", func(t *testing.T) {
		s := tokensigntest.NewSigner(t, nil, modes(tokensign.ModeEnforce), nil)
		_, err := s.Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
		require.ErrorIs(t, err, tokensign.ErrUnknownKey)
	})
	t.Run("signed tokens are retryable", func(t *testing.T) {
		s := tokensigntest.NewSigner(t, nil, modes(tokensign.ModeVerify), nil)
		_, err := s.Verify(t.Context(), testKind, testNS, signed)
		require.ErrorIs(t, err, tokensign.ErrUnknownKey)
	})
	t.Run("off accepts signed tokens it cannot verify", func(t *testing.T) {
		s := tokensigntest.NewSigner(t, nil, modes(tokensign.ModeOff), nil)
		p, err := s.Verify(t.Context(), testKind, testNS, signed)
		require.NoError(t, err)
		require.Equal(t, testPayload, p.Bytes())
	})
}

type registry map[namespace.ID]error

func (r registry) GetNamespaceName(id namespace.ID) (namespace.Name, error) {
	if err, ok := r[id]; ok {
		return "", err
	}
	return namespace.Name("name-of-" + id), nil
}

func newSignerWithRegistry(t *testing.T, keys tokensign.KeyProvider, reg registry, handler metrics.Handler) tokensign.Signer {
	return tokensign.NewSigner(
		keys,
		reg,
		func(nsName string) map[tokensign.Kind]tokensign.Mode {
			require.Equal(t, "name-of-"+testNS, nsName, "mode must be read by namespace name")
			return modes(tokensign.ModeSign)
		},
		clock.NewRealTimeSource(),
		handler,
		log.NewNoopLogger(),
	)
}

func TestVerify_NamespaceNotHosted(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	token, err := tokensigntest.NewSigner(t, keys, modes(tokensign.ModeEnforce), nil).
		Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
	require.NoError(t, err)

	reg := registry{testNS: serviceerror.NewNamespaceNotFound(testNS)}
	s := newSignerWithRegistry(t, keys, reg, metrics.NoopMetricsHandler)
	// The same rejection as a bad signature, never the retryable ErrUnknownKey, for signed and
	// unsigned tokens alike. The registry's error is kept so a caller can report it.
	for _, tok := range [][]byte{token, testPayload} {
		_, err = s.Verify(t.Context(), testKind, testNS, tok)
		require.ErrorIs(t, err, tokensign.ErrInvalidToken)
		require.NotErrorIs(t, err, tokensign.ErrUnknownKey)
		var notFound *serviceerror.NamespaceNotFound
		require.ErrorAs(t, err, &notFound)
	}
	_, err = s.Verify(t.Context(), testKind, "", testPayload)
	require.ErrorIs(t, err, tokensign.ErrInvalidToken)

	// A transient registry error is passed through unchanged.
	unavailable := serviceerror.NewUnavailable("registry down")
	s = newSignerWithRegistry(t, keys, registry{testNS: unavailable}, metrics.NoopMetricsHandler)
	_, err = s.Verify(t.Context(), testKind, testNS, token)
	require.ErrorIs(t, err, unavailable)
}

func TestMetrics(t *testing.T) {
	keys, _ := tokensigntest.NewKeys(t)
	handler := metricstest.NewCaptureHandler()
	capture := handler.StartCapture()
	defer handler.StopCapture(capture)
	s := newSignerWithRegistry(t, keys, registry{}, handler)

	token, err := s.Sign(t.Context(), testKind, testNS, testPayload, tokensign.Lifetime{})
	require.NoError(t, err)
	_, err = s.Verify(t.Context(), testKind, testNS, token)
	require.NoError(t, err)
	_, err = s.Verify(t.Context(), testKind, testNS, testPayload)
	require.NoError(t, err)

	outcomes := func(name string) []string {
		var out []string
		for _, r := range capture.Snapshot()[name] {
			require.Equal(t, "name-of-"+testNS, r.Tags["namespace"])
			require.Equal(t, string(testKind), r.Tags["token_kind"])
			require.Equal(t, string(tokensign.ModeSign), r.Tags["token_signing_mode"])
			out = append(out, r.Tags["outcome"])
		}
		return out
	}
	require.Equal(t, []string{"signed"}, outcomes("tokensign_sign_requests"))
	require.Equal(t, []string{"signed", "unsigned"}, outcomes("tokensign_verify_requests"))
}

func TestToServiceError(t *testing.T) {
	var unavailable *serviceerror.Unavailable
	require.ErrorAs(t, tokensign.ToServiceError(tokensign.ErrUnknownKey), &unavailable)

	for _, err := range []error{tokensign.ErrInvalidToken, tokensign.ErrExpired, tokensign.ErrKeyRevoked} {
		var invalid *serviceerror.InvalidArgument
		require.ErrorAs(t, tokensign.ToServiceError(err), &invalid)
		require.Equal(t, "invalid token", invalid.Error())
	}

	other := errors.New("other")
	require.Equal(t, other, tokensign.ToServiceError(other))
	require.NoError(t, tokensign.ToServiceError(nil))
}

// A token minted by this release's format. If this test fails, the wire format or signature
// input changed, and tokens already handed out would stop verifying. Bump formatVersion
// instead, and keep verifying this version.
const knownToken = "000a34080112096b61742d6b65792d31220608a5aaf586072a0b6b6174207061796c6f616432106b61742d6e616d6573706163652d69641220092eb2cdda7524a449e77d871ac847728d63969912b5052fa186c2b6f166e133"

func TestVerify_KnownAnswer(t *testing.T) {
	keys := &tokensigntest.Keys{}
	keys.AddHMACKey(t, "kat-key-1", bytes.Repeat([]byte{0x42}, 32), tokensign.KeyStateActive)
	ts := clock.NewEventTimeSource().Update(time.Date(2029, 1, 1, 0, 0, 0, 0, time.UTC))
	s := tokensigntest.NewSigner(t, keys, map[tokensign.Kind]tokensign.Mode{"kat-kind": tokensign.ModeEnforce}, ts)

	token, err := hex.DecodeString(knownToken)
	require.NoError(t, err)
	p, err := s.Verify(t.Context(), "kat-kind", "kat-namespace-id", token)
	require.NoError(t, err)
	require.Equal(t, "kat payload", string(p.Bytes()))

	minted, err := s.Sign(t.Context(), "kat-kind", "kat-namespace-id", []byte("kat payload"),
		tokensign.Lifetime{ExpiresAt: time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)})
	require.NoError(t, err)
	require.Equal(t, knownToken, hex.EncodeToString(minted))

	ts.Update(time.Date(2030, 1, 2, 3, 5, 5, 0, time.UTC))
	_, err = s.Verify(t.Context(), "kat-kind", "kat-namespace-id", token)
	require.ErrorIs(t, err, tokensign.ErrExpired)
}
