package tokensign_test

import (
	"bytes"
	"testing"
	"time"

	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/tokensign"
	"go.temporal.io/server/common/tokensign/tokensigntest"
)

// FuzzVerify checks that Verify never panics, and that the only signed tokens it accepts are
// the exact ones the signer minted.
func FuzzVerify(f *testing.F) {
	keys := &tokensigntest.Keys{}
	keys.AddHMACKey(f, "fuzz-key", bytes.Repeat([]byte{1}, tokensign.MinHMACSecretLen), tokensign.KeyStateActive)
	ts := clock.NewEventTimeSource().Update(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	s := tokensigntest.NewSigner(f, keys, modes(tokensign.ModeSign), ts)

	var minted [][]byte
	for _, life := range []tokensign.Lifetime{
		{},
		{ExpiresAt: ts.Now().Add(time.Hour)},
		{NotBefore: ts.Now().Add(-time.Hour), ExpiresAt: ts.Now().Add(time.Hour)},
	} {
		token, err := s.Sign(f.Context(), testKind, testNS, testPayload, life)
		if err != nil {
			f.Fatal(err)
		}
		minted = append(minted, token)
		f.Add(token)
	}
	f.Add([]byte{0})
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, token []byte) {
		p, err := s.Verify(t.Context(), testKind, testNS, token)
		if err != nil || !tokensign.IsSigned(token) {
			return
		}
		for _, m := range minted {
			if bytes.Equal(m, token) {
				if !bytes.Equal(p.Bytes(), testPayload) {
					t.Fatalf("minted token verified with payload %q", p.Bytes())
				}
				return
			}
		}
		t.Fatalf("Verify accepted a signed token that was never minted: %x", token)
	})
}
