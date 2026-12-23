package tokensigntest_test

import (
	"testing"

	"go.temporal.io/server/common/tokensign"
	"go.temporal.io/server/common/tokensign/tokensigntest"
)

func TestKeys(t *testing.T) {
	tokensigntest.RunProviderSuite(t, func(t *testing.T, specs []tokensigntest.KeySpec) tokensign.KeyProvider {
		k := &tokensigntest.Keys{}
		for _, s := range specs {
			k.AddHMACKey(t, s.ID, s.Secret, s.State)
		}
		return k
	})
}
