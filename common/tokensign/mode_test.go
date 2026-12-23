package tokensign_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/tokensign"
)

func modeSetting(value any) map[tokensign.Kind]tokensign.Mode {
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		tokensign.ModeSetting.Key(): []dynamicconfig.ConstrainedValue{{
			Constraints: dynamicconfig.Constraints{Namespace: "ns"},
			Value:       value,
		}},
	}, log.NewNoopLogger())
	return tokensign.ModeSetting.Get(dc)("ns")
}

func TestModeSetting(t *testing.T) {
	require.Empty(t, tokensign.ModeSetting.Get(dynamicconfig.NewNoopCollection())("ns"))

	require.Equal(t,
		map[tokensign.Kind]tokensign.Mode{"a": tokensign.ModeVerify, "b": tokensign.ModeEnforce},
		modeSetting(map[string]any{"a": "verify", "b": "ENFORCE"}))

	// One bad entry invalidates the value, so every kind falls back to off.
	require.Empty(t, modeSetting(map[string]any{"a": "verify", "b": "enforced"}))
	require.Empty(t, modeSetting(map[string]any{"a": 1}))
	require.Empty(t, modeSetting("verify"))
}

func TestParseMode(t *testing.T) {
	for _, m := range []tokensign.Mode{tokensign.ModeOff, tokensign.ModeVerify, tokensign.ModeSign, tokensign.ModeEnforce} {
		got, err := tokensign.ParseMode(string(m))
		require.NoError(t, err)
		require.Equal(t, m, got)
	}
	_, err := tokensign.ParseMode("")
	require.Error(t, err)
}
