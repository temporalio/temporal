package tokensign

import (
	"fmt"
	"strings"

	"go.temporal.io/server/common/dynamicconfig"
)

// Mode is a token kind's rollout stage. Each kind moves forward one mode at a time.
//
// Every mode verifies a signed token, so moving a kind back to any earlier mode never rejects a
// token that the later mode minted. Only [ModeEnforce] rejects unsigned tokens.
type Mode string

const (
	// ModeOff mints unsigned tokens. It still verifies signed ones, so a kind can be rolled back
	// from any mode. This is the default.
	ModeOff Mode = "off"
	// ModeVerify mints unsigned tokens and reports, through a metric and a log, any namespace
	// with no active key. A kind moves to [ModeSign] once every cluster the namespace can reach
	// is in ModeVerify with keys loaded.
	ModeVerify Mode = "verify"
	// ModeSign mints signed tokens and still accepts unsigned ones, counting them. A kind moves
	// to [ModeEnforce] once that count holds at zero. With no active key it mints unsigned.
	ModeSign Mode = "sign"
	// ModeEnforce mints signed tokens and rejects unsigned ones. With no active key, Sign fails
	// rather than mint an unsigned token.
	ModeEnforce Mode = "enforce"
)

var allModes = []Mode{ModeOff, ModeVerify, ModeSign, ModeEnforce}

// signs reports whether tokens are minted signed in this mode.
func (m Mode) signs() bool { return m == ModeSign || m == ModeEnforce }

// ParseMode parses a mode name, ignoring case.
func ParseMode(s string) (Mode, error) {
	for _, m := range allModes {
		if strings.EqualFold(s, string(m)) {
			return m, nil
		}
	}
	return "", fmt.Errorf("tokensign: unknown mode %q, want off, verify, sign, or enforce", s)
}

// ModeSetting holds each token kind's [Mode], per namespace. A kind missing from the map is in
// [ModeOff].
var ModeSetting = dynamicconfig.NewNamespaceTypedSettingWithConverter(
	"tokensign.mode",
	convertModes,
	map[Kind]Mode(nil),
	`Maps each token kind to its signing rollout mode for a namespace: off, verify,
sign, or enforce. A kind that is not listed is considered "off". Every mode verifies signed tokens, so moving a
kind back to an earlier mode is always safe; moving forward is safe only once every cluster the
namespace can reach is ready for the next mode. An invalid mode name makes the whole value invalid,
and every kind falls back to off. Example: {"nexus-callback": "verify"}.`,
)

func convertModes(v any) (map[Kind]Mode, error) {
	if v == nil {
		return nil, nil
	}
	in, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("tokensign: mode setting must be a map of token kind to mode, got %T", v)
	}
	out := make(map[Kind]Mode, len(in))
	for kind, raw := range in {
		s, ok := raw.(string)
		if !ok {
			return nil, fmt.Errorf("tokensign: mode for kind %q must be a string, got %T", kind, raw)
		}
		m, err := ParseMode(s)
		if err != nil {
			return nil, fmt.Errorf("kind %q: %w", kind, err)
		}
		out[Kind(kind)] = m
	}
	return out, nil
}
