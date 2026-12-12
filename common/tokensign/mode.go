package tokensign

import (
	"fmt"
	"strings"

	"go.temporal.io/server/common/dynamicconfig"
)

// Mode is a token kind's rollout stage. Each kind moves forward one mode at a time.
//
// Every mode accepts a valid signed token, so moving a kind back to any earlier mode never
// rejects a token that the later mode minted. Only [ModeEnforce] rejects unsigned tokens.
//
// Before a kind moves to [ModeSign], and again before [ModeEnforce], the
// tokensign_signing_key_missing metric must be zero for it: with no active key, ModeSign
// quietly mints unsigned tokens, and ModeEnforce cannot mint at all.
type Mode string

const (
	// ModeOff mints unsigned tokens. This is the default.
	//
	// It still checks signed tokens and counts the result, but accepts a well-formed signed
	// token even when verification fails (a bad signature, or an unknown, revoked, or expired
	// key): it accepts unsigned tokens anyway, so rejecting those would protect nothing. That
	// makes ModeOff the escape hatch for key problems. A malformed token is still rejected.
	ModeOff Mode = "off"
	// ModeVerify mints unsigned tokens, rejects signed tokens that fail verification, and
	// reports, through a metric and a log, any namespace with no active key. A kind moves to
	// [ModeSign] once every cluster the namespace can reach is in ModeVerify with keys loaded,
	// shown by tokensign_signing_key_missing holding at zero.
	ModeVerify Mode = "verify"
	// ModeSign mints signed tokens and still accepts unsigned ones, counting them. With no
	// active key it mints unsigned rather than fail, favoring reliability, and reports the
	// missing key. A kind moves to [ModeEnforce] once both the unsigned count and
	// tokensign_signing_key_missing hold at zero.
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
sign, or enforce. A kind that is not listed is considered "off". Every mode accepts valid signed
tokens, so moving a kind back to an earlier mode is always safe; "off" also accepts signed tokens
that fail verification. Moving forward is safe only once every cluster the namespace can reach is
ready for the next mode, and only while tokensign_signing_key_missing is zero for the kind. An invalid mode name makes the whole value invalid,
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
