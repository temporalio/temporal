package tokensign

import (
	"errors"
	"fmt"
	"strings"
)

// KeyState is where a key is in its rotation.
type KeyState int

const (
	// KeyStateUnknown is the zero value: a state that was never set or could not be parsed. A
	// keyring rejects it, so a key can never end up in a state by accident.
	KeyStateUnknown KeyState = iota
	// KeyStateActive keys sign and verify. A keyring has at most one.
	KeyStateActive
	// KeyStateVerifyOnly keys only verify: a key being delivered before it signs, or one being
	// retired while the tokens it signed are still in use.
	KeyStateVerifyOnly
	// KeyStateRevoked keys verify nothing. Their tokens fail with [ErrKeyRevoked].
	KeyStateRevoked
)

var keyStateNames = map[KeyState]string{
	KeyStateActive:     "active",
	KeyStateVerifyOnly: "verify-only",
	KeyStateRevoked:    "revoked",
}

// valid reports whether s is one of the named states. [KeyStateUnknown] is not.
func (s KeyState) valid() bool {
	_, ok := keyStateNames[s]
	return ok
}

func (s KeyState) String() string {
	if n, ok := keyStateNames[s]; ok {
		return n
	}
	return fmt.Sprintf("KeyState(%d)", int(s))
}

// ParseKeyState parses the names returned by [KeyState.String], ignoring case.
func ParseKeyState(s string) (KeyState, error) {
	for state, name := range keyStateNames {
		if strings.EqualFold(s, name) {
			return state, nil
		}
	}
	return KeyStateUnknown, fmt.Errorf("tokensign: unknown key state %q, want active, verify-only, or revoked", s)
}

// KeyringEntry is one key in a [Keyring].
type KeyringEntry struct {
	Key   SigningKey
	State KeyState
}

// Keyring is an immutable set of keys that answers [KeyProvider] lookups. Providers that load
// keys from somewhere build a new Keyring on each load and swap it in.
type Keyring struct {
	entries map[string]KeyringEntry
	active  SigningKey
}

// NewKeyring validates entries: each needs a key and a known state, IDs must be unique, and
// at most one key may be active. An empty keyring is valid and signs nothing.
func NewKeyring(entries ...KeyringEntry) (*Keyring, error) {
	kr := &Keyring{entries: make(map[string]KeyringEntry, len(entries))}
	for _, e := range entries {
		if e.Key == nil {
			return nil, errors.New("tokensign: keyring entry has no key")
		}
		id := e.Key.ID()
		if !e.State.valid() {
			return nil, fmt.Errorf("tokensign: key %q has invalid state %v", id, e.State)
		}
		if _, dup := kr.entries[id]; dup {
			return nil, fmt.Errorf("tokensign: duplicate key ID %q", id)
		}
		if e.State == KeyStateActive {
			if kr.active != nil {
				return nil, fmt.Errorf("tokensign: keys %q and %q are both active, want at most one", kr.active.ID(), id)
			}
			kr.active = e.Key
		}
		kr.entries[id] = e
	}
	return kr, nil
}

// SigningKey returns the active key, or [ErrUnknownKey] if there is none.
func (kr *Keyring) SigningKey() (SigningKey, error) {
	if kr == nil || kr.active == nil {
		return nil, ErrUnknownKey
	}
	return kr.active, nil
}

// VerifyingKey returns the key with the given ID if it is active or verify-only,
// [ErrKeyRevoked] if it is revoked, and [ErrUnknownKey] if the keyring does not hold it.
func (kr *Keyring) VerifyingKey(keyID string) (VerifyingKey, error) {
	if kr == nil {
		return nil, ErrUnknownKey
	}
	e, ok := kr.entries[keyID]
	if !ok {
		return nil, ErrUnknownKey
	}
	if e.State == KeyStateRevoked {
		return nil, ErrKeyRevoked
	}
	return e.Key, nil
}

// States returns each key ID's state, for logging which keys a process holds. It never
// includes key material.
func (kr *Keyring) States() map[string]KeyState {
	out := make(map[string]KeyState, len(kr.entries))
	for id, e := range kr.entries {
		out[id] = e.State
	}
	return out
}
