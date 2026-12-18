package failpoint

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
)

const declaredNamePattern = `^[a-z0-9_]+(\.[a-z0-9_]+)*$`

var (
	validDeclaredName = regexp.MustCompile(declaredNamePattern)
	keysMu            sync.Mutex
	declaredKeys      = map[string]keyInfo{}
)

type keyKind uint8

const (
	kindUnknown keyKind = iota
	kindSwitch
	kindFault
	// kindValue is a key that injects a value of its own type. It exists in the process only: no request
	// can name a type, so it is not listed and no rule can fire it.
	kindValue
	// kindWrapper is the name of a wrapper. It is no key: a rule cannot name it, only the keys under it.
	kindWrapper
)

type keyInfo struct {
	description string
	kind        keyKind
	exactOnly   bool
}

// KeyOption changes how a key is declared.
type KeyOption func(*keyInfo)

// ExactOnly declares a key that only a rule naming it exactly fires. Use it for a key whose firing
// is not legal behavior of the production code, such as a planted bug or a test's synchronization
// point, so that no pattern, however broad, can fire it by accident. A failpoint that a test
// registers fires it as any other.
func ExactOnly(info *keyInfo) {
	info.exactOnly = true
}

// KeyClass distinguishes keys declared with ExactOnly.
type KeyClass uint8

const (
	// KeyClassWildcard is the default class for keys eligible for wildcard rules.
	KeyClassWildcard KeyClass = iota
	KeyClassExactOnly
)

// KeyKind distinguishes declared switches from fault keys.
type KeyKind keyKind

const (
	KeyKindSwitch = KeyKind(kindSwitch)
	KeyKindFault  = KeyKind(kindFault)
)

func (k KeyKind) String() string {
	switch k {
	case KeyKindSwitch:
		return "switch"
	case KeyKindFault:
		return "fault"
	default:
		return "unknown"
	}
}

// KeyInfo describes a declared key.
type KeyInfo struct {
	Name        string
	Description string
	Class       KeyClass
	Kind        KeyKind
	// Switch is set for KeyKindSwitch and zero otherwise.
	Switch Switch
	// Fault is set for KeyKindFault and zero otherwise.
	Fault FaultKey
}

// Keys returns the declared keys sorted by name.
func Keys() []KeyInfo {
	keysMu.Lock()
	defer keysMu.Unlock()
	keys := make([]KeyInfo, 0, len(declaredKeys))
	for _, name := range slices.Sorted(maps.Keys(declaredKeys)) {
		if info := declaredKeys[name]; info.kind != kindWrapper && info.kind != kindValue {
			keys = append(keys, info.public(name))
		}
	}
	return keys
}

// LookupKey returns the declaration and typed key for name.
func LookupKey(name string) (KeyInfo, bool) {
	keysMu.Lock()
	defer keysMu.Unlock()
	info, ok := declaredKeys[name]
	if !ok || info.kind == kindWrapper || info.kind == kindValue {
		return KeyInfo{}, false
	}
	return info.public(name), true
}

func (info keyInfo) public(name string) KeyInfo {
	key := KeyInfo{Name: name, Description: info.description, Kind: KeyKind(info.kind)}
	if info.exactOnly {
		key.Class = KeyClassExactOnly
	}
	switch info.kind {
	case kindSwitch:
		key.Switch = Switch{keyBase{name: name, description: info.description}}
	case kindFault:
		key.Fault = FaultKey{keyBase{name: name, description: info.description}}
	default:
	}
	return key
}

func declare(name, description string, kind keyKind, opts []KeyOption) {
	keysMu.Lock()
	defer keysMu.Unlock()
	validateKeyLocked(name, description, kind, nil)
	declaredKeys[name] = newKeyInfo(description, kind, opts)
}

// validateKeyLocked validates a key, or a wrapper's name if kind is kindWrapper. It requires keysMu to be held.
func validateKeyLocked(name, description string, kind keyKind, pending map[string]keyKind) {
	if name == "" {
		//nolint:forbidigo // an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	if strings.Contains(name, "*") {
		//nolint:forbidigo // a name with a wildcard cannot be named exactly by a rule
		panic(fmt.Sprintf("failpoint: key %q contains \"*\", which a rule reads as a pattern", name))
	}
	if !validDeclaredName.MatchString(name) {
		//nolint:forbidigo // an invalid key name is a programming error
		panic(fmt.Sprintf("failpoint: key %q must be lowercase and dot-separated (%s)", name, declaredNamePattern))
	}
	if description == "" {
		//nolint:forbidigo // an undocumented key is a programming error
		panic(fmt.Sprintf("failpoint: key %q has no description", name))
	}
	existingKind, exists := pending[name]
	if existing, ok := declaredKeys[name]; ok {
		existingKind, exists = existing.kind, true
	}
	if exists {
		switch {
		case kind == kindWrapper && existingKind == kindWrapper:
			//nolint:forbidigo // duplicate wrapper is a programming error
			panic(fmt.Sprintf("failpoint: duplicate wrapper %q", name))
		case kind == kindWrapper:
			//nolint:forbidigo // a wrapper name must be distinct from its keys and all other keys
			panic(fmt.Sprintf("failpoint: wrapper name %q is already a key", name))
		case existingKind == kindWrapper:
			//nolint:forbidigo // a key and a wrapper sharing a name is a programming error
			panic(fmt.Sprintf("failpoint: key %q conflicts with a wrapper name", name))
		default:
			//nolint:forbidigo // duplicate key is a programming error
			panic(fmt.Sprintf("failpoint: duplicate key %q", name))
		}
	}
}

func newKeyInfo(description string, kind keyKind, opts []KeyOption) keyInfo {
	info := keyInfo{description: description, kind: kind}
	for _, opt := range opts {
		opt(&info)
	}
	return info
}

// lookupKey returns the declaration that name names, which is a wrapper's if name is a wrapper's name,
// or, if there is none, the sorted names of the declared keys and any case-insensitive match.
func lookupKey(name string) (keyInfo, bool, []string, string) {
	keysMu.Lock()
	defer keysMu.Unlock()
	// A value key exists in the process only, so to a rule it does not exist.
	if info, ok := declaredKeys[name]; ok && info.kind != kindValue {
		return info, true, nil, ""
	}
	var names []string
	var caseMatch string
	for candidate, info := range declaredKeys {
		if info.kind != kindValue && strings.EqualFold(name, candidate) {
			caseMatch = candidate
		}
		if info.kind != kindWrapper && info.kind != kindValue {
			names = append(names, candidate)
		}
	}
	slices.Sort(names)
	return keyInfo{}, false, names, caseMatch
}
