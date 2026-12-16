package failpoint

import (
	"fmt"
	"slices"
	"strings"
	"sync"
)

var (
	keysMu       sync.Mutex
	declaredKeys = map[string]keyInfo{}
)

type keyKind uint8

const (
	kindUnknown keyKind = iota
	kindSwitch
	kindFault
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

func declare(name, description string, kind keyKind, opts []KeyOption) {
	keysMu.Lock()
	defer keysMu.Unlock()
	declareLocked(name, description, kind, opts)
}

// declareLocked declares a key, or a wrapper's name if kind is kindWrapper. It requires keysMu to be held.
func declareLocked(name, description string, kind keyKind, opts []KeyOption) {
	if name == "" {
		//nolint:forbidigo // an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	if strings.Contains(name, "*") {
		//nolint:forbidigo // a name with a wildcard cannot be named exactly by a rule
		panic(fmt.Sprintf("failpoint: key %q contains \"*\", which a rule reads as a pattern", name))
	}
	if description == "" {
		//nolint:forbidigo // an undocumented key is a programming error
		panic(fmt.Sprintf("failpoint: key %q has no description", name))
	}
	if existing, ok := declaredKeys[name]; ok {
		switch {
		case kind == kindWrapper && existing.kind == kindWrapper:
			//nolint:forbidigo // duplicate wrapper is a programming error
			panic(fmt.Sprintf("failpoint: duplicate wrapper %q", name))
		case kind == kindWrapper:
			//nolint:forbidigo // a wrapper name must be distinct from its keys and all other keys
			panic(fmt.Sprintf("failpoint: wrapper name %q is already a key", name))
		case existing.kind == kindWrapper:
			//nolint:forbidigo // a key and a wrapper sharing a name is a programming error
			panic(fmt.Sprintf("failpoint: key %q conflicts with a wrapper name", name))
		default:
			//nolint:forbidigo // duplicate key is a programming error
			panic(fmt.Sprintf("failpoint: duplicate key %q", name))
		}
	}
	info := keyInfo{description: description, kind: kind}
	for _, opt := range opts {
		opt(&info)
	}
	declaredKeys[name] = info
}

// lookupKey returns the declaration that name names, which is a wrapper's if name is a wrapper's name,
// or, if there is none, the sorted names of the declared keys.
func lookupKey(name string) (keyInfo, bool, []string) {
	keysMu.Lock()
	defer keysMu.Unlock()
	if info, ok := declaredKeys[name]; ok {
		return info, true, nil
	}
	var names []string
	for name, info := range declaredKeys {
		if info.kind != kindWrapper {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return keyInfo{}, false, names
}
