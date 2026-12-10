package failpoint

import (
	"fmt"
	"maps"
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
	keysMu.Lock()
	defer keysMu.Unlock()
	if _, ok := declaredKeys[name]; ok {
		//nolint:forbidigo // duplicate key is a programming error
		panic(fmt.Sprintf("failpoint: duplicate key %q", name))
	}
	info := keyInfo{description: description, kind: kind}
	for _, opt := range opts {
		opt(&info)
	}
	declaredKeys[name] = info
}

// lookupKey returns the declaration of the key that name names, or, if there is none, the sorted
// names of the declared keys.
func lookupKey(name string) (keyInfo, bool, []string) {
	keysMu.Lock()
	defer keysMu.Unlock()
	if info, ok := declaredKeys[name]; ok {
		return info, true, nil
	}
	return keyInfo{}, false, slices.Sorted(maps.Keys(declaredKeys))
}
