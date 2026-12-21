package set

import (
	"maps"
	"slices"

	"go.temporal.io/server/chasm"
	setpb "go.temporal.io/server/chasm/lib/set/gen/setpb/v1"
	"go.temporal.io/server/common/util"
)

type Mutation[K comparable] struct {
	Add    []K
	Remove []K
}

func (m Mutation[K]) IsEmpty() bool {
	return len(m.Add) == 0 && len(m.Remove) == 0
}

type KeyFunc[E any, K comparable] func(E) K

func (key KeyFunc[E, K]) Mutation(add, remove []E) Mutation[K] {
	return Mutation[K]{
		Add:    util.MapSlice(add, key),
		Remove: util.MapSlice(remove, key),
	}
}

// Set is a CHASM component holding unique keys. Update is idempotent, and a key in both Add and
// Remove of one mutation ends up absent. Read returns keys in ascending byte order.
type Set[K comparable] interface {
	chasm.Component

	Update(ctx chasm.MutableContext, mutation Mutation[K]) error
	Read(ctx chasm.Context) ([]K, error)
}

var _ Set[string] = (*stringSet)(nil)

// stringSet stores every key in one node, so each change rewrites the whole set.
type stringSet struct {
	chasm.UnimplementedComponent
	*setpb.StringSetState
}

func NewStringSet() Set[string] {
	return newStringSet()
}

func newStringSet() *stringSet {
	return &stringSet{StringSetState: &setpb.StringSetState{}}
}

func (s *stringSet) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
}

func (s *stringSet) Update(_ chasm.MutableContext, mutation Mutation[string]) error {
	if mutation.IsEmpty() {
		return nil
	}
	keys := make(map[string]struct{}, len(s.Keys)+len(mutation.Add))
	for _, key := range s.Keys {
		keys[string(key)] = struct{}{}
	}
	for _, key := range mutation.Add {
		keys[key] = struct{}{}
	}
	for _, key := range mutation.Remove {
		delete(keys, key)
	}
	sorted := slices.Sorted(maps.Keys(keys))
	if slices.EqualFunc(s.Keys, sorted, func(a []byte, b string) bool { return string(a) == b }) {
		return nil
	}
	s.Keys = make([][]byte, len(sorted))
	for i, key := range sorted {
		s.Keys[i] = []byte(key)
	}
	return nil
}

func (s *stringSet) Read(_ chasm.Context) ([]string, error) {
	keys := make([]string, len(s.Keys))
	for i, key := range s.Keys {
		keys[i] = string(key)
	}
	return keys, nil
}
