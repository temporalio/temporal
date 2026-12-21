package set

import (
	"slices"

	"go.temporal.io/server/chasm"
	setpb "go.temporal.io/server/chasm/lib/set/gen/setpb/v1"
	"google.golang.org/protobuf/proto"
)

type Mutation[E any] struct {
	Add    []E
	Remove []E
}

func (m Mutation[E]) IsEmpty() bool {
	return len(m.Add) == 0 && len(m.Remove) == 0
}

// KeyFunc returns the key that identifies an element. Pass the same KeyFunc to every Update of a set.
type KeyFunc[E any, K comparable] func(E) K

// Set is a CHASM component holding elements with unique keys, in the order they were added. Adding
// an element whose key is present is a no-op, and a key in both Add and Remove ends up absent.
type Set[E proto.Message, K comparable] interface {
	chasm.Component

	Update(ctx chasm.MutableContext, mutation Mutation[E], key KeyFunc[E, K]) error
	Read(ctx chasm.Context) ([]E, error)
}

// SetImpl stores every element in one node, so each change rewrites the whole set.
type SetImpl[E proto.Message, K comparable] struct {
	chasm.UnimplementedComponent
	*setpb.SetState
}

func NewSet[E proto.Message, K comparable]() Set[E, K] {
	return &SetImpl[E, K]{SetState: &setpb.SetState{}}
}

func (s *SetImpl[E, K]) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
}

func (s *SetImpl[E, K]) Update(ctx chasm.MutableContext, mutation Mutation[E], key KeyFunc[E, K]) error {
	current, err := s.Read(ctx)
	if err != nil {
		return err
	}
	removed := make(map[K]bool, len(mutation.Remove))
	for _, element := range mutation.Remove {
		removed[key(element)] = true
	}

	kept := make(map[K]bool, len(current)+len(mutation.Add))
	var elements [][]byte
	for _, element := range slices.Concat(current, mutation.Add) {
		k := key(element)
		if removed[k] || kept[k] {
			continue
		}
		kept[k] = true
		data, err := proto.Marshal(element)
		if err != nil {
			return err
		}
		elements = append(elements, data)
	}
	s.Elements = elements
	return nil
}

func (s *SetImpl[E, K]) Read(_ chasm.Context) ([]E, error) {
	elements := make([]E, len(s.Elements))
	for i, data := range s.Elements {
		var zero E
		element := zero.ProtoReflect().New().Interface().(E)
		if err := proto.Unmarshal(data, element); err != nil {
			return nil, err
		}
		elements[i] = element
	}
	return elements, nil
}
