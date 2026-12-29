package set

import (
	"fmt"
	"maps"
	"reflect"
	"slices"

	"go.temporal.io/server/chasm"
	setpb "go.temporal.io/server/chasm/lib/set/gen/setpb/v1"
)

type Mutation[K comparable] struct {
	Add    []K
	Remove []K
}

func (m Mutation[K]) IsEmpty() bool {
	return len(m.Add) == 0 && len(m.Remove) == 0
}

// Set is an unordered collection of values. Modify the set by applying a mutation,
// which is a batch of add/remove deltas.
type Set[K comparable] interface {
	chasm.Component

	Update(ctx chasm.MutableContext, mutation Mutation[K]) error
	Read(ctx chasm.Context) ([]K, error)
}

type set[K comparable] struct {
	chasm.UnimplementedComponent
	*setpb.SetState
}

func NewStringSet() Set[string] {
	return newSet[string]()
}

func newSet[K comparable]() *set[K] {
	return &set[K]{SetState: &setpb.SetState{}}
}

func (s *set[K]) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
}

// Update applies a batch of additions and removals to the set. Adding an existing value
// or removing an absent value has no effect. A value in both lists is removed.
func (s *set[K]) Update(_ chasm.MutableContext, mutation Mutation[K]) error {
	if mutation.IsEmpty() {
		return nil
	}

	values := make(map[K][]byte, len(s.Values)+len(mutation.Add))

	for _, data := range s.Values {
		value, err := decode[K](data)
		if err != nil {
			return err
		}
		values[value] = data
	}

	for _, value := range mutation.Add {
		data, err := encode(value)
		if err != nil {
			return err
		}
		values[value] = data
	}

	for _, value := range mutation.Remove {
		delete(values, value)
	}

	s.Values = slices.Collect(maps.Values(values))

	return nil
}

// Read fetches the values stored in the set.
func (s *set[K]) Read(_ chasm.Context) ([]K, error) {
	values := make([]K, len(s.Values))

	for i, data := range s.Values {
		value, err := decode[K](data)
		if err != nil {
			return nil, err
		}
		values[i] = value
	}

	return values, nil
}

// encode returns the bytes stored for value.
func encode[K comparable](value K) ([]byte, error) {
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.String:
		return []byte(v.String()), nil
	default:
		return nil, fmt.Errorf("set values of type %T are not supported", value)
	}
}

// decode returns the value stored as data.
func decode[K comparable](data []byte) (K, error) {
	var value K
	v := reflect.ValueOf(&value).Elem()
	switch v.Kind() {
	case reflect.String:
		v.SetString(string(data))
	default:
		return value, fmt.Errorf("set values of type %T are not supported", value)
	}
	return value, nil
}
