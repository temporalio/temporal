package set

import (
	"fmt"
	"reflect"

	"go.temporal.io/server/chasm"
	setpb "go.temporal.io/server/chasm/lib/set/gen/setpb/v1"
)

// Value is a type that a Set can store. Only strings are supported for now. To support another type, add it here,
// convert it in encode and decode, and register its set type in the library.
type Value interface {
	string
}

type Mutation[K comparable] struct {
	Add    []K
	Remove []K
}

func (m Mutation[K]) IsEmpty() bool {
	return len(m.Add) == 0 && len(m.Remove) == 0
}

// Set is a CHASM component holding unique values. Update is idempotent, and a value in both Add and
// Remove of one mutation ends up absent. Read returns values in the order they were first added.
type Set[K comparable] interface {
	chasm.Component

	Update(ctx chasm.MutableContext, mutation Mutation[K]) error
	Read(ctx chasm.Context) ([]K, error)
}

var _ Set[string] = (*set[string])(nil)

// set stores every value in one node, so each change rewrites the whole set.
type set[K comparable] struct {
	chasm.UnimplementedComponent
	*setpb.SetState
}

// New returns an empty set. The library registers a set type for every Value type.
func New[K Value]() Set[K] {
	return newSet[K]()
}

func newSet[K comparable]() *set[K] {
	return &set[K]{SetState: &setpb.SetState{}}
}

func (s *set[K]) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
}

func (s *set[K]) Update(_ chasm.MutableContext, mutation Mutation[K]) error {
	removed := make(map[K]struct{}, len(mutation.Remove))
	for _, value := range mutation.Remove {
		removed[value] = struct{}{}
	}
	kept := make(map[K]struct{}, len(s.Values)+len(mutation.Add))
	values := make([][]byte, 0, len(s.Values)+len(mutation.Add))
	keep := func(value K, data []byte) {
		if _, ok := removed[value]; ok {
			return
		}
		if _, ok := kept[value]; ok {
			return
		}
		kept[value] = struct{}{}
		values = append(values, data)
	}
	for _, data := range s.Values {
		value, err := decode[K](data)
		if err != nil {
			return err
		}
		keep(value, data)
	}
	for _, value := range mutation.Add {
		data, err := encode(value)
		if err != nil {
			return err
		}
		keep(value, data)
	}
	s.Values = values
	return nil
}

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
