package set

import (
	"errors"
	"fmt"
	"reflect"

	"go.temporal.io/server/chasm"
	setpb "go.temporal.io/server/chasm/lib/set/gen/setpb/v1"
	"google.golang.org/protobuf/encoding/protowire"
)

// Value is a type that a Set can store: a Go primitive type other than floating-point and complex numbers, whose
// equality is unreliable because NaN is not equal to itself, and uintptr.
type Value interface {
	bool | string | int | int8 | int16 | int32 | int64 | uint | uint8 | uint16 | uint32 | uint64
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

// encode returns the bytes stored for value: a string's bytes, one byte for a bool, and a varint for an integer.
func encode[K comparable](value K) ([]byte, error) {
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.String:
		return []byte(v.String()), nil
	case reflect.Bool:
		if v.Bool() {
			return []byte{1}, nil
		}
		return []byte{0}, nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return protowire.AppendVarint(nil, protowire.EncodeZigZag(v.Int())), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return protowire.AppendVarint(nil, v.Uint()), nil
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
	case reflect.Bool:
		if len(data) != 1 || data[0] > 1 {
			return value, invalidValueError(value)
		}
		v.SetBool(data[0] == 1)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := decodeVarint(data)
		i := protowire.DecodeZigZag(n)
		if err != nil || v.OverflowInt(i) {
			return value, invalidValueError(value)
		}
		v.SetInt(i)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := decodeVarint(data)
		if err != nil || v.OverflowUint(n) {
			return value, invalidValueError(value)
		}
		v.SetUint(n)
	default:
		return value, fmt.Errorf("set values of type %T are not supported", value)
	}
	return value, nil
}

func decodeVarint(data []byte) (uint64, error) {
	n, length := protowire.ConsumeVarint(data)
	if length != len(data) {
		return 0, errors.New("invalid varint")
	}
	return n, nil
}

func invalidValueError(value any) error {
	return fmt.Errorf("stored set value is not a valid %T", value)
}
