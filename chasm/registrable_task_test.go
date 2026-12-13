package chasm

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTaskDataType(t *testing.T) {
	type wrapper struct {
		Data *protoMessageType
		Aux  string
	}
	testCases := []struct {
		name     string
		goType   reflect.Type
		expected reflect.Type
		ok       bool
	}{
		{"proto pointer", reflect.TypeFor[*protoMessageType](), reflect.TypeFor[*protoMessageType](), true},
		{"struct with proto field", reflect.TypeFor[wrapper](), reflect.TypeFor[*protoMessageType](), true},
		{"pointer to struct with proto field", reflect.TypeFor[*wrapper](), reflect.TypeFor[*protoMessageType](), true},
		{"empty struct", reflect.TypeFor[struct{}](), nil, false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := (&RegistrableTask{goType: tc.goType}).TaskDataType()
			require.Equal(t, tc.ok, ok)
			require.Equal(t, tc.expected, got)
		})
	}
}
