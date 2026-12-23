package set

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/chasm"
	setpb "go.temporal.io/server/chasm/lib/set/gen/setpb/v1"
	"google.golang.org/protobuf/proto"
)

func TestStringSetUpdate(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		initial  []string
		mutation Mutation[string]
		expected []string
	}{
		{
			name:     "add to empty set",
			mutation: Mutation[string]{Add: []string{"b", "a"}},
			expected: []string{"b", "a"},
		},
		{
			name:     "keep insertion order",
			initial:  []string{"c", "a", "b"},
			mutation: Mutation[string]{Add: []string{"d"}, Remove: []string{"a"}},
			expected: []string{"c", "b", "d"},
		},
		{
			name:     "add present key",
			initial:  []string{"a"},
			mutation: Mutation[string]{Add: []string{"a", "a", "b"}},
			expected: []string{"a", "b"},
		},
		{
			name:     "remove present key",
			initial:  []string{"a", "b"},
			mutation: Mutation[string]{Remove: []string{"a"}},
			expected: []string{"b"},
		},
		{
			name:     "remove absent key",
			initial:  []string{"a"},
			mutation: Mutation[string]{Remove: []string{"b"}},
			expected: []string{"a"},
		},
		{
			name:     "remove wins over add for absent key",
			mutation: Mutation[string]{Add: []string{"a", "b"}, Remove: []string{"a"}},
			expected: []string{"b"},
		},
		{
			name:     "remove wins over add for present key",
			initial:  []string{"a"},
			mutation: Mutation[string]{Add: []string{"a"}, Remove: []string{"a"}},
			expected: []string{},
		},
		{
			name:     "empty mutation",
			initial:  []string{"a"},
			expected: []string{"a"},
		},
		{
			name:     "empty mutation on empty set",
			expected: []string{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := &chasm.MockMutableContext{}
			s := NewStringSet()
			require.NoError(t, s.Update(ctx, Mutation[string]{Add: tc.initial}))

			require.NoError(t, s.Update(ctx, tc.mutation))
			values, err := s.Read(ctx)
			require.NoError(t, err)
			require.Equal(t, tc.expected, values)

			require.NoError(t, s.Update(ctx, tc.mutation))
			values, err = s.Read(ctx)
			require.NoError(t, err)
			require.Equal(t, tc.expected, values)
		})
	}
}

func TestStringSetPersistsArbitraryBytes(t *testing.T) {
	t.Parallel()
	ctx := &chasm.MockMutableContext{}
	s := newSet[string]()
	require.NoError(t, s.Update(ctx, Mutation[string]{Add: []string{"\xff\xfe", "\x00\x01"}}))

	blob, err := proto.Marshal(s.SetState)
	require.NoError(t, err)
	decoded := &set[string]{SetState: &setpb.SetState{}}
	require.NoError(t, proto.Unmarshal(blob, decoded.SetState))
	read, err := decoded.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"\xff\xfe", "\x00\x01"}, read)

	require.NoError(t, decoded.Update(ctx, Mutation[string]{Remove: []string{"\xff\xfe"}}))
	read, err = decoded.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"\x00\x01"}, read)
}

func TestLibraryRegistersStringSet(t *testing.T) {
	t.Parallel()
	components := NewNilLibrary().Components()
	require.Len(t, components, 1)
	require.Equal(t, reflect.TypeFor[*set[string]](), components[0].GoType())
}

func TestSetRejectsUnsupportedTypes(t *testing.T) {
	t.Parallel()
	ctx := &chasm.MockMutableContext{}
	s := newSet[int64]()
	require.EqualError(t, s.Update(ctx, Mutation[int64]{Add: []int64{1}}), "set values of type int64 are not supported")

	s.Values = [][]byte{{1}}
	_, err := s.Read(ctx)
	require.EqualError(t, err, "set values of type int64 are not supported")
}
