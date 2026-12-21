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
			expected: []string{"a", "b"},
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
			set := NewStringSet()
			require.NoError(t, set.Update(ctx, Mutation[string]{Add: tc.initial}))

			require.NoError(t, set.Update(ctx, tc.mutation))
			keys, err := set.Read(ctx)
			require.NoError(t, err)
			require.Equal(t, tc.expected, keys)

			require.NoError(t, set.Update(ctx, tc.mutation))
			keys, err = set.Read(ctx)
			require.NoError(t, err)
			require.Equal(t, tc.expected, keys)
		})
	}
}

func TestStringSetPersistsArbitraryBytes(t *testing.T) {
	t.Parallel()
	ctx := &chasm.MockMutableContext{}
	set := newStringSet()
	require.NoError(t, set.Update(ctx, Mutation[string]{Add: []string{"\xff\xfe", "\x00\x01"}}))

	blob, err := proto.Marshal(set.StringSetState)
	require.NoError(t, err)
	decoded := &stringSet{StringSetState: &setpb.StringSetState{}}
	require.NoError(t, proto.Unmarshal(blob, decoded.StringSetState))
	read, err := decoded.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"\x00\x01", "\xff\xfe"}, read)

	require.NoError(t, decoded.Update(ctx, Mutation[string]{Remove: []string{"\xff\xfe"}}))
	read, err = decoded.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"\x00\x01"}, read)
}

func TestLibraryRegistersStringSet(t *testing.T) {
	t.Parallel()
	components := NewNilLibrary().Components()
	require.Len(t, components, 1)
	require.Equal(t, reflect.TypeFor[*stringSet](), components[0].GoType())
}
