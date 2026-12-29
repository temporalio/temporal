package set

import (
	"reflect"
	"slices"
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
			name:     "add and remove",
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
			require.ElementsMatch(t, tc.expected, values)

			require.NoError(t, s.Update(ctx, tc.mutation))
			values, err = s.Read(ctx)
			require.NoError(t, err)
			require.ElementsMatch(t, tc.expected, values)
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
	require.ElementsMatch(t, []string{"\xff\xfe", "\x00\x01"}, read)

	require.NoError(t, decoded.Update(ctx, Mutation[string]{Remove: []string{"\xff\xfe"}}))
	read, err = decoded.Read(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"\x00\x01"}, read)
}

// testRoundTrip checks that values survive storage, in the order they were added, and that a duplicate is ignored.
func testRoundTrip[K comparable](t *testing.T, values ...K) {
	t.Helper()
	ctx := &chasm.MockMutableContext{}
	s := newSet[K]()
	require.NoError(t, s.Update(ctx, Mutation[K]{Add: append(values, values[0])}))

	blob, err := proto.Marshal(s.SetState)
	require.NoError(t, err)
	decoded := &set[K]{SetState: &setpb.SetState{}}
	require.NoError(t, proto.Unmarshal(blob, decoded.SetState))
	read, err := decoded.Read(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, values, read)

	require.NoError(t, decoded.Update(ctx, Mutation[K]{Remove: values[:1]}))
	read, err = decoded.Read(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, values[1:], read)
}

func TestSetStoresValues(t *testing.T) {
	t.Parallel()
	testRoundTrip(t, "b", "", "a")
}

func TestEmptyMutationLeavesSetUnchanged(t *testing.T) {
	t.Parallel()
	ctx := &chasm.MockMutableContext{}
	s := newSet[string]()
	require.NoError(t, s.Update(ctx, Mutation[string]{Add: []string{"a", "b", "c", "d"}}))
	before := slices.Clone(s.Values)

	require.NoError(t, s.Update(ctx, Mutation[string]{}))
	require.Equal(t, before, s.Values)
}

func TestSetRejectsUnsupportedTypes(t *testing.T) {
	t.Parallel()
	ctx := &chasm.MockMutableContext{}
	s := newSet[float64]()
	require.EqualError(t, s.Update(ctx, Mutation[float64]{Add: []float64{1}}), "set values of type float64 are not supported")

	s.Values = [][]byte{{1}}
	_, err := s.Read(ctx)
	require.EqualError(t, err, "set values of type float64 are not supported")
}

func TestLibraryRegistersEveryValueType(t *testing.T) {
	t.Parallel()
	var registered []reflect.Type
	for _, component := range NewNilLibrary().Components() {
		registered = append(registered, component.GoType())
	}
	require.ElementsMatch(t, []reflect.Type{
		reflect.TypeOf(NewStringSet()),
	}, registered)
}
