package set

import (
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/chasm"
	setpb "go.temporal.io/server/chasm/lib/set/gen/setpb/v1"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func stringValue(v *wrapperspb.StringValue) string { return v.GetValue() }

func stringValues(values ...string) []*wrapperspb.StringValue {
	elements := make([]*wrapperspb.StringValue, len(values))
	for i, value := range values {
		elements[i] = wrapperspb.String(value)
	}
	return elements
}

func TestSetUpdate(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		initial  []string
		add      []string
		remove   []string
		expected []string
	}{
		{
			name:     "add to empty set",
			add:      []string{"b", "a"},
			expected: []string{"b", "a"},
		},
		{
			name:     "add present key",
			initial:  []string{"a"},
			add:      []string{"a", "a", "b"},
			expected: []string{"a", "b"},
		},
		{
			name:     "remove present key",
			initial:  []string{"a", "b"},
			remove:   []string{"a"},
			expected: []string{"b"},
		},
		{
			name:     "remove absent key",
			initial:  []string{"a"},
			remove:   []string{"b"},
			expected: []string{"a"},
		},
		{
			name:     "remove wins over add for absent key",
			add:      []string{"a", "b"},
			remove:   []string{"a"},
			expected: []string{"b"},
		},
		{
			name:     "remove wins over add for present key",
			initial:  []string{"a"},
			add:      []string{"a"},
			remove:   []string{"a"},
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
			set := NewSet[*wrapperspb.StringValue, string]()
			require.NoError(t, set.Update(ctx, Mutation[*wrapperspb.StringValue]{Add: stringValues(tc.initial...)}, stringValue))

			mutation := Mutation[*wrapperspb.StringValue]{Add: stringValues(tc.add...), Remove: stringValues(tc.remove...)}
			for range 2 {
				require.NoError(t, set.Update(ctx, mutation, stringValue))
				elements, err := set.Read(ctx)
				require.NoError(t, err)
				protorequire.ProtoSliceEqual(t, stringValues(tc.expected...), elements)
			}
		})
	}
}

func TestSetIdentifiesElementsByKey(t *testing.T) {
	t.Parallel()
	workflowID := func(e *commonpb.WorkflowExecution) string { return e.GetWorkflowId() }

	ctx := &chasm.MockMutableContext{}
	set := NewSet[*commonpb.WorkflowExecution, string]()
	require.NoError(t, set.Update(ctx, Mutation[*commonpb.WorkflowExecution]{Add: []*commonpb.WorkflowExecution{
		{WorkflowId: "wf-1", RunId: "run-a"},
		{WorkflowId: "wf-2", RunId: "run-b"},
		{WorkflowId: "wf-1", RunId: "run-c"},
	}}, workflowID))

	blob, err := proto.Marshal(set.(*SetImpl[*commonpb.WorkflowExecution, string]).SetState)
	require.NoError(t, err)
	decoded := &SetImpl[*commonpb.WorkflowExecution, string]{SetState: &setpb.SetState{}}
	require.NoError(t, proto.Unmarshal(blob, decoded.SetState))
	elements, err := decoded.Read(ctx)
	require.NoError(t, err)
	protorequire.ProtoSliceEqual(t, []*commonpb.WorkflowExecution{
		{WorkflowId: "wf-1", RunId: "run-a"},
		{WorkflowId: "wf-2", RunId: "run-b"},
	}, elements)

	require.NoError(t, decoded.Update(ctx, Mutation[*commonpb.WorkflowExecution]{Remove: []*commonpb.WorkflowExecution{
		{WorkflowId: "wf-1"},
	}}, workflowID))
	elements, err = decoded.Read(ctx)
	require.NoError(t, err)
	protorequire.ProtoSliceEqual(t, []*commonpb.WorkflowExecution{{WorkflowId: "wf-2", RunId: "run-b"}}, elements)
}
