package all_test

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/chasm/lib/all"
	"go.temporal.io/server/common/log"
)

func TestComponentSchemaOf_Activity(t *testing.T) {
	registry, err := all.NewNilRegistry(log.NewTestLogger())
	require.NoError(t, err)

	id, ok := registry.ComponentIDByFqn(activity.Archetype)
	require.True(t, ok)
	rc, ok := registry.ComponentByID(id)
	require.True(t, ok)

	schema, err := chasm.ComponentSchemaOf(rc.GoType())
	require.NoError(t, err)
	require.Equal(t, reflect.TypeFor[*activitypb.ActivityState](), schema.DataType)

	fields := map[string]chasm.ComponentFieldSchema{}
	for _, f := range schema.Fields {
		fields[f.Name] = f
	}
	require.Equal(t, reflect.TypeFor[*activitypb.ActivityRequestData](), fields["RequestData"].ElemType)
	require.Equal(t, chasm.ComponentFieldData, fields["RequestData"].Kind)
	require.Equal(t, chasm.ComponentFieldMapSubComponent, fields["Callbacks"].Kind)
	require.NotContains(t, fields, "Store", "ParentPtr must be excluded")
}
