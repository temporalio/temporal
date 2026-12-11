package proxy

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/chasm/lib/all"
	"go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	"go.temporal.io/server/common/log"
)

func newTestRegistry(t *testing.T) *chasm.Registry {
	t.Helper()
	registry, err := all.NewNilRegistry(log.NewNoopLogger())
	require.NoError(t, err)
	return registry
}

func TestChasmSchema_MatchesRegistry(t *testing.T) {
	registry := newTestRegistry(t)

	componentCount := 0
	for id, rc := range registry.Components() {
		componentCount++
		got, ok := chasmComponents[id]
		require.True(t, ok, "component %s (id %d) missing from chasmComponents; run go generate", rc.FullyQualifiedName(), id)
		require.Equal(t, rc.FullyQualifiedName(), got.fqn)

		schema, err := chasm.ComponentSchemaOf(rc.GoType())
		require.NoError(t, err)
		require.Equal(t, schema.DataType, reflect.TypeOf(got.newData()), "data type of %s", got.fqn)
		require.Len(t, got.fields, len(schema.Fields), "field count of %s", got.fqn)

		for _, want := range schema.Fields {
			field, ok := got.fields[want.Name]
			require.True(t, ok, "%s.%s missing", got.fqn, want.Name)
			switch want.Kind {
			case chasm.ComponentFieldData, chasm.ComponentFieldMapData:
				wantKind := chasmFieldData
				if want.Kind == chasm.ComponentFieldMapData {
					wantKind = chasmFieldMapData
				}
				require.Equal(t, wantKind, field.kind, "%s.%s", got.fqn, want.Name)
				require.Equal(t, want.ElemType, reflect.TypeOf(field.newData()), "%s.%s", got.fqn, want.Name)
				require.Zero(t, field.componentID)
			case chasm.ComponentFieldSubComponent, chasm.ComponentFieldMapSubComponent:
				wantKind := chasmFieldComponent
				if want.Kind == chasm.ComponentFieldMapSubComponent {
					wantKind = chasmFieldMapComponent
				}
				require.Equal(t, wantKind, field.kind, "%s.%s", got.fqn, want.Name)
				wantID, ok := registry.ArchetypeIDOf(want.ElemType)
				require.True(t, ok, "%s.%s: %s is not registered", got.fqn, want.Name, want.ElemType)
				require.Equal(t, wantID, field.componentID, "%s.%s", got.fqn, want.Name)
				require.Nil(t, field.newData)
			case chasm.ComponentFieldUntyped:
				require.Equal(t, chasmFieldUntyped, field.kind, "%s.%s", got.fqn, want.Name)
			default:
				require.Failf(t, "unknown kind", "%s.%s: %d", got.fqn, want.Name, want.Kind)
			}
		}
	}
	require.Len(t, chasmComponents, componentCount)

	taskCount := 0
	for id, rt := range registry.Tasks() {
		taskCount++
		newData, ok := chasmTasks[id]
		require.True(t, ok, "task id %d missing from chasmTasks; run go generate", id)
		wantType, hasData := rt.TaskDataType()
		if !hasData {
			require.Nil(t, newData, "task id %d", id)
			continue
		}
		require.NotNil(t, newData, "task id %d", id)
		require.Equal(t, wantType, reflect.TypeOf(newData()), "task id %d", id)
	}
	require.Len(t, chasmTasks, taskCount)
}

func TestChasmSchema_RequestDataDiffersByArchetype(t *testing.T) {
	registry := newTestRegistry(t)

	requestDataType := func(componentName string) reflect.Type {
		for id, rc := range registry.Components() {
			if rc.FullyQualifiedName() == componentName {
				return reflect.TypeOf(chasmComponents[id].fields["RequestData"].newData())
			}
		}
		require.Failf(t, "component not found", "%s", componentName)
		return nil
	}

	require.Equal(t, reflect.TypeFor[*activitypb.ActivityRequestData](), requestDataType("activity.activity"))
	require.Equal(t, reflect.TypeFor[*nexusoperationpb.OperationRequestData](), requestDataType("nexusoperation.operation"))
}
