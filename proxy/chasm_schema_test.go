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
	"go.temporal.io/testx/parallelsuite"
)

type chasmSchemaSuite struct {
	parallelsuite.Suite[*chasmSchemaSuite]
}

func TestChasmSchemaSuite(t *testing.T) {
	parallelsuite.Run(t, &chasmSchemaSuite{})
}

func newTestRegistry(t *testing.T) *chasm.Registry {
	t.Helper()
	registry, err := all.NewNilRegistry(log.NewNoopLogger())
	require.NoError(t, err)
	return registry
}

func (s *chasmSchemaSuite) TestMatchesRegistry() {
	registry := newTestRegistry(s.T())

	componentCount := 0
	for id, rc := range registry.Components() {
		componentCount++
		got, ok := chasmComponents[id]
		s.True(ok, "component %s (id %d) missing from chasmComponents; run go generate", rc.FullyQualifiedName(), id)
		s.Equal(rc.FullyQualifiedName(), got.fqn)

		schema, err := chasm.ComponentSchemaOf(rc.GoType())
		s.NoError(err)
		s.Equal(schema.DataType, reflect.TypeOf(got.newData()), "data type of %s", got.fqn)
		s.Len(got.fields, len(schema.Fields), "field count of %s", got.fqn)

		for _, want := range schema.Fields {
			field, ok := got.fields[want.Name]
			s.True(ok, "%s.%s missing", got.fqn, want.Name)
			switch want.Kind {
			case chasm.ComponentFieldData, chasm.ComponentFieldMapData:
				wantKind := chasmFieldData
				if want.Kind == chasm.ComponentFieldMapData {
					wantKind = chasmFieldMapData
				}
				s.Equal(wantKind, field.kind, "%s.%s", got.fqn, want.Name)
				s.Equal(want.ElemType, reflect.TypeOf(field.newData()), "%s.%s", got.fqn, want.Name)
				s.Zero(field.componentID)
			case chasm.ComponentFieldSubComponent, chasm.ComponentFieldMapSubComponent:
				wantKind := chasmFieldComponent
				if want.Kind == chasm.ComponentFieldMapSubComponent {
					wantKind = chasmFieldMapComponent
				}
				s.Equal(wantKind, field.kind, "%s.%s", got.fqn, want.Name)
				wantID, ok := registry.ArchetypeIDOf(want.ElemType)
				s.True(ok, "%s.%s: %s is not registered", got.fqn, want.Name, want.ElemType)
				s.Equal(wantID, field.componentID, "%s.%s", got.fqn, want.Name)
				s.Nil(field.newData)
			case chasm.ComponentFieldUntyped:
				s.Equal(chasmFieldUntyped, field.kind, "%s.%s", got.fqn, want.Name)
			default:
				s.Failf("unknown kind", "%s.%s: %d", got.fqn, want.Name, want.Kind)
			}
		}
	}
	s.Len(chasmComponents, componentCount)

	taskCount := 0
	for id, rt := range registry.Tasks() {
		taskCount++
		newData, ok := chasmTasks[id]
		s.True(ok, "task id %d missing from chasmTasks; run go generate", id)
		wantType, hasData := rt.TaskDataType()
		if !hasData {
			s.Nil(newData, "task id %d", id)
			continue
		}
		s.NotNil(newData, "task id %d", id)
		s.Equal(wantType, reflect.TypeOf(newData()), "task id %d", id)
	}
	s.Len(chasmTasks, taskCount)
}

func (s *chasmSchemaSuite) TestRequestDataDiffersByArchetype() {
	registry := newTestRegistry(s.T())

	requestDataType := func(componentName string) reflect.Type {
		for id, rc := range registry.Components() {
			if rc.FullyQualifiedName() == componentName {
				return reflect.TypeOf(chasmComponents[id].fields["RequestData"].newData())
			}
		}
		s.Failf("component not found", "%s", componentName)
		return nil
	}

	s.Equal(reflect.TypeFor[*activitypb.ActivityRequestData](), requestDataType("activity.activity"))
	s.Equal(reflect.TypeFor[*nexusoperationpb.OperationRequestData](), requestDataType("nexusoperation.operation"))
}
