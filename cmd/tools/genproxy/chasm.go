package main

import (
	_ "embed"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/all"
	"go.temporal.io/server/cmd/tools/codegen"
	"go.temporal.io/server/common/log"
)

//go:embed chasm_schema.tmpl
var chasmSchemaTemplate string

const (
	chasmLibPrefix = "go.temporal.io/server/chasm/lib/"
	protoImport    = "google.golang.org/protobuf/proto"
)

type importSpec struct {
	Alias string
	Path  string
}

type chasmFieldData struct {
	Name        string
	Kind        string
	DataType    string
	ComponentID uint32
}

type chasmComponentData struct {
	ID       uint32
	FQN      string
	DataType string
	Fields   []chasmFieldData
}

type chasmTaskData struct {
	ID       uint32
	DataType string
}

type chasmSchemaData struct {
	Imports    []importSpec
	Components []chasmComponentData
	Tasks      []chasmTaskData
}

// generateChasmSchema writes chasm_schema_gen.go to outDir.
func generateChasmSchema(outDir string) {
	registry, err := all.NewNilRegistry(log.NewNoopLogger())
	codegen.FatalIfErr(err)

	data, err := buildChasmSchemaData(registry)
	codegen.FatalIfErr(err)
	writeFormatted(chasmSchemaTemplate, data, outDir, "chasm_schema")
}

// The pending* types hold reflect types until import aliases are known. Types are collected
// first so aliases can be assigned over the full, sorted set of import paths before any type
// expression is rendered.
type (
	pendingField struct {
		name        string
		kind        string
		dataType    reflect.Type
		componentID uint32
	}
	pendingComponent struct {
		id       uint32
		fqn      string
		dataType reflect.Type
		fields   []pendingField
	}
	pendingTask struct {
		id       uint32
		dataType reflect.Type
	}
)

var chasmFieldKindNames = map[chasm.ComponentFieldKind]string{
	chasm.ComponentFieldData:            "chasmFieldData",
	chasm.ComponentFieldSubComponent:    "chasmFieldComponent",
	chasm.ComponentFieldMapData:         "chasmFieldMapData",
	chasm.ComponentFieldMapSubComponent: "chasmFieldMapComponent",
	chasm.ComponentFieldUntyped:         "chasmFieldUntyped",
}

type chasmCollector struct {
	registry   *chasm.Registry
	components []pendingComponent
	tasks      []pendingTask
	pathSet    map[string]struct{}
}

// track records the import path of a pointer-to-message type and enforces the dependency
// constraint: the proxy package may only import generated packages under chasm/lib.
func (c *chasmCollector) track(t reflect.Type) error {
	if t == nil {
		return nil
	}
	if err := checkImportAllowed(t); err != nil {
		return err
	}
	c.pathSet[t.Elem().PkgPath()] = struct{}{}
	return nil
}

// checkImportAllowed enforces that the proxy package only imports generated packages under
// chasm/lib, so it never depends on CHASM library implementations. t is a pointer-to-message type.
func checkImportAllowed(t reflect.Type) error {
	path := t.Elem().PkgPath()
	if strings.HasPrefix(path, chasmLibPrefix) && !strings.Contains(path, "/gen/") {
		return fmt.Errorf(
			"type %s is in %s, which the proxy package must not import (only generated /gen/ packages are allowed)",
			t, path)
	}
	return nil
}

func (c *chasmCollector) collectComponent(id uint32, rc *chasm.RegistrableComponent) error {
	fqn := rc.FullyQualifiedName()
	schema, err := chasm.ComponentSchemaOf(rc.GoType())
	if err != nil {
		return fmt.Errorf("component %s: %w", fqn, err)
	}
	if err := c.track(schema.DataType); err != nil {
		return fmt.Errorf("component %s: %w", fqn, err)
	}

	pc := pendingComponent{id: id, fqn: fqn, dataType: schema.DataType}
	for _, f := range schema.Fields {
		pf, err := c.collectField(f)
		if err != nil {
			return fmt.Errorf("component %s field %s: %w", fqn, f.Name, err)
		}
		pc.fields = append(pc.fields, pf)
	}
	slices.SortFunc(pc.fields, func(a, b pendingField) int { return strings.Compare(a.name, b.name) })
	c.components = append(c.components, pc)
	return nil
}

func (c *chasmCollector) collectField(f chasm.ComponentFieldSchema) (pendingField, error) {
	kind, ok := chasmFieldKindNames[f.Kind]
	if !ok {
		return pendingField{}, fmt.Errorf("unknown kind %d", f.Kind)
	}
	pf := pendingField{name: f.Name, kind: kind}
	switch f.Kind {
	case chasm.ComponentFieldData, chasm.ComponentFieldMapData:
		if err := c.track(f.ElemType); err != nil {
			return pendingField{}, err
		}
		pf.dataType = f.ElemType
	case chasm.ComponentFieldSubComponent, chasm.ComponentFieldMapSubComponent:
		componentID, ok := c.registry.ArchetypeIDOf(f.ElemType)
		if !ok {
			return pendingField{}, fmt.Errorf("sub-component type %s is not registered", f.ElemType)
		}
		pf.componentID = componentID
	case chasm.ComponentFieldUntyped:
		// Children of untyped fields can't be determined statically.
	default:
		return pendingField{}, fmt.Errorf("unknown kind %d", f.Kind)
	}
	return pf, nil
}

func (c *chasmCollector) collectTask(id uint32, rt *chasm.RegistrableTask) error {
	dataType, ok := rt.TaskDataType()
	if !ok {
		c.tasks = append(c.tasks, pendingTask{id: id})
		return nil
	}
	if err := c.track(dataType); err != nil {
		return fmt.Errorf("task %d: %w", id, err)
	}
	c.tasks = append(c.tasks, pendingTask{id: id, dataType: dataType})
	return nil
}

func (c *chasmCollector) render() chasmSchemaData {
	paths := make([]string, 0, len(c.pathSet))
	for p := range c.pathSet {
		paths = append(paths, p)
	}
	slices.Sort(paths)
	aliases := importAliases(paths, "proxy", "chasmComponents", "chasmTasks")

	// typeExpr renders a pointer type's element as alias.Name.
	typeExpr := func(t reflect.Type) string {
		if t == nil {
			return ""
		}
		return aliases[t.Elem().PkgPath()] + "." + t.Elem().Name()
	}

	var data chasmSchemaData
	for _, p := range paths {
		data.Imports = append(data.Imports, importSpec{Alias: aliases[p], Path: p})
	}
	for _, pc := range c.components {
		cd := chasmComponentData{ID: pc.id, FQN: pc.fqn, DataType: typeExpr(pc.dataType)}
		for _, pf := range pc.fields {
			cd.Fields = append(cd.Fields, chasmFieldData{
				Name:        pf.name,
				Kind:        pf.kind,
				DataType:    typeExpr(pf.dataType),
				ComponentID: pf.componentID,
			})
		}
		data.Components = append(data.Components, cd)
	}
	for _, pt := range c.tasks {
		data.Tasks = append(data.Tasks, chasmTaskData{ID: pt.id, DataType: typeExpr(pt.dataType)})
	}
	return data
}

func buildChasmSchemaData(registry *chasm.Registry) (chasmSchemaData, error) {
	c, err := collectChasm(registry)
	if err != nil {
		return chasmSchemaData{}, err
	}
	return c.render(), nil
}

// collectChasm gathers the component and task schemas of every type in registry.
func collectChasm(registry *chasm.Registry) (*chasmCollector, error) {
	c := &chasmCollector{registry: registry, pathSet: map[string]struct{}{protoImport: {}}}
	for id, rc := range registry.Components() {
		if err := c.collectComponent(id, rc); err != nil {
			return nil, err
		}
	}
	for id, rt := range registry.Tasks() {
		if err := c.collectTask(id, rt); err != nil {
			return nil, err
		}
	}
	return c, nil
}
