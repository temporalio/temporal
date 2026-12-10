package chasm

import (
	"fmt"
	"iter"
	"reflect"
	"strings"

	"go.temporal.io/api/serviceerror"
)

const (
	chasmFieldTypePrefix         = "chasm.Field["
	chasmMapTypePrefix           = "chasm.Map["
	chasmMSPointerType           = "chasm.MSPointer"
	chasmParentPointerTypePrefix = "chasm.ParentPtr["

	fieldNameTag = "name"
)

type fieldKind uint8

const (
	fieldKindUnspecified fieldKind = iota
	fieldKindData
	fieldKindSubField
	fieldKindSubMap
	fieldKindMutableState
	fieldKindParentPtr
)

type fieldInfo struct {
	val  reflect.Value
	typ  reflect.Type
	name string
	kind fieldKind
	err  error
}

// fieldsOf iterates across all CHASM-managed fields of a struct. Other fields
// are not yielded.
//
//nolint:revive // cognitive complexity 26 (> max enabled 25)
func fieldsOf(valueV reflect.Value) iter.Seq[fieldInfo] {
	valueT := valueV.Type()
	dataFieldName := ""
	return func(yield func(fi fieldInfo) bool) {
		for i := 0; i < valueT.Elem().NumField(); i++ {
			fieldV := valueV.Elem().Field(i)
			fieldT := fieldV.Type()
			if fieldT == UnimplementedComponentT {
				continue
			}

			fieldN := fieldName(valueT.Elem().Field(i))
			var fieldErr error
			fieldK := fieldKindUnspecified
			if fieldT.AssignableTo(protoMessageT) {
				if dataFieldName != "" {
					fieldErr = serviceerror.NewInternalf("%s.%s: only one data field %s (implements proto.Message) allowed in component", valueT, fieldN, dataFieldName)
				}
				dataFieldName = fieldN
				fieldK = fieldKindData
			} else {
				prefix := genericTypePrefix(fieldT)
				if strings.HasPrefix(prefix, "*") {
					switch prefix[1:] {
					case chasmFieldTypePrefix,
						chasmMapTypePrefix,
						chasmMSPointerType,
						chasmParentPointerTypePrefix:
						fieldErr = serviceerror.NewInternalf("%s.%s: CHASM fields must not be pointers", valueT, fieldN)
					default:
						continue
					}
				} else {
					switch prefix {
					case chasmFieldTypePrefix:
						fieldK = fieldKindSubField
					case chasmMapTypePrefix:
						fieldK = fieldKindSubMap
					case chasmMSPointerType:
						fieldK = fieldKindMutableState
					case chasmParentPointerTypePrefix:
						fieldK = fieldKindParentPtr
					default:
						continue // Skip non-CHASM fields.
					}
				}

			}

			if !yield(fieldInfo{val: fieldV, typ: fieldT, name: fieldN, kind: fieldK, err: fieldErr}) {
				return
			}
		}
		// If the data field is not found, generate one more fake field with only an error set.
		if dataFieldName == "" {
			yield(fieldInfo{err: serviceerror.NewInternalf("%s: no data field (implements proto.Message) found", valueT)})
		}
	}
}

// unmanagedFieldsOf yields all non-CHASM managed fields of a struct.
func unmanagedFieldsOf(valueT reflect.Type) iter.Seq[fieldInfo] {
	return func(yield func(fi fieldInfo) bool) {
		if valueT.Kind() == reflect.Pointer {
			valueT = valueT.Elem()
		}
		for field := range valueT.Fields() {
			fieldT := field.Type
			if fieldT == UnimplementedComponentT {
				continue
			}

			// Skip the data field, which is always CHASM-managed.
			if fieldT.AssignableTo(protoMessageT) {
				continue
			}

			fieldN := fieldName(field)
			prefix := genericTypePrefix(fieldT)
			switch prefix {
			case chasmFieldTypePrefix,
				chasmMapTypePrefix,
				chasmMSPointerType,
				chasmParentPointerTypePrefix:
				continue // Skip CHASM fields.
			default:
				if !yield(fieldInfo{typ: fieldT, name: fieldN}) {
					return
				}
			}
		}
	}
}

func genericTypePrefix(t reflect.Type) string {
	tn := t.String()
	if tn == chasmMSPointerType {
		return chasmMSPointerType
	}
	bracketPos := strings.Index(tn, "[")
	if bracketPos == -1 {
		return ""
	}
	return tn[:bracketPos+1]
}

func fieldName(f reflect.StructField) string {
	if tagName := f.Tag.Get(fieldNameTag); tagName != "" {
		return tagName
	}
	return f.Name
}

// ComponentFieldKind classifies a CHASM-managed child field of a component.
type ComponentFieldKind uint8

const (
	// ComponentFieldData is a Field[T] where T is a proto message.
	ComponentFieldData ComponentFieldKind = iota + 1
	// ComponentFieldSubComponent is a Field[T] where T is a component.
	ComponentFieldSubComponent
	// ComponentFieldMapData is a Map[K, T] where T is a proto message.
	ComponentFieldMapData
	// ComponentFieldMapSubComponent is a Map[K, T] where T is a component.
	ComponentFieldMapSubComponent
	// ComponentFieldUntyped is a Field[T] or Map[K, T] where T is an interface, so the
	// type of its children can't be determined statically.
	ComponentFieldUntyped
)

// ComponentFieldSchema describes one CHASM-managed child field of a component.
type ComponentFieldSchema struct {
	// Name is the node name, honoring the `name` struct tag.
	Name string
	Kind ComponentFieldKind
	// ElemType is the proto message type (data kinds) or the component type (sub-component
	// kinds). It is nil for ComponentFieldUntyped.
	ElemType reflect.Type
}

// ComponentSchema describes the statically known shape of a component's node tree.
type ComponentSchema struct {
	// DataType is the type of the component's own proto message field.
	DataType reflect.Type
	// Fields are the component's child fields, excluding MSPointer and ParentPtr.
	Fields []ComponentFieldSchema
}

var componentT = reflect.TypeFor[Component]()

// ComponentSchemaOf returns the schema of a component Go type (a struct or pointer to struct)
// using the same field classification as the CHASM runtime ([fieldsOf]).
func ComponentSchemaOf(componentGoType reflect.Type) (ComponentSchema, error) {
	structT := componentGoType
	if structT.Kind() == reflect.Pointer {
		structT = structT.Elem()
	}
	if structT.Kind() != reflect.Struct {
		return ComponentSchema{}, fmt.Errorf("component type %s is not a struct or pointer to struct", componentGoType)
	}

	var schema ComponentSchema
	for fi := range fieldsOf(reflect.New(structT)) {
		if fi.err != nil {
			return ComponentSchema{}, fi.err
		}
		switch fi.kind {
		case fieldKindData:
			schema.DataType = fi.typ
		case fieldKindSubField, fieldKindSubMap:
			field, err := componentFieldSchema(fi)
			if err != nil {
				return ComponentSchema{}, fmt.Errorf("component %s: %w", componentGoType, err)
			}
			schema.Fields = append(schema.Fields, field)
		default:
			// MSPointer and ParentPtr are not nodes in the component tree.
		}
	}
	return schema, nil
}

func componentFieldSchema(fi fieldInfo) (ComponentFieldSchema, error) {
	isMap := fi.kind == fieldKindSubMap
	fieldT := fi.typ
	if isMap {
		fieldT = fieldT.Elem() // Map[K, T] is map[K]Field[T].
	}
	elemT := reflect.Zero(fieldT).Interface().(interface{ valueType() reflect.Type }).valueType()

	var kind ComponentFieldKind
	switch {
	case elemT.Kind() == reflect.Interface:
		return ComponentFieldSchema{Name: fi.name, Kind: ComponentFieldUntyped}, nil
	case elemT.AssignableTo(componentT):
		kind = ComponentFieldSubComponent
		if isMap {
			kind = ComponentFieldMapSubComponent
		}
	case elemT.AssignableTo(protoMessageT):
		kind = ComponentFieldData
		if isMap {
			kind = ComponentFieldMapData
		}
	default:
		return ComponentFieldSchema{}, fmt.Errorf("field %s: element type %s is neither a component nor a proto message", fi.name, elemT)
	}
	return ComponentFieldSchema{Name: fi.name, Kind: kind, ElemType: elemT}, nil
}

// visibilityFieldT is the reflect.Type for Field[*Visibility], used to detect
// components that use Visibility at registration time.
var visibilityFieldT = reflect.TypeFor[Field[*Visibility]]()

// hasVisibilityField returns true if the given component type has a Field[*Visibility].
// This is used at registration time to validate that archetypes using Visibility
// have configured a businessID alias.
func hasVisibilityField(componentT reflect.Type) bool {
	if componentT.Kind() == reflect.Pointer {
		componentT = componentT.Elem()
	}
	if componentT.Kind() != reflect.Struct {
		return false
	}
	for field := range componentT.Fields() {
		fieldT := field.Type
		if fieldT == visibilityFieldT {
			return true
		}
	}
	return false
}
