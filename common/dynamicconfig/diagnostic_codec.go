package dynamicconfig

import (
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strconv"
	"strings"

	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"gopkg.in/yaml.v3"
)

type (
	diagnosticConstrainedValue struct {
		Constraints diagnosticConstraints `yaml:"constraints"`
		Value       any                   `yaml:"value"`
	}

	diagnosticConstraints struct {
		Namespace     string `yaml:"namespace,omitempty"`
		NamespaceID   string `yaml:"namespaceId,omitempty"`
		TaskQueueName string `yaml:"taskQueueName,omitempty"`
		Destination   string `yaml:"destination,omitempty"`
		ChasmTaskType string `yaml:"chasmTaskType,omitempty"`
		// TaskType is the YAML alias for Constraints.TaskQueueType.
		TaskType enumspb.TaskQueueType `yaml:"taskType,omitempty"`
		ShardID  int32                 `yaml:"shardId,omitempty"`
		// HistoryTaskType is the YAML alias for Constraints.TaskType.
		HistoryTaskType enumsspb.TaskType `yaml:"historyTaskType,omitempty"`
	}
)

// ParseAliasedConstraintsJSON parses JSON-encoded Constraints using file-based client field aliases.
// An empty string represents no constraints.
func ParseAliasedConstraintsJSON(input string) (Constraints, error) {
	if strings.TrimSpace(input) == "" {
		return Constraints{}, nil
	}

	decoder := json.NewDecoder(strings.NewReader(input))
	decoder.UseNumber()
	start, err := decoder.Token()
	if err != nil {
		return Constraints{}, err
	}
	if start != json.Delim('{') {
		return Constraints{}, errors.New("constraints must be a JSON object")
	}

	constraints := make(map[string]any)
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return Constraints{}, err
		}
		key, ok := token.(string)
		if !ok {
			return Constraints{}, errors.New("constraint names must be strings")
		}
		canonicalKey := strings.ToLower(key)
		if _, exists := constraints[canonicalKey]; exists {
			return Constraints{}, fmt.Errorf("duplicate constraint %q", key)
		}

		var value any
		if err := decoder.Decode(&value); err != nil {
			return Constraints{}, err
		}
		if number, ok := value.(json.Number); ok {
			integer, err := strconv.ParseInt(number.String(), 10, 32)
			if err != nil {
				return Constraints{}, fmt.Errorf("%s constraint must be a signed 32-bit integer: %w", key, err)
			}
			value = int(integer)
		}
		constraints[canonicalKey] = value
	}
	if _, err := decoder.Token(); err != nil {
		return Constraints{}, err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return Constraints{}, errors.New("constraints must contain exactly one JSON object")
	}

	loader := &YamlLoader{}
	parsed := convertYamlConstraints(MakeKey(""), constraints, PrecedenceUnknown, loader)
	if err := loader.Err(); err != nil {
		return Constraints{}, err
	}
	return parsed, nil
}

// MarshalValueYAML encodes a dynamic config value as YAML. It applies only to diagnostic
// serialization.
func MarshalValueYAML(value any) ([]byte, error) {
	if provider, ok := value.(interface{ DiagnosticValue() any }); ok {
		return marshalYAML(provider.DiagnosticValue())
	}
	return marshalInspectableValueYAML(value)
}

func marshalInspectableValueYAML(value any) ([]byte, error) {
	if err := validateDiagnosticYAMLValue(reflect.ValueOf(value), make(map[diagnosticYAMLReference]bool)); err != nil {
		return nil, err
	}
	return marshalYAML(value)
}

type diagnosticYAMLReference struct {
	valueType reflect.Type
	pointer   uintptr
	length    int
}

func validateDiagnosticYAMLValue(value reflect.Value, visiting map[diagnosticYAMLReference]bool) error {
	for value.Kind() == reflect.Interface {
		value = value.Elem()
	}
	if !value.IsValid() {
		return nil
	}
	switch value.Interface().(type) {
	case yaml.Marshaler, encoding.TextMarshaler:
		return nil
	}

	switch value.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice:
		if value.IsNil() {
			return nil
		}
		ref := diagnosticYAMLReference{valueType: value.Type(), pointer: value.Pointer()}
		if value.Kind() == reflect.Slice {
			ref.length = value.Len()
		}
		if visiting[ref] {
			return fmt.Errorf("cannot display cyclic value of type %s", value.Type())
		}
		visiting[ref] = true
		defer delete(visiting, ref)
	default:
		// Only reference types can form cycles.
	}

	switch value.Kind() {
	case reflect.Pointer:
		return validateDiagnosticYAMLValue(value.Elem(), visiting)
	case reflect.Map:
		return validateDiagnosticYAMLMap(value, visiting)
	case reflect.Slice, reflect.Array:
		for i := range value.Len() {
			if err := validateDiagnosticYAMLValue(value.Index(i), visiting); err != nil {
				return err
			}
		}
		return nil
	case reflect.Struct:
		return validateDiagnosticYAMLStruct(value, visiting)
	default:
		return nil
	}
}

func validateDiagnosticYAMLMap(value reflect.Value, visiting map[diagnosticYAMLReference]bool) error {
	for key, entry := range value.Seq2() {
		if err := validateDiagnosticYAMLValue(key, visiting); err != nil {
			return err
		}
		if err := validateDiagnosticYAMLValue(entry, visiting); err != nil {
			return err
		}
	}
	return nil
}

func validateDiagnosticYAMLStruct(value reflect.Value, visiting map[diagnosticYAMLReference]bool) error {
	exported := false
	for i := range value.NumField() {
		field := value.Type().Field(i)
		if !field.IsExported() {
			continue
		}
		exported = true
		tag := field.Tag.Get("yaml")
		if tag == "-" || strings.Contains(tag, ",omitempty") && value.Field(i).IsZero() {
			continue
		}
		if err := validateDiagnosticYAMLValue(value.Field(i), visiting); err != nil {
			return err
		}
	}
	// YAML silently encodes structs with only unexported fields as empty mappings.
	if !exported && value.NumField() > 0 {
		return fmt.Errorf("cannot display value of type %s", value.Type())
	}
	return nil
}

// MarshalConstrainedValuesYAML encodes configured values for one dynamic config key as YAML. It
// applies only to diagnostic serialization.
func MarshalConstrainedValuesYAML(key Key, values []ConstrainedValue) ([]byte, error) {
	valuesForYAML, err := newDiagnosticConstrainedValues(key, values)
	if err != nil {
		return nil, err
	}
	return marshalYAML(valuesForYAML)
}

// MarshalConfigValueMapYAML encodes configured values using the format accepted by YamlLoader.
// It applies only to diagnostic serialization.
func MarshalConfigValueMapYAML(values ConfigValueMap) ([]byte, error) {
	valuesForYAML := make(map[string][]diagnosticConstrainedValue, len(values))
	for key, constrainedValues := range values {
		encodedValues, err := newDiagnosticConstrainedValues(key, constrainedValues)
		if err != nil {
			return nil, err
		}
		valuesForYAML[key.String()] = encodedValues
	}
	return marshalYAML(valuesForYAML)
}

func newDiagnosticConstrainedValues(key Key, values []ConstrainedValue) ([]diagnosticConstrainedValue, error) {
	valuesForYAML := make([]diagnosticConstrainedValue, len(values))
	for i, constrainedValue := range values {
		if _, err := marshalInspectableValueYAML(constrainedValue.Value); err != nil {
			return nil, fmt.Errorf("dynamic config key %q constrained value at index %d: %w", key.String(), i, err)
		}
		valuesForYAML[i] = diagnosticConstrainedValue{
			Constraints: newDiagnosticConstraints(constrainedValue.Constraints),
			Value:       constrainedValue.Value,
		}
	}
	return valuesForYAML, nil
}

func newDiagnosticConstraints(constraints Constraints) diagnosticConstraints {
	return diagnosticConstraints{
		Namespace:       constraints.Namespace,
		NamespaceID:     constraints.NamespaceID,
		TaskQueueName:   constraints.TaskQueueName,
		Destination:     constraints.Destination,
		ChasmTaskType:   constraints.ChasmTaskType,
		TaskType:        constraints.TaskQueueType,
		ShardID:         constraints.ShardID,
		HistoryTaskType: constraints.TaskType,
	}
}

func marshalYAML(value any) (data []byte, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			if recoveredErr, ok := recovered.(error); ok {
				err = recoveredErr
			} else {
				err = fmt.Errorf("%v", recovered)
			}
		}
	}()
	return yaml.Marshal(value)
}
