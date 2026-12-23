package dynamicconfig

import (
	"errors"
	"fmt"
	"strings"
	"text/template"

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
		Namespace       string                `yaml:"namespace,omitempty"`
		NamespaceID     string                `yaml:"namespaceId,omitempty"`
		TaskQueueName   string                `yaml:"taskQueueName,omitempty"`
		Destination     string                `yaml:"destination,omitempty"`
		ChasmTaskType   string                `yaml:"chasmTaskType,omitempty"`
		TaskType        enumspb.TaskQueueType `yaml:"taskType,omitempty"`
		ShardID         int32                 `yaml:"shardId,omitempty"`
		HistoryTaskType enumsspb.TaskType     `yaml:"historyTaskType,omitempty"`
	}
)

// ParseDiagnosticConstraints parses a JSON or YAML mapping of constraints written as in the
// dynamic config file.
func ParseDiagnosticConstraints(raw string) (Constraints, error) {
	if strings.TrimSpace(raw) == "" {
		return Constraints{}, nil
	}
	var fields map[string]any
	if err := yaml.Unmarshal([]byte(raw), &fields); err != nil {
		return Constraints{}, err
	}
	if fields == nil {
		return Constraints{}, errors.New("constraints must be a mapping")
	}
	names := make(map[string]bool, len(fields))
	for name := range fields {
		name = strings.ToLower(name)
		if names[name] {
			return Constraints{}, fmt.Errorf("duplicate constraint %q", name)
		}
		names[name] = true
	}
	var lr YamlLoader
	// TODO: convertYamlConstraints casts out-of-range integers to int32; fix it for files and diagnostics together.
	constraints := convertYamlConstraints(Key{}, fields, PrecedenceUnknown, &lr)
	return constraints, lr.Err()
}

// MarshalDiagnosticValueYAML encodes a resolved dynamic config value.
func MarshalDiagnosticValueYAML(value any) ([]byte, error) {
	switch v := value.(type) {
	case interface{ DiagnosticValue() any }:
		value = v.DiagnosticValue()
	case *template.Template:
		if v != nil && v.Tree != nil {
			value = v.Root.String()
		}
	default:
	}
	return marshalYAML(value)
}

func MarshalConstrainedValuesYAML(values []ConstrainedValue) ([]byte, error) {
	return marshalYAML(newDiagnosticConstrainedValues(values))
}

// MarshalConfigValueMapYAML encodes values in the dynamic config file format.
func MarshalConfigValueMapYAML(values ConfigValueMap) ([]byte, error) {
	valuesForYAML := make(map[string][]diagnosticConstrainedValue, len(values))
	for key, constrainedValues := range values {
		valuesForYAML[key.String()] = newDiagnosticConstrainedValues(constrainedValues)
	}
	return marshalYAML(valuesForYAML)
}

func newDiagnosticConstrainedValues(values []ConstrainedValue) []diagnosticConstrainedValue {
	valuesForYAML := make([]diagnosticConstrainedValue, len(values))
	for i, constrainedValue := range values {
		constraints := constrainedValue.Constraints
		valuesForYAML[i] = diagnosticConstrainedValue{
			Constraints: diagnosticConstraints{
				Namespace:       constraints.Namespace,
				NamespaceID:     constraints.NamespaceID,
				TaskQueueName:   constraints.TaskQueueName,
				Destination:     constraints.Destination,
				ChasmTaskType:   constraints.ChasmTaskType,
				TaskType:        constraints.TaskQueueType,
				ShardID:         constraints.ShardID,
				HistoryTaskType: constraints.TaskType,
			},
			Value: constrainedValue.Value,
		}
	}
	return valuesForYAML
}

// marshalYAML returns the encoder's panic on an unsupported type, such as a func field of
// the SDK worker options, as an error.
func marshalYAML(value any) (data []byte, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("%v", recovered)
		}
	}()
	return yaml.Marshal(value)
}
