package dynamicconfig

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"gopkg.in/yaml.v3"
)

type constraintFields uint16

const (
	fieldNamespace constraintFields = 1 << iota
	fieldNamespaceID
	fieldTaskQueueName
	fieldTaskQueueType
	fieldTaskType
	fieldShardID
	fieldDestination
	fieldChasmTaskType
)

type (
	ConfigValueMap map[Key][]ConstrainedValue

	// YamlLoader loads files and individual values from yaml files.
	// Intended usage is to create a YamlLoader and call LoadFile or LoadValue.
	// The parsed values will be placed in Map (initialized if nil).
	// You can place your own map in Map before calling LoadFile/LoadValue if desired.
	//
	// Any warnings or errors encountered during parsing will be added to Warnings or Errors.
	// Warnings should be reported but not block using the new values.
	// Errors should abort the loading process.
	YamlLoader struct {
		Map      ConfigValueMap
		Warnings []error
		Errors   []error
	}

	yamlConstrainedValue []struct {
		Constraints map[string]any
		Value       any
	}
)

// LoadYamlFile is a convenience function to create a YamlLoader and call LoadFile.
func LoadYamlFile(contents []byte) *YamlLoader {
	var lr YamlLoader
	lr.LoadFile(contents)
	return &lr
}

// Err returns a joined error of lr.Errors.
func (lr *YamlLoader) Err() error {
	return errors.Join(lr.Errors...)
}

// LoadFile parses and processes the given file contents into lr.Map (initialized if nil).
func (lr *YamlLoader) LoadFile(contents []byte) {
	var yamlValues map[string]yamlConstrainedValue
	if err := yaml.Unmarshal(contents, &yamlValues); err != nil {
		lr.errorf("decode error: %w", err)
		return
	}

	if lr.Map == nil {
		lr.Map = make(ConfigValueMap, len(yamlValues))
	}

	for key, yamlCV := range yamlValues {
		lr.add(MakeKey(key), yamlCV)
	}
}

// LoadValue parses and processes the given single value into lr.Map (initialized if nil).
func (lr *YamlLoader) LoadValue(key Key, contents []byte) {
	var yamlCV yamlConstrainedValue
	if err := yaml.Unmarshal(contents, &yamlCV); err != nil {
		lr.errorf("decode error: %w", err)
		return
	}

	if lr.Map == nil {
		lr.Map = make(ConfigValueMap)
	}
	lr.add(key, yamlCV)
}

func (lr *YamlLoader) add(key Key, yamlCV yamlConstrainedValue) {
	precedence := PrecedenceUnknown
	setting := queryRegistry(key)
	if setting == nil {
		lr.warnf("unregistered key %q", key)
	} else {
		precedence = setting.Precedence()
	}

	cvs := make([]ConstrainedValue, len(yamlCV))
	for i, cv := range yamlCV {
		// yaml will unmarshal map into map[interface{}]interface{} instead of map[string]interface{}
		// manually convert key type to string for all values here
		val, err := convertKeyTypeToString(cv.Value)
		if err != nil {
			lr.error(err)
			continue
		}

		// try validating if known setting
		if setting != nil {
			if valErr := setting.Validate(val); valErr != nil {
				// TODO: raise this to error level
				lr.warnf("validation failed: key %q value %v: %w", key, cv.Value, valErr)
			}
		}

		cvs[i].Value = val
		cvs[i].Constraints = convertYamlConstraints(key, cv.Constraints, precedence, lr)
	}
	lr.Map[key] = cvs
}

func (lr *YamlLoader) warn(err error) {
	lr.Warnings = append(lr.Warnings, err)
}

func (lr *YamlLoader) warnf(format string, args ...any) {
	lr.warn(fmt.Errorf(format, args...))
}

func (lr *YamlLoader) error(err error) {
	lr.Errors = append(lr.Errors, err)
}

func (lr *YamlLoader) errorf(format string, args ...any) {
	lr.error(fmt.Errorf(format, args...))
}

func convertKeyTypeToString(v any) (any, error) {
	switch v := v.(type) {
	case map[any]any:
		return convertKeyTypeToStringMap(v)
	case []any:
		return convertKeyTypeToStringSlice(v)
	default:
		return v, nil
	}
}

func convertKeyTypeToStringMap(m map[any]any) (map[string]any, error) {
	stringKeyMap := make(map[string]any)
	for key, value := range m {
		stringKey, ok := key.(string)
		if !ok {
			return nil, fmt.Errorf("type of key %v is not string", key)
		}
		convertedValue, err := convertKeyTypeToString(value)
		if err != nil {
			return nil, err
		}
		stringKeyMap[stringKey] = convertedValue
	}
	return stringKeyMap, nil
}

func convertKeyTypeToStringSlice(s []any) ([]any, error) {
	stringKeySlice := make([]any, len(s))
	for idx, value := range s {
		convertedValue, err := convertKeyTypeToString(value)
		if err != nil {
			return nil, err
		}
		stringKeySlice[idx] = convertedValue
	}
	return stringKeySlice, nil
}

// nolint:revive // cognitive-complexity, it's just a big switch
func convertYamlConstraints(key Key, m map[string]any, precedence Precedence, lr *YamlLoader) Constraints {
	supportedCombinations := constraintCombinations[precedence]
	var allowedFields, userSuppliedFields constraintFields
	for _, combination := range supportedCombinations {
		allowedFields |= combination
	}

	errorsBefore := len(lr.Errors)
	var cs Constraints
	for k, v := range m {
		var field constraintFields
		switch strings.ToLower(k) {
		case "namespace":
			if v, ok := v.(string); ok {
				cs.Namespace = v
			} else {
				lr.errorf("namespace constraint must be string")
			}
			field = fieldNamespace
		case "namespaceid":
			if v, ok := v.(string); ok {
				cs.NamespaceID = v
			} else {
				lr.errorf("namespaceID constraint must be string")
			}
			field = fieldNamespaceID
		case "taskqueuename":
			if v, ok := v.(string); ok {
				cs.TaskQueueName = v
			} else {
				lr.errorf("taskQueueName constraint must be string")
			}
			field = fieldTaskQueueName
		case "tasktype":
			switch v := v.(type) {
			case string:
				i, err := enumspb.TaskQueueTypeFromString(v)
				if err != nil {
					lr.errorf("invalid value for taskType: %w", err)
				} else if i <= enumspb.TASK_QUEUE_TYPE_UNSPECIFIED {
					lr.errorf("taskType constraint must be Workflow/Activity")
				}
				cs.TaskQueueType = i
			case int:
				if v > int(enumspb.TASK_QUEUE_TYPE_UNSPECIFIED) {
					cs.TaskQueueType = enumspb.TaskQueueType(v)
				} else {
					lr.errorf("taskType constraint must be Workflow/Activity")
				}
			default:
				lr.errorf("taskType constraint must be Workflow/Activity")
			}
			field = fieldTaskQueueType
		case "historytasktype":
			switch v := v.(type) {
			case string:
				tt, err := enumsspb.TaskTypeFromString(v)
				if err != nil {
					lr.errorf("invalid value for historytasktype constraint: %w", err)
				} else if tt <= enumsspb.TASK_TYPE_UNSPECIFIED {
					lr.errorf("historytasktype %s constraint is not supported", v)
				}
				cs.TaskType = tt
			case int:
				cs.TaskType = enumsspb.TaskType(v)
			default:
				lr.errorf("historytasktype %T constraint is not supported", v)
			}
			field = fieldTaskType
		case "shardid":
			if v, ok := v.(int); ok {
				cs.ShardID = int32(v)
			} else {
				lr.errorf("shardID constraint must be integer")
			}
			field = fieldShardID
		case "destination":
			if v, ok := v.(string); ok {
				cs.Destination = v
			} else {
				lr.errorf("destination constraint must be string")
			}
			field = fieldDestination
		case "chasmtasktype":
			if v, ok := v.(string); ok {
				cs.ChasmTaskType = v
			} else {
				lr.errorf("chasmtasktype constraint must be string")
			}
			field = fieldChasmTaskType
		default:
			lr.errorf("unknown constraint type %q", k)
			continue
		}

		userSuppliedFields |= field
		// TODO: raise this to error level
		if precedence != PrecedenceUnknown && allowedFields&field == 0 {
			lr.warnf("constraint %q isn't valid for dynamic config key %q", k, key)
		}
	}
	if precedence != PrecedenceUnknown && len(lr.Errors) == errorsBefore &&
		userSuppliedFields&^allowedFields == 0 && !slices.Contains(supportedCombinations, userSuppliedFields) {
		names := slices.Sorted(maps.Keys(m))
		lr.warnf("unsupported constraint combination {%s} for dynamic config key %q", strings.Join(names, ", "), key)
	}
	return cs
}
