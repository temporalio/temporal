package dynamicconfig

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/mitchellh/mapstructure"
	"go.temporal.io/server/common/util"
)

var (
	MatchAnythingRE = regexp.MustCompile(".*")
	MatchNothingRE  = regexp.MustCompile(".^")
)

func ConvertWildcardStringListToRegexp(in any) (*regexp.Regexp, error) {
	// first convert raw value to list of strings
	var patterns []string
	if err := mapstructure.Decode(in, &patterns); err != nil {
		return nil, err
	}
	// then turn strings into regexp
	return util.WildCardStringsToRegexp(patterns)
}

func ConvertSimplePartitionScalerSettings(in any) (SimplePartitionScalerSettings, error) {
	cfg, err := ConvertStructure(SimplePartitionScalerSettings{})(in)
	if err != nil {
		return SimplePartitionScalerSettings{}, err
	}
	validateThreshold := func(t SimplePartitionScalerThreshold) error {
		if t.Window < 100*time.Millisecond {
			return errors.New("threshold window too small")
		} else if t.TargetRate < 1 {
			return errors.New("target rate too small")
		}
		return nil
	}
	if cfg.Fixed < 0 || cfg.Min < 0 || cfg.Max < 0 {
		return SimplePartitionScalerSettings{}, errors.New("negative value for {Fixed,Min,Max}")
	} else if cfg.FixedAsMultipleOfLegacy < 0 || cfg.MinAsMultipleOfLegacy < 0 || cfg.MaxAsMultipleOfLegacy < 0 {
		return SimplePartitionScalerSettings{}, errors.New("negative value for {Fixed,Min,Max}AsMultipleOfLegacy")
	}
	for _, t := range cfg.Ups {
		if err := validateThreshold(t); err != nil {
			return SimplePartitionScalerSettings{}, err
		}
	}
	for _, t := range cfg.Downs {
		if err := validateThreshold(t); err != nil {
			return SimplePartitionScalerSettings{}, err
		}
	}
	return cfg, nil
}

// ConvertTaskDLQErrorRules fails only when the value cannot be decoded, including on an unknown
// field, since a misspelled condition would otherwise be dropped and widen the rule. A decoded rule
// that is corrupt is reported by ValidateTaskDLQErrorRules.
func ConvertTaskDLQErrorRules(in any) ([]TaskDLQErrorRule, error) {
	var rules []TaskDLQErrorRule
	if typed, ok := in.([]TaskDLQErrorRule); ok {
		rules = slices.Clone(typed)
	} else {
		dec, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{
			Result:      &rules,
			ErrorUnused: true,
			DecodeHook: mapstructure.ComposeDecodeHookFunc(
				mapstructureHookCheckedDuration,
				mapstructureHookDLQRuleExpiryTime,
				mapstructureHookCheckedInteger,
				mapstructureHookProtoEnumNames,
				mapstructureHookProtoEnum,
			),
		})
		if err != nil {
			return nil, err
		}
		if err := dec.Decode(in); err != nil {
			return nil, err
		}
	}
	for i := range rules {
		rule := &rules[i]
		rule.errorPatternRegexp, rule.compileErr = compileDLQErrorPattern(rule.ErrorPattern)
	}
	return rules, nil
}

func mapstructureHookDLQRuleExpiryTime(from, to reflect.Type, data any) (any, error) {
	if to == timeType {
		// A numeric zero in config represents an unset expiry.
		if seconds, err := convertFloat(data); err == nil && seconds == 0 {
			return time.Time{}, nil
		}
	}
	return mapstructureHookTimestamp(from, to, data)
}

// TODO: merge the overflow check into convertDuration so every duration setting rejects overflow.
func mapstructureHookCheckedDuration(from, to reflect.Type, data any) (any, error) {
	if to != durationType {
		return data, nil
	}

	// Parse numeric seconds with overflow checking before converting to time.Duration.
	var seconds string
	switch value := data.(type) {
	case float32:
		seconds = strconv.FormatFloat(float64(value), 'f', -1, 32)
	case float64:
		seconds = strconv.FormatFloat(value, 'f', -1, 64)
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, uintptr:
		seconds = fmt.Sprint(value)
	default:
		return mapstructureHookDuration(from, to, data)
	}
	return time.ParseDuration(seconds + "s")
}

func mapstructureHookCheckedInteger(from, to reflect.Value) (any, error) {
	if to.Kind() != reflect.Int {
		return from.Interface(), nil
	}

	// Check before mapstructure can truncate a fraction or narrow an out-of-range integer.
	value := reflect.Indirect(from)
	var number int64
	valid := true
	switch value.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		number = value.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		unsigned := value.Uint()
		valid = unsigned <= math.MaxInt64
		number = int64(unsigned)
	case reflect.Float32, reflect.Float64:
		float := value.Float()
		valid = float == math.Trunc(float) && float >= math.MinInt64 && float < -float64(math.MinInt64)
		if valid {
			number = int64(float)
		}
	case reflect.String:
		// Leave ordinary strings to mapstructure.
		jsonNumber, ok := value.Interface().(json.Number)
		if !ok {
			return from.Interface(), nil
		}
		var err error
		number, err = jsonNumber.Int64()
		valid = err == nil
	default:
		return from.Interface(), nil
	}
	if !valid || to.OverflowInt(number) {
		return nil, fmt.Errorf("expected a whole number in the range of %s, got %v", to.Type(), value.Interface())
	}
	return number, nil
}

// mapstructureHookProtoEnumNames requires proto enum lists to hold full enum names, e.g.
// "TASK_TYPE_TRANSFER_WORKFLOW_TASK"; enum numbers are rejected.
func mapstructureHookProtoEnumNames(from, to reflect.Value) (any, error) {
	value := reflect.Indirect(from)
	listType := to.Type()
	if listType.Kind() == reflect.Slice && listType.Elem().Implements(protoEnumType) &&
		(value.Kind() == reflect.Slice || value.Kind() == reflect.Array) {
		// Check the list before the decoder can coerce numbers or skip null entries.
		for i := range value.Len() {
			if _, ok := value.Index(i).Interface().(string); !ok {
				return nil, fmt.Errorf("entry %d must be a %s name", i, listType.Elem().Name())
			}
		}
	}
	return from.Interface(), nil
}
