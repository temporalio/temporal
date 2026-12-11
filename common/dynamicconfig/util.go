package dynamicconfig

import (
	"errors"
	"fmt"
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
			DecodeHook:  mapstructure.ComposeDecodeHookFunc(mapstructureHookDLQRuleDuration, mapstructureHookProtoEnum),
		})
		if err != nil {
			return nil, err
		}
		if err := dec.Decode(in); err != nil {
			return nil, err
		}
	}
	for i := range rules {
		rules[i].errorRegexp, rules[i].compileErr = regexp.Compile(rules[i].ErrorPattern)
	}
	return rules, nil
}

func mapstructureHookDLQRuleDuration(from, to reflect.Type, data any) (any, error) {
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
