// Package failpointrules configures the chaos rules of a server, if the startup switch enabled
// failpoints, from the testing.failpointRules dynamic config setting.
package failpointrules

import (
	"fmt"
	"math"
	"reflect"
	"strings"

	"github.com/mitchellh/mapstructure"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/testx/failpoint"
)

// Config is the value of Setting.
type Config struct {
	// Seed makes the run repeatable: the same seed activates and fires the same keys and
	// executions. Without a seed, the server picks a random one and logs it.
	Seed  *uint64
	Rules []Rule
}

// Rule is an entry of Config.Rules, see failpoint.Rule. Rules are consulted in order, and the
// first one that matches both the key and the scope of the execution decides, even if it did not
// activate the key.
type Rule struct {
	// Key is the name of a declared key, or a pattern in which "*" matches any text.
	Key string
	// ActivationProbability is the chance, in [0, 1], that a matching key is on for the run. It is
	// 1 if unset.
	ActivationProbability *float64
	// Probability is the chance, in [0, 1], that an execution of an activated key fires. It is 1
	// if unset, so a rule with only a key always fires it.
	Probability *float64
}

// Setting holds the chaos rules of the server, see Config. Its conversion validates the value, so
// Setting.Validate does. The module reads the raw value from dynamicconfig.Client directly, so it
// can fail startup on an invalid initial value and keep the previous rules on an invalid update.
var Setting = dynamicconfig.NewGlobalTypedSettingWithConverter(
	"testing.failpointRules",
	Convert,
	Config{},
	`testing.failpointRules configures the chaos rules of servers with failpoints enabled: a seed and
rules, each with a key or key pattern, an activationProbability and a probability. A server doesn't
start with an invalid value, and keeps the previous rules if the value becomes invalid.`,
)

// Convert converts a dynamic config value to a Config, and returns an error if it is invalid: a
// field is unknown or has the wrong type, or the rules are not valid for failpoint.Registry.SetRules.
func Convert(value any) (_ Config, err error) {
	// The strict decoding panics for some values, for example a nested map with a key that is not
	// a string, which YAML can produce.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("invalid value: %v", r)
		}
	}()
	var c Config
	switch v := value.(type) {
	case nil:
	case Config:
		c = v
	default:
		d, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{
			ErrorUnused: true, Result: &c, MatchName: strings.EqualFold, DecodeHook: exactIntegers,
		})
		if err != nil {
			return Config{}, err
		}
		if err := d.Decode(value); err != nil {
			return Config{}, err
		}
	}
	// A registry that is thrown away validates the rules the way the server's registry will.
	if err := failpoint.NewRegistry().SetRules(0, c.failpointRules()); err != nil {
		return Config{}, err
	}
	return c, nil
}

func (c Config) failpointRules() []failpoint.Rule {
	rules := make([]failpoint.Rule, len(c.Rules))
	for i, r := range c.Rules {
		rules[i] = failpoint.Rule{
			Key:                   r.Key,
			ActivationProbability: probability(r.ActivationProbability),
			Probability:           probability(r.Probability),
		}
	}
	return rules
}

func probability(p *float64) float64 {
	if p == nil {
		return 1
	}
	return *p
}

// exactIntegers rejects a float for an integer field unless it is exactly an integer in range, since
// mapstructure truncates: a seed of 0.5 would become 0.
func exactIntegers(_, to reflect.Type, data any) (any, error) {
	v := reflect.Indirect(reflect.ValueOf(data))
	if !v.IsValid() || !v.CanFloat() {
		return data, nil
	}
	f := v.Float()
	if to.Kind() == reflect.Uint64 && (math.IsNaN(f) || f != math.Trunc(f) || f < 0 || f >= 1<<64) {
		return nil, fmt.Errorf("%v is not an integer in range for %s", f, to)
	}
	return data, nil
}
