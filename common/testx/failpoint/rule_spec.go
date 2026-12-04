package failpoint

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// RuleSetSpec is a RuleSet as data, for a configuration file.
type RuleSetSpec struct {
	// Seed makes the decisions repeatable. Nil: Resolve uses its fallback seed.
	Seed  *uint64    `json:"seed"`
	Rules []RuleSpec `json:"rules"`
}

// Resolve turns the spec into a RuleSet. dimensions maps the names a Scope may use to their
// dimensions. The set has the spec's seed, or fallbackSeed if the spec has none. Resolve returns an
// error for invalid rules. errors maps configured error names to their values.
func (s RuleSetSpec) Resolve(dimensions map[string]Dimension, fallbackSeed uint64, errors map[string]error) (RuleSet, error) {
	rules := make([]Rule, len(s.Rules))
	for i, rs := range s.Rules {
		matcher, err := rs.matcher(dimensions)
		if err != nil {
			return RuleSet{}, fmt.Errorf("invalid failpoint rule %d (%q): %w", i, rs.Key, err)
		}
		activation, err := requiredProbability("activationProbability", rs.ActivationProbability)
		if err != nil {
			return RuleSet{}, fmt.Errorf("invalid failpoint rule %d (%q): %w", i, rs.Key, err)
		}
		rule := Rule{Key: KeyPattern(rs.Key), Scope: matcher, ActivationProbability: activation}
		if rs.Delay != nil && (rs.Errors != nil || rs.errorsIsNull) {
			return RuleSet{}, fmt.Errorf("invalid failpoint rule %d (%q): errors are not allowed with delay", i, rs.Key)
		}
		if rs.Errors != nil {
			if len(rs.Errors) == 0 {
				return RuleSet{}, fmt.Errorf("invalid failpoint rule %d (%q): errors must not be empty", i, rs.Key)
			}
			if rs.Probability != nil || rs.probabilityIsNull {
				return RuleSet{}, fmt.Errorf("invalid failpoint rule %d (%q): probability is not allowed with errors", i, rs.Key)
			}
			rule.Errors, err = rs.errorChoices(errors)
		} else {
			rule.Probability, err = requiredProbability("probability", rs.Probability)
		}
		if err != nil {
			return RuleSet{}, fmt.Errorf("invalid failpoint rule %d (%q): %w", i, rs.Key, err)
		}
		if rs.Delay != nil {
			rule.Delay, err = rs.Delay.resolve()
			if err != nil {
				return RuleSet{}, fmt.Errorf("invalid failpoint rule %d (%q): %w", i, rs.Key, err)
			}
		}
		rules[i] = rule
	}
	// A throwaway registry validates the rules as a real one will.
	set := RuleSet{Seed: fallbackSeed, Rules: rules}
	if s.Seed != nil {
		set.Seed = *s.Seed
	}
	if err := NewRegistry().SetRules(set); err != nil {
		return RuleSet{}, fmt.Errorf("invalid failpoint rules: %w", err)
	}
	return set, nil
}

// RuleSpec is the configuration form of Rule. A switch or delay rule with an omitted probability
// never fires, so Resolve returns an error for a rule that leaves one out instead of reading it as 0.
type RuleSpec struct {
	// Key is a declared key name or a pattern in which "*" matches any text.
	Key string `json:"key"`
	// Scope limits the rule to executions that report these dimension values (dimension name ->
	// value). An empty scope matches every execution. Values must be nonempty.
	Scope                 map[string]string `json:"scope"`
	ActivationProbability *float64          `json:"activationProbability"`
	Probability           *float64          `json:"probability,omitzero"`
	// Errors maps catalog names to required probabilities. Omit Probability when Errors is set.
	Errors map[string]*float64 `json:"errors,omitzero"`
	Delay  *DelaySpec          `json:"delay,omitzero"`

	probabilityIsNull bool
	errorsIsNull      bool
}

// DelaySpec is a DelayRange as data. Max is required and Min defaults to zero.
type DelaySpec struct {
	Min *string `json:"min,omitzero"`
	Max *string `json:"max"`
}

func (d DelaySpec) resolve() (*DelayRange, error) {
	if d.Max == nil {
		return nil, errors.New("delay.max is required")
	}
	maxDelay, err := time.ParseDuration(*d.Max)
	if err != nil {
		return nil, fmt.Errorf("delay.max: %w", err)
	}
	span := &DelayRange{Max: maxDelay}
	if d.Min != nil {
		span.Min, err = time.ParseDuration(*d.Min)
		if err != nil {
			return nil, fmt.Errorf("delay.min: %w", err)
		}
	}
	return span, nil
}

func (rs *RuleSpec) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	type ruleSpecFields RuleSpec
	fields := struct {
		*ruleSpecFields
		Probability jsontext.Value `json:"probability"`
		Errors      jsontext.Value `json:"errors"`
	}{ruleSpecFields: (*ruleSpecFields)(rs)}
	if err := json.UnmarshalDecode(dec, &fields); err != nil {
		return err
	}
	if len(fields.Errors) != 0 {
		rs.errorsIsNull = fields.Errors.Kind() == 'n'
		if err := json.Unmarshal(fields.Errors, &rs.Errors, dec.Options()); err != nil {
			return fmt.Errorf("errors: %w", err)
		}
	}
	if len(fields.Probability) == 0 {
		return nil
	}
	rs.probabilityIsNull = fields.Probability.Kind() == 'n'
	if err := json.Unmarshal(fields.Probability, &rs.Probability, dec.Options()); err != nil {
		return fmt.Errorf("probability: %w", err)
	}
	return nil
}

func (rs RuleSpec) errorChoices(catalog map[string]error) ([]ErrorChoice, error) {
	choices := make([]ErrorChoice, 0, len(rs.Errors))
	// Sorted names make the draws independent of the map order.
	for _, name := range slices.Sorted(maps.Keys(rs.Errors)) {
		err, ok := catalog[name]
		if !ok {
			return nil, fmt.Errorf("unknown error %q; known errors: %s", name, strings.Join(slices.Sorted(maps.Keys(catalog)), ", "))
		}
		weight := rs.Errors[name]
		if weight == nil {
			return nil, fmt.Errorf("error %q requires a numeric probability", name)
		}
		choices = append(choices, ErrorChoice{Err: err, Probability: *weight})
	}
	return choices, nil
}

func (rs RuleSpec) matcher(dimensions map[string]Dimension) (Matcher, error) {
	if len(rs.Scope) > maxScopeValues {
		return Matcher{}, fmt.Errorf("scope has %d entries, at most %d are supported", len(rs.Scope), maxScopeValues)
	}
	matcher := AnyScope
	seen := make(map[Dimension]bool, len(rs.Scope))
	// Sort the names so the first validation error is deterministic.
	for _, name := range slices.Sorted(maps.Keys(rs.Scope)) {
		dimension, ok := dimensions[name]
		if !ok {
			return Matcher{}, fmt.Errorf("unknown scope dimension %q; known dimensions: %s",
				name, strings.Join(slices.Sorted(maps.Keys(dimensions)), ", "))
		}
		if dimension == (Dimension{}) {
			return Matcher{}, fmt.Errorf("scope dimension %q maps to the zero dimension", name)
		}
		value := rs.Scope[name]
		if value == "" {
			return Matcher{}, fmt.Errorf("scope dimension %q has an empty value", name)
		}
		// Two names can map to one dimension, which And rejects as a panic, so check here.
		if seen[dimension] {
			return Matcher{}, fmt.Errorf("scope dimension %q repeats the dimension of another entry", name)
		}
		seen[dimension] = true
		matcher = matcher.And(dimension.Matches(value))
	}
	return matcher, nil
}

// DecodeRules decodes raw, such as a value read from YAML, to a RuleSetSpec. Names are
// case-insensitive. It returns an error for an unknown field or a field of the wrong type, such as
// a fractional or negative seed. A nil raw gives the zero RuleSetSpec; a RuleSetSpec or a
// *RuleSetSpec is returned as it is.
//
// encoding/json/v2 matches names case-sensitively and ignores unknown names by default, so
// DecodeRules asks for case-insensitive names and for an error on a name that no field has.
func DecodeRules(raw any) (_ RuleSetSpec, err error) {
	// Marshal may panic on a value that is not data, for example in a custom marshaler.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("invalid failpoint rules: %v", r)
		}
	}()
	switch v := raw.(type) {
	case nil:
		return RuleSetSpec{}, nil
	case RuleSetSpec:
		return v, nil
	case *RuleSetSpec:
		if v == nil {
			return RuleSetSpec{}, nil
		}
		return *v, nil
	}
	data, err := json.Marshal(raw)
	if err != nil {
		return RuleSetSpec{}, fmt.Errorf("invalid failpoint rules: %w", err)
	}
	// Unmarshal rejects trailing data and duplicate names. The options make an unknown name an error
	// and field names case-insensitive.
	var spec RuleSetSpec
	if err := json.Unmarshal(data, &spec, json.RejectUnknownMembers(true), json.MatchCaseInsensitiveNames(true)); err != nil {
		return RuleSetSpec{}, fmt.Errorf("invalid failpoint rules: %w", err)
	}
	return spec, nil
}

func requiredProbability(name string, p *float64) (float64, error) {
	if p == nil {
		return 0, fmt.Errorf("%s is required", name)
	}
	return *p, nil
}
