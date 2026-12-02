package failpoint

import (
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// RulesSpec is a list of rules as data, for a configuration file.
type RulesSpec struct {
	// Seed makes the decisions repeatable. Nil: the caller picks one.
	Seed  *uint64    `json:"seed"`
	Rules []RuleSpec `json:"rules"`
}

// Resolve turns the spec into rules. dimensions maps the names a Scope may use to their dimensions.
// It returns an error if a scope is not valid for them or the list is not valid for
// Registry.SetRules, and the error says which rule it is.
func (s RulesSpec) Resolve(dimensions map[string]Dimension) ([]Rule, error) {
	rules := make([]Rule, len(s.Rules))
	for i, rs := range s.Rules {
		matcher, err := rs.matcher(dimensions)
		if err != nil {
			return nil, fmt.Errorf("invalid failpoint rule %d (%q): %w", i, rs.Key, err)
		}
		activation, err := requiredProbability("activationProbability", rs.ActivationProbability)
		if err != nil {
			return nil, fmt.Errorf("invalid failpoint rule %d (%q): %w", i, rs.Key, err)
		}
		probability, err := requiredProbability("probability", rs.Probability)
		if err != nil {
			return nil, fmt.Errorf("invalid failpoint rule %d (%q): %w", i, rs.Key, err)
		}
		rules[i] = Rule{Key: KeyPattern(rs.Key), Scope: matcher, ActivationProbability: activation, Probability: probability}
	}
	// A throwaway registry validates the rules as a real one will.
	if err := NewRegistry().SetRules(0, rules); err != nil {
		return nil, fmt.Errorf("invalid failpoint rules: %w", err)
	}
	return rules, nil
}

// RuleSpec is Rule as data. Both probabilities are required: an omitted field in a Rule is 0, which
// never fires, so Resolve returns an error for a rule that leaves one out instead of reading it as 0.
type RuleSpec struct {
	// Key is a declared key name or a pattern in which "*" matches any text.
	Key string `json:"key"`
	// Scope limits the rule to executions that report these dimension values (dimension name ->
	// value). Empty: every execution. For now it has at most one entry, since a Matcher selects on one
	// dimension. A value must not be empty.
	Scope                 map[string]string `json:"scope"`
	ActivationProbability *float64          `json:"activationProbability"`
	Probability           *float64          `json:"probability"`
}

func (rs RuleSpec) matcher(dimensions map[string]Dimension) (Matcher, error) {
	switch len(rs.Scope) {
	case 0:
		return AnyScope, nil
	case 1:
	default:
		return Matcher{}, fmt.Errorf("scope has %d entries, at most one is supported", len(rs.Scope))
	}
	for name, value := range rs.Scope {
		dimension, ok := dimensions[name]
		if !ok {
			return Matcher{}, fmt.Errorf("unknown scope dimension %q; known dimensions: %s",
				name, strings.Join(slices.Sorted(maps.Keys(dimensions)), ", "))
		}
		if value == "" {
			return Matcher{}, fmt.Errorf("scope dimension %q has an empty value", name)
		}
		return dimension.Matches(value), nil
	}
	return Matcher{}, nil
}

// DecodeRules decodes raw, such as a value read from YAML, to a RulesSpec. Names are
// case-insensitive. It returns an error for an unknown field or a field of the wrong type, such as
// a fractional or negative seed. A nil raw gives the zero RulesSpec; a RulesSpec or a *RulesSpec is
// returned as it is.
//
// encoding/json/v2 matches names case-sensitively and ignores unknown names by default, so
// DecodeRules asks for case-insensitive names and for an error on a name that no field has.
func DecodeRules(raw any) (_ RulesSpec, err error) {
	// Marshal may panic on a value that is not data, for example in a custom marshaler.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("invalid failpoint rules: %v", r)
		}
	}()
	switch v := raw.(type) {
	case nil:
		return RulesSpec{}, nil
	case RulesSpec:
		return v, nil
	case *RulesSpec:
		if v == nil {
			return RulesSpec{}, nil
		}
		return *v, nil
	}
	data, err := json.Marshal(raw)
	if err != nil {
		return RulesSpec{}, fmt.Errorf("invalid failpoint rules: %w", err)
	}
	// Unmarshal rejects trailing data and duplicate names. The options make an unknown name an error
	// and field names case-insensitive.
	var spec RulesSpec
	if err := json.Unmarshal(data, &spec, json.RejectUnknownMembers(true), json.MatchCaseInsensitiveNames(true)); err != nil {
		return RulesSpec{}, fmt.Errorf("invalid failpoint rules: %w", err)
	}
	return spec, nil
}

func requiredProbability(name string, p *float64) (float64, error) {
	if p == nil {
		return 0, fmt.Errorf("%s is required", name)
	}
	return *p, nil
}
