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

// RuleSpec is Rule as data. Unlike Rule, an absent probability is 1, so a rule with only a key
// fires it.
type RuleSpec struct {
	// Key is the name of a declared key, or a pattern in which "*" matches any text.
	Key string `json:"key"`
	// Scope limits the rule to the executions that report these values of these dimensions:
	// dimension name -> value. Empty: every execution. At most one entry for now, since a Matcher
	// selects on one dimension. A value must not be empty.
	Scope                 map[string]string `json:"scope"`
	ActivationProbability *float64          `json:"activationProbability"`
	Probability           *float64          `json:"probability"`
}

// DecodeRules decodes raw, for example a value that was read from YAML, to a RulesSpec. Names are
// case-insensitive. It returns an error for a field that is unknown or has the wrong type, such
// as a fractional or negative seed. A nil raw is the zero RulesSpec, and a RulesSpec or a
// *RulesSpec is returned as it is.
//
// It decodes with encoding/json/v2, whose names are case-sensitive unless told otherwise, so it
// asks for case-insensitive names, and for an error on a name that no field has.
func DecodeRules(raw any) (_ RulesSpec, err error) {
	// Marshal of a value that is not data may panic, in a custom marshaler for example.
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
	// Unmarshal rejects data after the value, and duplicate names. A name that no field has is an
	// error, and the names of the fields are case-insensitive.
	var spec RulesSpec
	if err := json.Unmarshal(data, &spec, json.RejectUnknownMembers(true), json.MatchCaseInsensitiveNames(true)); err != nil {
		return RulesSpec{}, fmt.Errorf("invalid failpoint rules: %w", err)
	}
	return spec, nil
}

// Resolve resolves the rules of the spec. dimensions maps the names that a Scope may use to the
// dimensions that they stand for. It returns an error if a scope is not valid for them, or if the
// list is not valid for Registry.SetRules, and says which rule it is.
func (s RulesSpec) Resolve(dimensions map[string]Dimension) ([]Rule, error) {
	rules := make([]Rule, len(s.Rules))
	for i, rs := range s.Rules {
		matcher, err := rs.matcher(dimensions)
		if err != nil {
			return nil, fmt.Errorf("invalid failpoint rule %d (%q): %w", i, rs.Key, err)
		}
		rules[i] = Rule{
			Key:                   rs.Key,
			Scope:                 matcher,
			ActivationProbability: probabilityOrOne(rs.ActivationProbability),
			Probability:           probabilityOrOne(rs.Probability),
		}
	}
	// A registry that is thrown away validates the rules the way a real one will.
	if err := NewRegistry().SetRules(0, rules); err != nil {
		return nil, fmt.Errorf("invalid failpoint rules: %w", err)
	}
	return rules, nil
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

func probabilityOrOne(p *float64) float64 {
	if p == nil {
		return 1
	}
	return *p
}
