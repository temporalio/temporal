package failpoint

import (
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// RuleSetSpec is a RuleSet as data, for a configuration file.
type RuleSetSpec struct {
	// Seed makes the decisions repeatable. Nil: Resolve uses its fallback seed.
	Seed  *uint64    `json:"seed"`
	Rules []RuleSpec `json:"rules"`
}

// Resolve turns the spec into a RuleSet. dimensions maps the names a Scope may use to their
// dimensions. The set has the spec's seed, or fallbackSeed if the spec has none. Resolve returns an
// error if a scope is not valid for the dimensions or the rules are not valid for
// Registry.SetRules, and the error says which rule it is.
func (s RuleSetSpec) Resolve(dimensions map[string]Dimension, fallbackSeed uint64) (RuleSet, error) {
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
		probability, err := requiredProbability("probability", rs.Probability)
		if err != nil {
			return RuleSet{}, fmt.Errorf("invalid failpoint rule %d (%q): %w", i, rs.Key, err)
		}
		rules[i] = Rule{Key: KeyPattern(rs.Key), Scope: matcher, ActivationProbability: activation, Probability: probability}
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

// RuleSpec is Rule as data. Both probabilities are required: an omitted field in a Rule is 0, which
// never fires, so Resolve returns an error for a rule that leaves one out instead of reading it as 0.
type RuleSpec struct {
	// Key is a declared key name or a pattern in which "*" matches any text.
	Key string `json:"key"`
	// Scope limits the rule to executions that report these dimension values (dimension name ->
	// value). An empty scope matches every execution. Values must be nonempty.
	Scope                 map[string]string `json:"scope"`
	ActivationProbability *float64          `json:"activationProbability"`
	Probability           *float64          `json:"probability"`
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
