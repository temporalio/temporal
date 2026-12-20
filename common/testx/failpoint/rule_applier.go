package failpoint

import (
	"math/rand/v2"
	"slices"
)

// RuleSetApplier installs the rules that one configuration source gives it on a registry. A new
// value replaces the rules that the applier installed before and leaves rules that someone else set.
// It is not safe for concurrent use: the caller serializes Apply and Release.
type RuleSetApplier struct {
	registry   *Registry
	dimensions map[string]Dimension

	// installed is the set on the registry that Release has to remove.
	installed RuleSet
	// generated is the seed picked for a value without one. It is picked once, so changing the rules
	// does not change the draws of the rules that stay.
	generated *uint64
}

// NewRuleSetApplier returns an applier of rules to registry. dimensions maps the names that the scope
// of a rule may use to their dimensions.
func NewRuleSetApplier(registry *Registry, dimensions map[string]Dimension) *RuleSetApplier {
	return &RuleSetApplier{registry: registry, dimensions: dimensions}
}

// ApplyResult describes what an Apply did to the registry.
type ApplyResult struct {
	// Installed reports that rules different from the earlier ones are now on the registry.
	Installed bool
	// Removed reports that the earlier rules are gone and no others replaced them.
	Removed bool
	// Seed is the seed of the rules, and SeedGenerated reports that the applier picked it.
	Seed          uint64
	SeedGenerated bool
	// Rules is the number of rules on the registry from the applier.
	Rules int
}

// Apply installs the rules of raw, a rule set as DecodeRules takes it, and removes the rules of the
// previous value. If raw is invalid, Apply returns the error and keeps the previous rules.
//
// A value without rules leaves the registry alone unless the applier installed rules before, because
// a caller can hand the applier a registry that already has rules.
func (a *RuleSetApplier) Apply(raw any) (ApplyResult, error) {
	spec, err := DecodeRules(raw)
	if err != nil {
		return ApplyResult{}, err
	}
	set, err := spec.Resolve(a.dimensions, a.seedOf(spec, len(spec.Rules) > 0))
	if err != nil {
		return ApplyResult{}, err
	}
	previous := a.installed
	if len(set.Rules) == 0 && len(previous.Rules) == 0 {
		return ApplyResult{}, nil
	}
	if err := a.install(set); err != nil {
		return ApplyResult{}, err
	}
	return ApplyResult{
		Installed: len(set.Rules) > 0 &&
			(set.Seed != previous.Seed || !slices.EqualFunc(set.Rules, previous.Rules, Rule.Equal)),
		Removed:       len(set.Rules) == 0 && len(previous.Rules) > 0,
		Seed:          set.Seed,
		SeedGenerated: spec.Seed == nil,
		Rules:         len(set.Rules),
	}, nil
}

// Release removes the rules that the applier installed and leaves rules that someone else set.
func (a *RuleSetApplier) Release() error {
	return a.install(RuleSet{})
}

func (a *RuleSetApplier) install(set RuleSet) error {
	if len(set.Rules) == 0 {
		if len(a.installed.Rules) > 0 {
			a.registry.ClearRules(a.installed)
		}
	} else if err := a.registry.SetRules(set); err != nil {
		return err
	}
	a.installed = set
	return nil
}

// seedOf returns the seed of spec. Without one, it returns the seed that the applier picks the first
// time that rules need one.
func (a *RuleSetApplier) seedOf(spec RuleSetSpec, needed bool) uint64 {
	if spec.Seed != nil {
		return *spec.Seed
	}
	if needed && a.generated == nil {
		//nolint:gosec // the seed makes a run repeatable; it is not a secret
		a.generated = new(rand.Uint64())
	}
	if a.generated == nil {
		return 0
	}
	return *a.generated
}
