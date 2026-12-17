package failpoint

import (
	"errors"
	"fmt"
	"sync"
)

var (
	// ErrRulesOwned is returned by RuleController.ApplyRemote while the configuration source holds rules.
	ErrRulesOwned = errors.New("failpoint: the configuration owns the rules")
	// ErrRulesClosed is returned by RuleController.ApplyRemote after CloseRemote.
	ErrRulesClosed = errors.New("failpoint: remote rule control is closed")
	// ErrInvalidRules is returned by RuleController.ApplyRemote for a rule set that the registry rejects.
	ErrInvalidRules = errors.New("failpoint: invalid rules")
)

// RuleController arbitrates the writers of the rules of one registry: a configuration source, such as
// a dynamic config setting, and remote control. While the configuration holds rules, remote writes
// fail with ErrRulesOwned, and rules that the configuration installs replace the remote ones. It
// serializes the writes of both.
type RuleController struct {
	registry *Registry
	config   *RuleSetApplier

	mu sync.Mutex
	// configRules is the number of rules that the configuration installed.
	configRules  int
	remoteSet    RuleSet
	remoteClosed bool
}

// NewRuleController returns a controller of the rules of registry. dimensions maps the names that the
// scope of a rule of the configuration may use to their dimensions.
func NewRuleController(registry *Registry, dimensions map[string]Dimension) *RuleController {
	return &RuleController{registry: registry, config: NewRuleSetApplier(registry, dimensions)}
}

// ApplyConfig installs the rules of the configuration value raw, as RuleSetApplier.Apply does, and
// displaces the rules of remote control if raw has rules.
func (c *RuleController) ApplyConfig(raw any) (ApplyResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	result, err := c.config.Apply(raw)
	if err != nil {
		return result, err
	}
	c.configRules = result.Rules
	if result.Rules > 0 {
		c.remoteSet = RuleSet{}
	}
	return result, nil
}

// ReleaseConfig removes the rules that the configuration installed.
func (c *RuleController) ReleaseConfig() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.configRules = 0
	return c.config.Release()
}

// ApplyRemote installs set on behalf of remote control, in place of the rules that remote control
// installed before. It returns ErrRulesOwned while the configuration holds rules, ErrRulesClosed after
// CloseRemote, and ErrInvalidRules for a set that the registry rejects.
func (c *RuleController) ApplyRemote(set RuleSet) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.remoteClosed {
		return ErrRulesClosed
	}
	if c.configRules > 0 {
		return ErrRulesOwned
	}
	// The controller keeps its own copy to find the rules again at close, so the caller can edit its set.
	set = set.clone()
	if err := c.registry.SetRules(set); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidRules, err)
	}
	c.remoteSet = set
	return nil
}

// CloseRemote stops writes of remote control and removes the rules that it installed, which releases
// the delays that they hold.
func (c *RuleController) CloseRemote() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.remoteClosed = true
	if len(c.remoteSet.Rules) > 0 {
		c.registry.ClearRules(c.remoteSet)
		c.remoteSet = RuleSet{}
	}
}
