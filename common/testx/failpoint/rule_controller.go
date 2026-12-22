package failpoint

import (
	"errors"
	"fmt"
	"sync"
)

var (
	// ErrRulesOwned is returned by RuleController.ApplyControl while the configuration source holds rules.
	ErrRulesOwned = errors.New("failpoint: the configuration owns the rules")
	// ErrRulesClosed is returned by RuleController.ApplyControl after CloseControl.
	ErrRulesClosed = errors.New("failpoint: remote rule control is closed")
	// ErrInvalidRules is returned by RuleController.ApplyControl for a rule set that the registry rejects.
	ErrInvalidRules = errors.New("failpoint: invalid rules")
)

// RuleController arbitrates the writers of the rules of one registry: a configuration source
// and control. While the configuration holds rules, control writes
// fail with ErrRulesOwned, and rules that the configuration installs replace those of control. It
// serializes the writes of both.
type RuleController struct {
	registry *Registry
	config   *RuleSetApplier

	mu sync.Mutex
	// configRules is the number of rules that the configuration installed.
	configRules   int
	removeControl func()
	controlClosed bool
}

// NewRuleController returns a controller of the rules of registry. dimensions maps the names that the
// scope of a rule of the configuration may use to their dimensions. It panics for nil or FromCtx.
func NewRuleController(registry *Registry, dimensions map[string]Dimension) *RuleController {
	if registry == nil || registry.ctxSource {
		//nolint:forbidigo // a rule controller needs a registry that can hold rules
		panic("failpoint: a rule controller needs a concrete registry")
	}
	return &RuleController{registry: registry, config: NewRuleSetApplier(registry, dimensions)}
}

// Registry returns the registry whose rules the controller manages.
func (c *RuleController) Registry() *Registry {
	return c.registry
}

// ApplyConfig installs the rules of the configuration value raw, as DecodeRules takes it, and
// displaces the rules of control if raw has rules. An invalid value leaves the previous rules in place.
func (c *RuleController) ApplyConfig(raw any) (ApplyResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	result, err := c.config.Apply(raw)
	if err != nil {
		return result, err
	}
	c.configRules = result.Rules
	if result.Rules > 0 {
		c.removeControl = nil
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

// ApplyControl installs set on behalf of control, in place of the rules that control
// installed before. It returns ErrRulesOwned while the configuration holds rules, ErrRulesClosed after
// CloseControl, and ErrInvalidRules for a set that the registry rejects.
func (c *RuleController) ApplyControl(set RuleSet) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.controlClosed {
		return ErrRulesClosed
	}
	if c.configRules > 0 {
		return ErrRulesOwned
	}
	remove, err := c.registry.InstallRules(set)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidRules, err)
	}
	c.removeControl = remove
	return nil
}

// CloseControl stops writes of control and removes the rules that it installed, which releases
// the delays that they hold.
func (c *RuleController) CloseControl() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.controlClosed = true
	if c.removeControl != nil {
		c.removeControl()
		c.removeControl = nil
	}
}
