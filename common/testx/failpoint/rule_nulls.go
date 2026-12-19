package failpoint

import "fmt"

// ValidateExplicitNulls rejects explicit null fields retained by DecodeRules that serialization
// would otherwise omit.
func (s RuleSetSpec) ValidateExplicitNulls() error {
	for i, rule := range s.Rules {
		key := rule.Key
		if len(key) > 128 {
			key = key[:128] + "…"
		}
		switch {
		case rule.faultsIsNull:
			return fmt.Errorf("invalid failpoint rule %d (%q): faults must not be null", i, key)
		case rule.errorsIsNull:
			return fmt.Errorf("invalid failpoint rule %d (%q): errors must not be null", i, key)
		case rule.delayIsNull:
			return fmt.Errorf("invalid failpoint rule %d (%q): delay must not be null", i, key)
		}
		for j, fault := range rule.Faults {
			if fault.delayIsNull {
				return fmt.Errorf("invalid failpoint rule %d (%q): fault %d: delay must not be null", i, key, j)
			}
		}
	}
	return nil
}
