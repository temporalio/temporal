package testing

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/callbacks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
)

// NewCallbacksValidatorConfig returns a valid callbacks.ValidatorConfig that can be
// used to create a new callbacks.Validator. Tests can override fields to set arbitrary
// limits for aspects of the Validator to be tested.
func NewCallbacksValidatorConfig() callbacks.ValidatorConfig {
	allowAllAddresses := callbacks.AddressMatchRules{
		Rules: []callbacks.AddressMatchRule{
			{Regexp: regexp.MustCompile(`.*`), AllowInsecure: true},
		},
	}
	return callbacks.ValidatorConfig{
		TotalCallbacksMaxSize:            func(string) int { return 2 * 1024 * 1024 },
		MaxCallbacksPerExecution:         func(string) int { return 10 },
		MaxIDLengthLimit:                 func() int { return 100 },
		URLMaxLength:                     func(string) int { return 1000 },
		HeaderMaxSize:                    func(string) int { return 4096 },
		EndpointRules:                    func(string) callbacks.AddressMatchRules { return allowAllAddresses },
		RejectNexusHeaders:               func(string) bool { return false },
		MetricsHandler:                   metrics.NoopMetricsHandler,
		Logger:                           log.NewNoopLogger(),
		MaxServiceNameLength:             func(string) int { return 100 },
		MaxOperationNameLength:           func(string) int { return 100 },
		NexusHandlerSourceContextMaxSize: func(string) int { return 1000 },
	}
}

// NewCallbacksValidator returns a new [callbacks.Validator] using cfg. Tests that need
// custom limits start from [NewCallbacksValidatorConfig] and override individual fields.
func NewCallbacksValidator(t *testing.T, cfg callbacks.ValidatorConfig) callbacks.Validator {
	t.Helper()

	v, err := callbacks.NewValidator(cfg, nil)
	require.NoError(t, err)
	return v
}
