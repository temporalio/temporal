package failpointcontrol

import (
	"errors"

	"go.temporal.io/testx/failpoint"
)

// These are the domain errors returned by Control. Use errors.Is to test them.
var (
	ErrNotFound        = errors.New("unknown failpoint")
	ErrInvalidArgument = errors.New("invalid failpoint argument")
	ErrProcessOwned    = errors.New("failpoint is registered by the process")
	ErrLimit           = errors.New("failpoint control limit reached")
	ErrClosed          = errors.New("failpoint control is shutting down")
	ErrConflict        = errors.New("request_id was used for a different operation")
	ErrNotBlocked      = failpoint.ErrNotBlocked
	ErrRulesOwned      = failpoint.ErrRulesOwned
	ErrRulesClosed     = failpoint.ErrRulesClosed
)
