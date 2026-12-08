package faultinjection

import (
	"context"
	"fmt"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/testx/failpoint"
)

const ruleErrorHeader = "fault injection error injected by a failpoint rule"

// The errors that a failpoint rule can name, declared once for the process. The names start with
// the owner, as in persistence.Timeout, so that other packages can declare their own.
var (
	ErrRuleShardOwnershipLost = failpoint.DeclareError("persistence.ShardOwnershipLost", namedError("ShardOwnershipLost", ruleErrorHeader))
	ErrRuleTimeout            = failpoint.DeclareError("persistence.Timeout", namedError("Timeout", ruleErrorHeader))
	ErrRuleResourceExhausted  = failpoint.DeclareError("persistence.ResourceExhausted", namedError("ResourceExhausted", ruleErrorHeader))
	ErrRuleUnavailable        = failpoint.DeclareError("persistence.Unavailable", namedError("Unavailable", ruleErrorHeader))
)

func namedError(errName, header string) error {
	switch errName {
	case "ShardOwnershipLost":
		return &persistence.ShardOwnershipLostError{Msg: fmt.Sprintf("%s: persistence.ShardOwnershipLostError", header)}
	case "DeadlineExceeded":
		// Real persistence store never returns context.DeadlineExceeded error. It returns persistence.TimeoutError instead.
		// Therefor "DeadlineExceeded" shouldn't be used with fault injection. Use "Timeout" instead.
		return fmt.Errorf("%s: %w", header, context.DeadlineExceeded)
	case "Timeout":
		return &persistence.TimeoutError{Msg: fmt.Sprintf("%s: persistence.TimeoutError", header)}
	case "ResourceExhausted":
		return &serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
			Message: fmt.Sprintf("%s: serviceerror.ResourceExhausted", header),
		}
	case "Unavailable":
		return serviceerror.NewUnavailablef("%s: serviceerror.Unavailable", header)
	default:
		return nil
	}
}
