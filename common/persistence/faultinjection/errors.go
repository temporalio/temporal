package faultinjection

import (
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/testx/failpoint"
)

const injectedBy = "fault injection error injected by a failpoint rule: "

// The errors that a failpoint rule can name, declared once for the process. The names start with
// the owner, as in persistence.Timeout, so that other packages can declare their own.
var (
	ErrRuleShardOwnershipLost = failpoint.DeclareError(
		"persistence.ShardOwnershipLost",
		&persistence.ShardOwnershipLostError{Msg: injectedBy + "persistence.ShardOwnershipLostError"},
	)
	ErrRuleTimeout = failpoint.DeclareError(
		"persistence.Timeout",
		&persistence.TimeoutError{Msg: injectedBy + "persistence.TimeoutError"},
	)
	ErrRuleResourceExhausted = failpoint.DeclareError(
		"persistence.ResourceExhausted",
		&serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
			Message: injectedBy + "serviceerror.ResourceExhausted",
		},
	)
	ErrRuleUnavailable = failpoint.DeclareError(
		"persistence.Unavailable",
		serviceerror.NewUnavailable(injectedBy+"serviceerror.Unavailable"),
	)
)
