package faultinjection

import (
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/testx/failpoint"
)

const injectedBy = "fault injection error injected by a failpoint rule: "

// The errors that a failpoint rule can name, declared once for the process. The names start with
// the owner, as in persistence.timeout, so that other packages can declare their own.
var (
	ErrRuleShardOwnershipLost = failpoint.DeclareError(
		"persistence.shard_ownership_lost",
		&persistence.ShardOwnershipLostError{Msg: injectedBy + "persistence.ShardOwnershipLostError"},
	)
	_ = failpoint.DeclareError(
		"persistence.timeout",
		&persistence.TimeoutError{Msg: injectedBy + "persistence.TimeoutError"},
	)
	_ = failpoint.DeclareError(
		"persistence.resource_exhausted",
		&serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
			Message: injectedBy + "serviceerror.ResourceExhausted",
		},
	)
	_ = failpoint.DeclareError(
		"persistence.unavailable",
		serviceerror.NewUnavailable(injectedBy+"serviceerror.Unavailable"),
	)
)
