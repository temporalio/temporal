package testcore

import (
	"testing"

	matchingclient "go.temporal.io/server/client/matching"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/server/service/matching"
	"go.temporal.io/testx/failpoint/failpointtest"
	testonlyfailpoint "go.temporal.io/testx/failpoint/testonlyfailpoint"
)

// MatchingBehavior describes a test scenario for matching service behavior.
type MatchingBehavior struct {
	ForceTaskForward bool
	ForcePollForward bool
	ForceAsync       bool
}

type hookInjector interface {
	InjectHook(hook testonlyfailpoint.Hook) (cleanup func())
	T() *testing.T
	NamespaceID() namespace.ID
	GetTestCluster() *TestCluster
}

// Name returns a descriptive name for this behavior combination.
func (b MatchingBehavior) Name() string {
	name := "NoTaskForward"
	if b.ForceTaskForward {
		name = "ForceTaskForward"
	}
	if b.ForcePollForward {
		name += "ForcePollForward"
	} else {
		name += "NoPollForward"
	}
	if b.ForceAsync {
		name += "ForceAsync"
	} else {
		name += "AllowSync"
	}
	return name
}

// Options returns the TestOptions to configure matching behavior.
func (b MatchingBehavior) Options() []TestOption {
	opts := []TestOption{
		WithDynamicConfig(dynamicconfig.MatchingForwarderMaxChildrenPerNode, 3),
	}
	if b.ForceTaskForward || b.ForcePollForward {
		opts = append(opts,
			WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 13),
			WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 13),
		)
	} else {
		opts = append(opts,
			WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 1),
			WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 1),
		)
	}
	return opts
}

// InjectHooks injects the test hooks for this matching behavior.
func (b MatchingBehavior) InjectHooks(env hookInjector) {
	if b.ForceTaskForward {
		env.InjectHook(testonlyfailpoint.NewValueHook(matchingclient.MatchingLBForceWritePartition, 11, failpointscope.NamespaceID.Matches[namespace.ID]))
	} else {
		env.InjectHook(testonlyfailpoint.NewValueHook(matchingclient.MatchingLBForceWritePartition, 0, failpointscope.NamespaceID.Matches[namespace.ID]))
	}
	if b.ForcePollForward {
		env.InjectHook(testonlyfailpoint.NewValueHook(matchingclient.MatchingLBForceReadPartition, 5, failpointscope.NamespaceID.Matches[namespace.ID]))
	} else {
		env.InjectHook(testonlyfailpoint.NewValueHook(matchingclient.MatchingLBForceReadPartition, 0, failpointscope.NamespaceID.Matches[namespace.ID]))
	}
	if b.ForceAsync {
		// The failpoint may not fire because tests don't always add a task from history.
		injectFailpointIn(env.T(), env.GetTestCluster(), env.NamespaceID(),
			matching.SkipSyncMatch, failpointtest.MayNotFire()).On()
	}
}

// AllMatchingBehaviors returns all 8 combinations of matching behaviors for testing.
func AllMatchingBehaviors() []MatchingBehavior {
	var behaviors []MatchingBehavior
	for _, forcePollForward := range []bool{false, true} {
		for _, forceTaskForward := range []bool{false, true} {
			for _, forceAsync := range []bool{false, true} {
				behaviors = append(behaviors, MatchingBehavior{
					ForceTaskForward: forceTaskForward,
					ForcePollForward: forcePollForward,
					ForceAsync:       forceAsync,
				})
			}
		}
	}
	return behaviors
}
