//go:build test_dep

package testhooks_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/service/history/tasks"
	matchinghooks "go.temporal.io/server/service/matching/hooks"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
)

// These fixtures declare the native keys that each owner will supply during migration.
var (
	nativeTaskHookFactory           = testonlyfailpoint.NewValueKey[matchinghooks.TaskHookFactory]("matching.task_hook.factory", "Exercise the TaskHookFactory bridge binding.")
	nativeReadPartition             = testonlyfailpoint.NewValueKey[int]("matching.lb.force_read_partition", "Exercise the ReadPartition bridge binding.")
	nativeWritePartition            = testonlyfailpoint.NewValueKey[int]("matching.lb.force_write_partition", "Exercise the WritePartition bridge binding.")
	nativeSyncBatchSize             = testonlyfailpoint.NewValueKey[int]("worker.deployment.task_queues_in_deployment_sync_batch_size", "Exercise the SyncBatchSize bridge binding.")
	nativeIgnoreRevision            = testonlyfailpoint.NewValueKey[bool]("matching.routing.ignore_routing_config_revision_check", "Exercise the IgnoreRevision bridge binding.")
	nativeRegisterBackoff           = testonlyfailpoint.NewValueKey[time.Duration]("matching.deployment.register_error_backoff", "Exercise the RegisterBackoff bridge binding.")
	nativeForwardDelay              = testonlyfailpoint.NewValueKey[time.Duration]("matching.forwarder.forward_task_delay", "Exercise the ForwardDelay bridge binding.")
	nativeAssignmentError           = testonlyfailpoint.NewValueKey[func(string) error]("matching.single_session.assignment_error", "Exercise the AssignmentError bridge binding.")
	nativeReplicationInterceptor    = testonlyfailpoint.NewValueKey[func(*replicationspb.ReplicationTask, func() error) error]("history.replication.task_interceptor", "Exercise the ReplicationInterceptor bridge binding.")
	nativeReplicationDLQInterceptor = testonlyfailpoint.NewValueKey[func(*persistencespb.ReplicationTaskInfo, func() error) error]("history.replication.dlq_write_interceptor", "Exercise the ReplicationDLQInterceptor bridge binding.")
	nativeRetainOperation           = testonlyfailpoint.NewValueKey[bool]("history.nexus.retain_timed_out_operation", "Exercise the RetainOperation bridge binding.")
	nativePassiveReplication        = testonlyfailpoint.NewValueKey[tasks.HistoryPassiveReplicationTestHook]("history.passive_replication.test", "Exercise the PassiveReplication bridge binding.")
	nativeDLQRulesPublished         = testonlyfailpoint.NewValueKey[func()]("history.dlq.error_rules_published", "Exercise the DLQRulesPublished bridge binding.")
)

type LegacyBindingsSuite struct {
	parallelsuite.Suite[*LegacyBindingsSuite]
}

func TestLegacyBindingsSuite(t *testing.T) {
	parallelsuite.Run(t, &LegacyBindingsSuite{})
}

func (s *LegacyBindingsSuite) TestBindings() {
	const id = namespace.ID("example")
	const name = namespace.Name("example")
	idDimension := testonlyfailpoint.NewDimension("namespaceID")
	nameDimension := testonlyfailpoint.NewDimension("namespaceName")
	idMatcher, idScope := idDimension.Matches(id), idDimension.Is(id)
	nameMatcher, nameScope := nameDimension.Matches(name), nameDimension.Is(name)
	s.Run("MatchingTaskHookFactory", func(s *LegacyBindingsSuite) {
		var value matchinghooks.TaskHookFactory = &taskHookFactoryFixture{marker: 1}
		s.Equal([]matchinghooks.TaskHookFactory{value, value}, checkLegacyBinding(s.T(), testhooks.MatchingTaskHookFactory, nativeTaskHookFactory, id, value, idMatcher, idScope))
	})
	s.Run("MatchingLBForceReadPartition", func(s *LegacyBindingsSuite) {
		value := 0
		s.Equal([]int{value, value}, checkLegacyBinding(s.T(), testhooks.MatchingLBForceReadPartition, nativeReadPartition, id, value, idMatcher, idScope))
	})
	s.Run("MatchingLBForceWritePartition", func(s *LegacyBindingsSuite) {
		value := 7
		s.Equal([]int{value, value}, checkLegacyBinding(s.T(), testhooks.MatchingLBForceWritePartition, nativeWritePartition, id, value, idMatcher, idScope))
	})
	s.Run("TaskQueuesInDeploymentSyncBatchSize", func(s *LegacyBindingsSuite) {
		value := 20
		s.Equal([]int{value, value}, checkLegacyBinding(s.T(), testhooks.TaskQueuesInDeploymentSyncBatchSize, nativeSyncBatchSize, testonlyfailpoint.GlobalScope, value, testonlyfailpoint.AnyScope))
	})
	s.Run("MatchingIgnoreRoutingConfigRevisionCheck", func(s *LegacyBindingsSuite) {
		value := true
		s.Equal([]bool{value, value}, checkLegacyBinding(s.T(), testhooks.MatchingIgnoreRoutingConfigRevisionCheck, nativeIgnoreRevision, id, value, idMatcher, idScope))
	})
	s.Run("MatchingDeploymentRegisterErrorBackoff", func(s *LegacyBindingsSuite) {
		value := 2 * time.Second
		s.Equal([]time.Duration{value, value}, checkLegacyBinding(s.T(), testhooks.MatchingDeploymentRegisterErrorBackoff, nativeRegisterBackoff, id, value, idMatcher, idScope))
	})
	s.Run("MatchingForwardTaskDelay", func(s *LegacyBindingsSuite) {
		value := time.Second
		s.Equal([]time.Duration{value, value}, checkLegacyBinding(s.T(), testhooks.MatchingForwardTaskDelay, nativeForwardDelay, id, value, idMatcher, idScope))
	})
	s.Run("MatchingSingleSessionAssignmentError", func(s *LegacyBindingsSuite) {
		value := func(workflowID string) error { return errors.New(workflowID) }
		for _, hook := range checkLegacyBinding(s.T(), testhooks.MatchingSingleSessionAssignmentError, nativeAssignmentError, id, value, idMatcher, idScope) {
			s.EqualError(hook("workflow"), "workflow")
		}
	})
	s.Run("HistoryReplicationTaskInterceptor", func(s *LegacyBindingsSuite) {
		value := func(_ *replicationspb.ReplicationTask, next func() error) error { return next() }
		expectedErr := errors.New("continuation result")
		for _, hook := range checkLegacyBinding(s.T(), testhooks.HistoryReplicationTaskInterceptor, nativeReplicationInterceptor, testonlyfailpoint.GlobalScope, value, testonlyfailpoint.AnyScope) {
			s.ErrorIs(hook(nil, func() error { return expectedErr }), expectedErr)
		}
	})
	s.Run("HistoryReplicationDLQWriteInterceptor", func(s *LegacyBindingsSuite) {
		value := func(_ *persistencespb.ReplicationTaskInfo, next func() error) error { return next() }
		expectedErr := errors.New("continuation result")
		for _, hook := range checkLegacyBinding(s.T(), testhooks.HistoryReplicationDLQWriteInterceptor, nativeReplicationDLQInterceptor, testonlyfailpoint.GlobalScope, value, testonlyfailpoint.AnyScope) {
			s.ErrorIs(hook(nil, func() error { return expectedErr }), expectedErr)
		}
	})
	s.Run("NexusRetainTimedOutOperation", func(s *LegacyBindingsSuite) {
		value := false
		s.Equal([]bool{value, value}, checkLegacyBinding(s.T(), testhooks.NexusRetainTimedOutOperation, nativeRetainOperation, name, value, nameMatcher, nameScope))
	})
	s.Run("HistoryPassiveReplicationTest", func(s *LegacyBindingsSuite) {
		var value tasks.HistoryPassiveReplicationTestHook = &passiveReplicationFixture{transient: true}
		s.Equal([]tasks.HistoryPassiveReplicationTestHook{value, value}, checkLegacyBinding(s.T(), testhooks.HistoryPassiveReplicationTest, nativePassiveReplication, id, value, idMatcher, idScope))
	})
	s.Run("HistoryDLQErrorRulesPublished", func(s *LegacyBindingsSuite) {
		calls := 0
		value := func() { calls++ }
		for _, hook := range checkLegacyBinding(s.T(), testhooks.HistoryDLQErrorRulesPublished, nativeDLQRulesPublished, testonlyfailpoint.GlobalScope, value, testonlyfailpoint.AnyScope) {
			hook()
		}
		s.Equal(2, calls)
	})
}

func checkLegacyBinding[T any, S any](
	t *testing.T,
	legacy testhooks.Key[T, S],
	native testonlyfailpoint.ValueKey[T],
	scope S,
	value T,
	matcher testonlyfailpoint.Matcher,
	nativeScope ...testonlyfailpoint.ScopeValue,
) []T {
	t.Helper()
	registry := testonlyfailpoint.NewRegistry()
	hooks := testhooks.NewTestHooksOn(registry)
	removeLegacy := testhooks.NewHook(legacy, value).Apply(registry, scope)
	t.Cleanup(removeLegacy)
	fromLegacy, found := native.Execute(t.Context(), registry, nativeScope...)
	require.True(t, found)
	if len(nativeScope) != 0 {
		_, found = native.Execute(t.Context(), registry)
		require.False(t, found)
	}

	fp := testonlyfailpoint.New(native)
	fp.Return(value)
	removeNative := registry.Set(fp, matcher)
	t.Cleanup(removeNative)
	removeLegacy()
	fromNative, found := testhooks.Get(hooks, legacy, scope)
	require.True(t, found)

	removeNative()
	_, found = testhooks.Get(hooks, legacy, scope)
	require.False(t, found)
	_, found = native.Execute(t.Context(), registry, nativeScope...)
	require.False(t, found)
	return []T{fromLegacy, fromNative}
}

type taskHookFactoryFixture struct {
	marker int
}

func (*taskHookFactoryFixture) Create(*matchinghooks.TaskHookFactoryCreateDetails) matchinghooks.TaskHook {
	return nil
}

type passiveReplicationFixture struct {
	transient bool
}

func (*passiveReplicationFixture) InterceptUpdate(_ context.Context, _ any, next func() error) error {
	return next()
}

func (h *passiveReplicationFixture) UseTransientWorkflowContextForReplication(context.Context) bool {
	return h.transient
}

func (*passiveReplicationFixture) ShouldExecuteTaskAsPassive(tasks.Task) bool {
	return true
}
