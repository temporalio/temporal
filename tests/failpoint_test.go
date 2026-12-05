package tests

import (
	"context"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/service/matching"
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/testx/await"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

type failpointSuite struct {
	parallelsuite.Suite[*failpointSuite]
}

func TestFailpointSuite(t *testing.T) {
	parallelsuite.Run(t, &failpointSuite{})
}

// TestChaosRules checks that the rules of testing.failpointRules reach the registry of a running
// server, at startup and again after a change of the setting.
func (s *failpointSuite) TestChaosRules() {
	// The setting is global, so the test needs a dedicated cluster. Its servers read the rules from
	// the setting, as a deployment's servers do.
	env := testcore.NewEnv(s.T(),
		testcore.WithDedicatedCluster(),
		testcore.WithDynamicConfig(dynamicconfig.TestingFailpointRules, failpoint.RuleSetSpec{
			Seed:  new(uint64(42)),
			Rules: []failpoint.RuleSpec{{Key: matching.SkipSyncMatch.Name(), ActivationProbability: new(1.0), Probability: new(1.0)}},
		}),
	)
	registry := testcore.FailpointRegistry(env.GetTestCluster())
	scope := failpointscope.NamespaceScope(env.NamespaceID())
	ruleScope := map[string]string{failpointscope.NamespaceIDName: env.NamespaceID().String()}
	tripped := func() bool { return matching.SkipSyncMatch.Trip(registry, scope...) }

	s.RunSequential("the rule that the server started with fires", func(s *failpointSuite) {
		s.True(tripped())
	})

	s.RunSequential("a rule that never fires replaces it", func(s *failpointSuite) {
		env.OverrideDynamicConfig(dynamicconfig.TestingFailpointRules, failpoint.RuleSetSpec{
			Rules: []failpoint.RuleSpec{{Key: matching.SkipSyncMatch.Name(), Scope: ruleScope, ActivationProbability: new(1.0), Probability: new(0.0)}},
		})
		s.AwaitTrue(func() bool { return !tripped() }, await.Timeout(10*time.Second), await.PollFixed(50*time.Millisecond))
	})

	s.RunSequential("a rule for a key pattern fires only in the test namespace", func(s *failpointSuite) {
		env.OverrideDynamicConfig(dynamicconfig.TestingFailpointRules, failpoint.RuleSetSpec{
			Rules: []failpoint.RuleSpec{{Key: "matching.*", Scope: ruleScope, ActivationProbability: new(1.0), Probability: new(1.0)}},
		})
		s.AwaitTrue(tripped, await.Timeout(10*time.Second), await.PollFixed(50*time.Millisecond))
		s.False(matching.SkipSyncMatch.Trip(registry, failpointscope.NamespaceScope(primitives.SystemNamespaceID)...))
	})

	s.RunSequential("error rule blocks workflow creation", func(s *failpointSuite) {
		tv := env.Tv()
		start := func(ctx context.Context) error {
			req := startWorkflowRequest(env, tv.WithWorkflowID(tv.Any().String()))
			_, err := env.FrontendClient().StartWorkflowExecution(ctx, req)
			return err
		}
		env.OverrideDynamicConfig(dynamicconfig.TestingFailpointRules, failpoint.RuleSetSpec{
			Rules: []failpoint.RuleSpec{{
				Key:                   faultinjection.FailpointKey(config.ExecutionStoreName, "CreateWorkflowExecution").Name(),
				ActivationProbability: new(1.0),
				Errors:                map[string]*float64{"Unavailable": new(1.0)},
			}},
		})
		s.Await(func(s *failpointSuite) {
			var unavailable *serviceerror.Unavailable
			s.ErrorAs(start(s.Context()), &unavailable)
			s.ErrorContains(unavailable, "injected by a failpoint rule")
		}, await.Timeout(10*time.Second), await.PollFixed(50*time.Millisecond))

		env.OverrideDynamicConfig(dynamicconfig.TestingFailpointRules, failpoint.RuleSetSpec{})
		s.Await(func(s *failpointSuite) {
			s.NoError(start(s.Context()))
		}, await.Timeout(10*time.Second), await.PollFixed(50*time.Millisecond))
	})
}

func (s *failpointSuite) TestPersistenceFailpoint() {
	env := testcore.NewEnv(s.T())
	tv := env.Tv()
	other := tv.NamespaceName()
	otherID, err := env.RegisterNamespace(s.Context(), other, 1, enumspb.ARCHIVAL_STATE_DISABLED, "", "")
	s.NoError(err)
	start := func(ctx context.Context, name, workflowID string) error {
		req := startWorkflowRequest(env, tv.WithWorkflowID(workflowID))
		req.Namespace = name
		_, err := env.FrontendClient().StartWorkflowExecution(ctx, req)
		return err
	}

	key := faultinjection.FailpointKey(config.ExecutionStoreName, "CreateWorkflowExecution")
	env.InjectFailpoint(key).Return(serviceerror.NewUnavailable("injected persistence failure"))

	var unavailable *serviceerror.Unavailable
	s.ErrorAs(start(s.Context(), env.Namespace().String(), tv.WorkflowID()), &unavailable)
	s.NoError(start(s.Context(), other.String(), tv.WorkflowID()))

	s.RunSequential("timeout after execution", func(s *failpointSuite) {
		cluster := env.GetTestCluster()
		timeout := &persistence.TimeoutError{Msg: "injected timeout after workflow creation"}
		testcore.InjectFailpointIn(s.T(), cluster, otherID, key).Return(faultinjection.AfterExecution(timeout))

		workflowID := tv.WithWorkflowIDNumber(2).WorkflowID()
		var deadlineExceeded *serviceerror.DeadlineExceeded
		s.ErrorAs(start(s.Context(), other.String(), workflowID), &deadlineExceeded)
		s.ErrorContains(deadlineExceeded, timeout.Error())

		namespaceID := otherID.String()
		shardID := common.WorkflowIDToHistoryShard(namespaceID, workflowID, env.GetTestClusterConfig().HistoryConfig.NumHistoryShards)
		_, err := cluster.ExecutionManager().GetCurrentExecution(s.Context(), &persistence.GetCurrentExecutionRequest{
			ShardID:     shardID,
			NamespaceID: namespaceID,
			WorkflowID:  workflowID,
			ArchetypeID: chasm.WorkflowArchetypeID,
		})
		s.NoError(err)
	})
}

func (s *failpointSuite) TestGRPCFailpoint() {
	env := testcore.NewEnv(s.T())
	ctx := s.Context()
	other := namespace.Name(testcore.RandomizeStr("other-" + env.Namespace().String()))
	_, err := env.RegisterNamespace(ctx, other, 1, enumspb.ARCHIVAL_STATE_DISABLED, "", "")
	s.NoError(err)

	env.InjectFailpoint(grpcfaults.Request, failpointtest.Scoped(
		failpointscope.RPCMethod.Matches(workflowservice.WorkflowService_StartWorkflowExecution_FullMethodName),
	)).Return(serviceerror.NewUnavailable("injected gRPC failure"))

	client := env.FrontendClient()
	start := func(ns namespace.Name) error {
		req := startWorkflowRequest(env, env.Tv())
		req.Namespace = ns.String()
		_, err := client.StartWorkflowExecution(ctx, req)
		return err
	}

	var unavailable *serviceerror.Unavailable
	s.ErrorAs(start(env.Namespace()), &unavailable)
	s.ErrorContains(unavailable, "injected gRPC failure")
	s.NoError(start(other))
	_, err = client.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace().String()})
	s.NoError(err)
}
