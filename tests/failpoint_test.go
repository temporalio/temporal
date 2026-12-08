package tests

import (
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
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
	"google.golang.org/grpc/codes"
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
			Seed: new(uint64(42)),
			Rules: []failpoint.RuleSpec{{
				Key:                   matching.SkipSyncMatch.Name(),
				ActivationProbability: new(1.0),
				FireProbability:       new(1.0),
			}},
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
			Rules: []failpoint.RuleSpec{{
				Key:                   matching.SkipSyncMatch.Name(),
				Scope:                 ruleScope,
				ActivationProbability: new(1.0),
				FireProbability:       new(0.0),
			}},
		})
		s.AwaitTrue(func() bool { return !tripped() }, await.Timeout(10*time.Second), await.PollFixed(50*time.Millisecond))
	})

	s.RunSequential("a rule for a key pattern fires only in the test namespace", func(s *failpointSuite) {
		env.OverrideDynamicConfig(dynamicconfig.TestingFailpointRules, failpoint.RuleSetSpec{
			Rules: []failpoint.RuleSpec{{
				Key:                   "matching.*",
				Scope:                 ruleScope,
				ActivationProbability: new(1.0),
				FireProbability:       new(1.0),
			}},
		})
		s.AwaitTrue(tripped, await.Timeout(10*time.Second), await.PollFixed(50*time.Millisecond))
		s.False(matching.SkipSyncMatch.Trip(registry, failpointscope.NamespaceScope(primitives.SystemNamespaceID)...))
	})

	wrapper := faultinjection.FailpointWrapper(config.ExecutionStoreName, "CreateWorkflowExecution")
	for _, tc := range []struct {
		name       string
		key        failpoint.FaultKey
		errorName  string
		wantFault  any
		wantStatus codes.Code
		persisted  bool
	}{
		{name: "before", key: wrapper.Before(), errorName: "persistence.ResourceExhausted", wantFault: new(*serviceerror.ResourceExhausted), wantStatus: codes.ResourceExhausted},
		{name: "after", key: wrapper.After(), errorName: "persistence.Timeout", wantFault: new(*persistence.TimeoutError), wantStatus: codes.DeadlineExceeded, persisted: true},
	} {
		s.RunSequential(tc.name, func(s *failpointSuite) {
			env.OverrideDynamicConfig(dynamicconfig.TestingFailpointRules, failpoint.RuleSetSpec{
				Rules: []failpoint.RuleSpec{{
					Key:                   tc.key.Name(),
					Scope:                 ruleScope,
					ActivationProbability: new(1.0),
					FireProbability:       new(1.0),
					Errors:                map[string]*float64{tc.errorName: new(1.0)},
				}},
			})
			s.Await(func(s *failpointSuite) {
				s.ErrorAs(tc.key.FailWith(s.Context(), registry, nil, scope...), tc.wantFault)
			}, await.Timeout(10*time.Second), await.PollFixed(50*time.Millisecond))

			req := startWorkflowRequest(env, env.Tv().WithWorkflowID(tc.name))
			_, err := env.FrontendClient().StartWorkflowExecution(s.Context(), req)
			s.ErrorContains(err, "injected by a failpoint rule")
			s.Equal(tc.wantStatus, serviceerror.ToStatus(err).Code())

			namespaceID := env.NamespaceID().String()
			shardID := common.WorkflowIDToHistoryShard(namespaceID, req.GetWorkflowId(), env.GetTestClusterConfig().HistoryConfig.NumHistoryShards)
			_, err = env.GetTestCluster().ExecutionManager().GetCurrentExecution(s.Context(), &persistence.GetCurrentExecutionRequest{
				ShardID:     shardID,
				NamespaceID: namespaceID,
				WorkflowID:  req.GetWorkflowId(),
				ArchetypeID: chasm.WorkflowArchetypeID,
			})
			if tc.persisted {
				s.NoError(err)
			} else {
				s.ErrorAs(err, new(*serviceerror.NotFound))
			}
		})
	}
}

func (s *failpointSuite) TestPersistenceFailpoint() {
	env := testcore.NewEnv(s.T())
	tv := env.Tv()
	other := tv.NamespaceName()
	_, err := env.RegisterNamespace(s.Context(), other, 1, enumspb.ARCHIVAL_STATE_DISABLED, "", "")
	s.NoError(err)
	start := func(name string) error {
		_, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
			RequestId:    tv.RequestID(),
			Namespace:    name,
			WorkflowId:   tv.WorkflowID(),
			WorkflowType: tv.WorkflowType(),
			TaskQueue:    tv.TaskQueue(),
		})
		return err
	}

	key := faultinjection.FailpointWrapper(config.ExecutionStoreName, "CreateWorkflowExecution").Before()
	env.InjectFailpoint(key).Return(serviceerror.NewUnavailable("injected persistence failure"))

	var unavailable *serviceerror.Unavailable
	s.ErrorAs(start(env.Namespace().String()), &unavailable)
	s.NoError(start(other.String()))
}

func (s *failpointSuite) TestGRPCFailpoint() {
	env := testcore.NewEnv(s.T())
	ctx := s.Context()
	tv := env.Tv()
	other := tv.NamespaceName()
	_, err := env.RegisterNamespace(ctx, other, 1, enumspb.ARCHIVAL_STATE_DISABLED, "", "")
	s.NoError(err)

	env.InjectFailpoint(grpcfaults.Call.Before(), failpointtest.Scoped(
		failpointscope.RPCMethod.Matches(workflowservice.WorkflowService_StartWorkflowExecution_FullMethodName),
	)).Return(serviceerror.NewUnavailable("injected gRPC failure"))

	client := env.FrontendClient()
	start := func(namespace string) error {
		req := startWorkflowRequest(env, tv)
		req.Namespace = namespace
		_, err := client.StartWorkflowExecution(ctx, req)
		return err
	}

	err = start(env.Namespace().String())
	s.ErrorAs(err, new(*serviceerror.Unavailable))
	s.ErrorContains(err, "injected gRPC failure")
	s.NoError(start(other.String()))
	_, err = client.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace().String()})
	s.NoError(err)
}
