package xdc

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	commonsr "go.temporal.io/server/common/syncreplication"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"
)

// INV-BREAKER (live 2026-12-18 08:19, TestMixed_FailoverLoss_PrefixProperty): partition -> kill A ->
// force failover to B -> heal -> start A -> graceful failback to A left A rejecting EVERY sync FAIL
// start as "passive replica is degraded" forever. The PERF-4 member breaker is process-global and
// survives the in-process restart; its background prober was bound to the clients of the stopped
// instance (closed RPC factory) and could never succeed, while the pre-commit gate (PassiveDegraded) and
// held tasks (MembersUnreachable) never send anything that could close it. Own suite: it restarts
// both clusters.
type syncReplBreakerSuite struct {
	xdcBaseSuite
}

func TestSyncReplicationBreakerSuite(t *testing.T) {
	t.Parallel()
	s := &syncReplBreakerSuite{}
	s.enableTransitionHistory = true
	s.dynamicConfigOverrides = map[dynamicconfig.Key]any{
		dynamicconfig.EnableSyncReplication.Key():           true,
		dynamicconfig.SyncReplicationEnsureRPCTimeout.Key(): 2 * time.Second,
	}
	suite.Run(t, s)
}

func (s *syncReplBreakerSuite) SetupSuite()    { s.setupSuite() }
func (s *syncReplBreakerSuite) SetupTest()     { s.setupTest() }
func (s *syncReplBreakerSuite) TearDownSuite() { s.tearDownSuite() }

func (s *syncReplBreakerSuite) failStart(ctx context.Context, idx int, ns string) (string, error) {
	var md metadata.MD
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	_, err := s.clusters[idx].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace:           ns,
		WorkflowId:          "brk-" + uuid.NewString(),
		WorkflowType:        &commonpb.WorkflowType{Name: "sync-replication-xdc"},
		TaskQueue:           &taskqueuepb.TaskQueue{Name: "brk-" + uuid.NewString()},
		RequestId:           uuid.NewString(),
		WorkflowRunTimeout:  durationpb.New(5 * time.Minute),
		WorkflowTaskTimeout: durationpb.New(time.Minute),
		Identity:            "sync-replication-breaker-test",
		Header:              syncHeader("fail", 1000),
	}, grpc.Header(&md))
	status := ""
	if v := md.Get(commonsr.ResponseStatusHeader); len(v) > 0 {
		status = v[0]
	}
	return status, err
}

func (s *syncReplBreakerSuite) setActive(ctx context.Context, viaIdx int, ns, target string) {
	s.EventuallyWithT(func(t *assert.CollectT) {
		_, err := s.clusters[viaIdx].FrontendClient().UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{
			Namespace:         ns,
			ReplicationConfig: &replicationpb.NamespaceReplicationConfig{ActiveClusterName: target},
		})
		require.NoError(t, err)
	}, 60*time.Second, 500*time.Millisecond, "a restarted cluster's frontend serves again")
}

func (s *syncReplBreakerSuite) waitActive(ns, target string, idxs ...int) {
	s.EventuallyWithT(func(t *assert.CollectT) {
		for _, i := range idxs {
			resp, err := s.clusters[i].FrontendClient().DescribeNamespace(context.Background(), &workflowservice.DescribeNamespaceRequest{Namespace: ns})
			require.NoError(t, err)
			require.Equal(t, target, resp.GetReplicationConfig().GetActiveClusterName())
		}
	}, 60*time.Second, 200*time.Millisecond)
	s.waitForNamespaceCacheRefresh()
}

func (s *syncReplBreakerSuite) TestBreakerClosesAfterPartitionRestartFailoverFailback() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	ns := s.createGlobalNamespace()
	a, b := s.clusters[0].ClusterName(), s.clusters[1].ClusterName()

	st, err := s.failStart(ctx, 0, ns)
	s.Require().NoError(err, "baseline FAIL start")
	s.Equal(commonsr.StatusConfirmed, st)

	// Partition: B is down. A's barriers fail at the transport level until the breaker counts B as
	// unreachable and the gate rejects FAIL starts before commit.
	s.Require().NoError(s.clusters[1].Host().StopServer())
	s.Eventually(func() bool {
		_, err := s.failStart(ctx, 0, ns)
		return err != nil && commonsr.IsUnavailableError(err)
	}, 60*time.Second, 300*time.Millisecond, "partitioned: A's gate rejects FAIL starts as degraded")

	// Kill A (in-process), heal (start B), force failover to B, start A, graceful failback to A.
	s.Require().NoError(s.clusters[0].Host().StopServer())
	s.Require().NoError(s.clusters[1].Host().StartServer())
	s.setActive(ctx, 1, ns, b)
	s.waitActive(ns, b, 1)
	s.Require().NoError(s.clusters[0].Host().StartServer())
	s.waitActive(ns, b, 0, 1)
	s.setActive(ctx, 1, ns, a)
	s.waitActive(ns, a, 0, 1)

	// B is reachable from A's live instance: the breaker must close and FAIL starts confirm again.
	var (
		st2     string
		lastErr error
	)
	for deadline := time.Now().Add(45 * time.Second); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		if st2, lastErr = s.failStart(ctx, 0, ns); lastErr == nil && st2 == commonsr.StatusConfirmed {
			break
		}
	}
	s.Require().NoError(lastErr, "A must confirm FAIL starts again after heal + restart + failback")
	s.Equal(commonsr.StatusConfirmed, st2)
}
