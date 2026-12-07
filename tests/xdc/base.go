package xdc

import (
	"cmp"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/api/operatorservice/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	sdkclient "go.temporal.io/sdk/client"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/historyrequire"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	namespaceCacheWaitTime      = 2 * testcore.NamespaceCacheRefreshInterval
	namespaceCacheCheckInterval = testcore.NamespaceCacheRefreshInterval / 2
	replicationWaitTime         = 15 * time.Second
	// replicationCheckInterval is polled at a fixed rate: some awaits release a replication task on every attempt.
	replicationCheckInterval = 500 * time.Millisecond

	testTimeout = 30 * time.Second
)

// replicationAwait waits for replication, polling at a fixed rate; see replicationCheckInterval.
var replicationAwait = await.Options(
	await.Timeout(replicationWaitTime),
	await.PollFixed(replicationCheckInterval),
)

type (
	xdcBaseSuite struct {
		// TODO (alex): use TestEnv instead.
		suite.Suite
		// override suite.Suite.Assertions with require.Assertions; this means that s.NotNil(nil) will stop the test,
		// not merely log an error
		*require.Assertions
		protorequire.ProtoAssertions
		historyrequire.HistoryRequire

		clusters               []*testcore.TestCluster
		logger                 log.Logger
		dynamicConfigOverrides map[dynamicconfig.Key]any

		// clusterNames, if set, overrides the default two-cluster ("active"/"standby")
		// topology. setupSuite provisions one TestCluster per name and connects every
		// pair, so any count is supported. Leave empty for the historical two clusters.
		clusterNames []string

		startTime          time.Time
		onceClusterConnect sync.Once
		numHistoryShards   int32

		enableTransitionHistory bool

		// TODO: add sdkClient and worker here and remove its creation in many tests.
	}
)

// TODO (alex): this should be gone.
func (s *xdcBaseSuite) clusterReplicationConfig() []*replicationpb.ClusterReplicationConfig {
	config := make([]*replicationpb.ClusterReplicationConfig, len(s.clusters))
	for ci, c := range s.clusters {
		config[ci] = &replicationpb.ClusterReplicationConfig{
			ClusterName: c.ClusterName(),
		}
	}
	return config
}

func (s *xdcBaseSuite) setupSuite(opts ...testcore.TestClusterOption) {

	params := testcore.ApplyTestClusterOptions(opts)
	s.numHistoryShards = cmp.Or(params.NumHistoryShards, int32(1))

	if s.logger == nil {
		s.logger = log.NewTestLogger()
	}
	if s.dynamicConfigOverrides == nil {
		s.dynamicConfigOverrides = make(map[dynamicconfig.Key]any)
	}
	if _, ok := s.dynamicConfigOverrides[dynamicconfig.ClusterMetadataRefreshInterval.Key()]; !ok {
		s.dynamicConfigOverrides[dynamicconfig.ClusterMetadataRefreshInterval.Key()] = time.Second * 5
	}
	s.dynamicConfigOverrides[dynamicconfig.NamespaceCacheRefreshInterval.Key()] = testcore.NamespaceCacheRefreshInterval
	s.dynamicConfigOverrides[dynamicconfig.EnableTransitionHistory.Key()] = s.enableTransitionHistory
	// TODO (prathyush): remove this after setting it to true by default.
	s.dynamicConfigOverrides[dynamicconfig.SendRawHistoryBetweenInternalServices.Key()] = true
	// Override checkpoint intervals to 3 seconds for faster testing
	s.dynamicConfigOverrides[dynamicconfig.TransferProcessorUpdateAckInterval.Key()] = time.Second * 3
	s.dynamicConfigOverrides[dynamicconfig.TimerProcessorUpdateAckInterval.Key()] = time.Second * 3
	s.dynamicConfigOverrides[dynamicconfig.VisibilityProcessorUpdateAckInterval.Key()] = time.Second * 3
	s.dynamicConfigOverrides[dynamicconfig.OutboundProcessorUpdateAckInterval.Key()] = time.Second * 3
	s.dynamicConfigOverrides[dynamicconfig.ArchivalProcessorUpdateAckInterval.Key()] = time.Second * 3
	// Override max poll intervals to 3 seconds for faster task discovery in tests
	s.dynamicConfigOverrides[dynamicconfig.TransferProcessorMaxPollInterval.Key()] = time.Second * 3
	s.dynamicConfigOverrides[dynamicconfig.TimerProcessorMaxPollInterval.Key()] = time.Second * 3
	s.dynamicConfigOverrides[dynamicconfig.VisibilityProcessorMaxPollInterval.Key()] = time.Second * 3
	s.dynamicConfigOverrides[dynamicconfig.OutboundProcessorMaxPollInterval.Key()] = time.Second * 3

	persistenceDefaults := testcore.GetPersistenceTestDefaults()

	// The default topology is two clusters, named "active" and "standby". Suites
	// that need a different number of clusters set s.clusterNames before calling
	// setupSuite; everything below (including the connect-every-pair loop) scales
	// to any cluster count.
	clusterBaseNames := s.clusterNames
	if len(clusterBaseNames) == 0 {
		clusterBaseNames = []string{"active", "standby"}
	}

	suffix := common.GenerateRandomString(5)
	clusterConfigs := make([]*testcore.TestClusterConfig, len(clusterBaseNames))
	s.clusters = make([]*testcore.TestCluster, len(clusterBaseNames))

	testClusterFactory := testcore.NewTestClusterFactory()
	for clusterIndex, baseName := range clusterBaseNames {
		clusterName := baseName + "_" + suffix
		clusterConfig := &testcore.TestClusterConfig{
			ClusterMetadata: cluster.Config{
				EnableGlobalNamespace:    true,
				FailoverVersionIncrement: 10,
				MasterClusterName:        clusterName,
				CurrentClusterName:       clusterName,
				ClusterInformation: map[string]cluster.ClusterInformation{
					clusterName: {
						Enabled:                true,
						InitialFailoverVersion: int64(clusterIndex + 1),
						// RPCAddress and HTTPAddress will be filled in
					},
				},
			},
			HistoryConfig: testcore.HistoryConfig{
				NumHistoryShards: s.numHistoryShards,
			},
			Persistence:               persistenceDefaults,
			DynamicConfigOverrides:    s.dynamicConfigOverrides,
			DCRedirectionPolicy:       params.DCRedirectionPolicy,
			EnableArchival:            params.EnableArchival,
			AdditionalServerOptions:   params.AdditionalServerOptions,
			EnableMetricsCapture:      true,
			EnableHistoryTaskRecorder: params.EnableHistoryTaskRecorder,
			EnableReplicationRecorder: params.EnableReplicationRecorder,
		}
		clusterConfig.Persistence.DBName += "_" + clusterName
		clusterConfigs[clusterIndex] = clusterConfig

		var err error
		s.clusters[clusterIndex], err = testClusterFactory.NewCluster(s.T(), clusterConfig, log.With(s.logger, tag.ClusterName(clusterName)))
		s.Require().NoError(err)
	}

	s.startTime = time.Now()

	for ci, c := range s.clusters {
		for remoteCi, remoteC := range s.clusters {
			if ci != remoteCi {
				_, err := c.AdminClient().AddOrUpdateRemoteCluster(
					testcore.NewContext(),
					&adminservice.AddOrUpdateRemoteClusterRequest{
						FrontendAddress:               remoteC.Host().RemoteFrontendGRPCAddress(),
						FrontendHttpAddress:           remoteC.Host().FrontendHTTPAddress(),
						EnableRemoteClusterConnection: true,
						EnableReplication:             true,
					})
				s.Require().NoError(err)
			}
		}
	}
	// TODO (alex): This looks suspicious. Why 200ms?
	// Wait for cluster metadata to refresh new added clusters
	time.Sleep(time.Millisecond * 200)
}

func (s *xdcBaseSuite) waitForClusterConnected(
	sourceCluster *testcore.TestCluster,
	targetClusterName string,
) {
	expectedNumHistoryShards := cmp.Or(s.numHistoryShards, int32(1))
	s.logger.Info("wait for clusters to be synced", tag.SourceCluster(sourceCluster.ClusterName()), tag.TargetCluster(targetClusterName))
	await.Require(context.Background(), s.T(), func(c *await.T) {
		s.logger.Info("check if clusters are synced", tag.SourceCluster(sourceCluster.ClusterName()), tag.TargetCluster(targetClusterName))
		resp, err := sourceCluster.HistoryClient().GetReplicationStatus(c.Context(), &historyservice.GetReplicationStatusRequest{})
		require.NoError(c, err)
		require.Lenf(c, resp.Shards, int(expectedNumHistoryShards), "unexpected history shard count")

		for _, shard := range resp.Shards {
			require.NotNil(c, shard)
			require.Positive(c, shard.MaxReplicationTaskId)
			require.NotNil(c, shard.ShardLocalTime)
			require.WithinRange(c, shard.ShardLocalTime.AsTime(), s.startTime, time.Now())
			require.NotNil(c, shard.RemoteClusters)

			standbyAckInfo, ok := shard.RemoteClusters[targetClusterName]
			require.True(c, ok)
			require.NotNil(c, standbyAckInfo)
			require.LessOrEqual(c, shard.MaxReplicationTaskId, standbyAckInfo.AckedTaskId)
			require.NotNil(c, standbyAckInfo.AckedTaskVisibilityTime)
			require.WithinRange(c, standbyAckInfo.AckedTaskVisibilityTime.AsTime(), s.startTime, time.Now())
		}
	}, await.Timeout(90*time.Second), await.PollBackoff(time.Second))
	s.logger.Info("clusters synced", tag.SourceCluster(sourceCluster.ClusterName()), tag.TargetCluster(targetClusterName))
}

func (s *xdcBaseSuite) tearDownSuite() {
	for _, c := range s.clusters {
		s.NoError(c.TearDownCluster())
	}
}

func (s *xdcBaseSuite) waitForClusterSynced() {
	for sourceClusterI, sourceCluster := range s.clusters {
		for targetClusterI, targetCluster := range s.clusters {
			if sourceClusterI != targetClusterI {
				s.waitForClusterConnected(sourceCluster, targetCluster.ClusterName())
			}
		}
	}
}

func (s *xdcBaseSuite) setupTest() {
	// Have to define our overridden assertions in the test setup. If we did it earlier, s.T() will return nil
	s.Assertions = require.New(s.T())
	s.ProtoAssertions = protorequire.New(s.T())
	s.HistoryRequire = historyrequire.New(s.T())

	s.onceClusterConnect.Do(func() {
		s.waitForClusterSynced()
	})
}

// SetupSubTest makes assertion failures report on the active subtest.
func (s *xdcBaseSuite) SetupSubTest() {
	s.setupTest()
}

func (s *xdcBaseSuite) createGlobalNamespace() string {
	return s.createNamespace(true, s.clusters)
}

func (s *xdcBaseSuite) registerTestSearchAttributes(ns string) {
	expectedSearchAttributes := searchattribute.TestSearchAttributesToRegister()
	// With namespace aliases (SQL, or Elasticsearch with namespace aliases enabled), call
	// AddSearchAttributes on the active cluster only. It calls UpdateNamespace internally, so the
	// alias mapping replicates to all clusters. The other clusters reject alias changes for a
	// global namespace.
	// Otherwise (Elasticsearch), each cluster has its own index and cluster metadata, so register
	// on each.
	clusters := s.clusters
	if testcore.UseSQLVisibility() || s.dynamicConfigOverrides[dynamicconfig.EnableElasticsearchNamespaceSearchAttributeAliases.Key()] == true {
		clusters = s.clusters[:1]
	}
	for _, cl := range clusters {
		_, err := cl.OperatorClient().AddSearchAttributes(testcore.NewContext(), &operatorservice.AddSearchAttributesRequest{
			Namespace:        ns,
			SearchAttributes: expectedSearchAttributes,
		})
		var alreadyExistsErr *serviceerror.AlreadyExists
		if err != nil && !errors.As(err, &alreadyExistsErr) {
			s.Require().NoError(err)
		}
	}
	for _, cl := range s.clusters {
		s.EventuallyWithT(func(t *assert.CollectT) {
			resp, err := cl.OperatorClient().ListSearchAttributes(testcore.NewContext(), &operatorservice.ListSearchAttributesRequest{
				Namespace: ns,
			})
			require.NoError(t, err)
			for attrName, attrType := range expectedSearchAttributes {
				gotType, ok := resp.GetCustomAttributes()[attrName]
				require.True(t, ok, "expected search attribute %q to be registered", attrName)
				require.Equal(t, attrType, gotType)
			}
		}, replicationWaitTime, replicationCheckInterval)
	}
}

// TODO (alex): rename this to createLocalNamespace, and everywhere where it is called with isGlobal == true, add call to promoteNamespace.
func (s *xdcBaseSuite) createNamespaceInCluster0(isGlobal bool) string {
	return s.createNamespace(isGlobal, s.clusters[:1])
}

func (s *xdcBaseSuite) createNamespace(
	isGlobal bool,
	clusters []*testcore.TestCluster,
) string {
	ctx := testcore.NewContext()
	ns := "test-namespace-" + uuid.NewString()
	var replicationConfigs []*replicationpb.ClusterReplicationConfig
	var clusterNames []string
	if isGlobal {
		replicationConfigs = make([]*replicationpb.ClusterReplicationConfig, len(clusters))
		clusterNames = make([]string, len(clusters))
		for ci, c := range clusters {
			replicationConfigs[ci] = &replicationpb.ClusterReplicationConfig{ClusterName: c.ClusterName()}
			clusterNames[ci] = c.ClusterName()
		}
	}

	regReq := &workflowservice.RegisterNamespaceRequest{
		Namespace:                        ns,
		IsGlobalNamespace:                isGlobal,
		Clusters:                         replicationConfigs,
		ActiveClusterName:                clusters[0].ClusterName(), // cluster 0 is always active.
		WorkflowExecutionRetentionPeriod: durationpb.New(7 * time.Hour * 24),
	}
	// namespace is always created in cluster 0.
	_, err := clusters[0].FrontendClient().RegisterNamespace(ctx, regReq)
	s.NoError(err)

	s.EventuallyWithT(func(t *assert.CollectT) {
		s.describeNamespace(t, clusters[0], ns, isGlobal)
	}, namespaceCacheWaitTime, namespaceCacheCheckInterval)

	if len(clusters) > 1 && isGlobal {
		// If namespace is global and config has more than 1 cluster, it should be replicated to these other clusters.
		// Check other clusters too.
		s.EventuallyWithT(func(t *assert.CollectT) {
			for _, c := range clusters[1:] {
				resp := s.describeNamespace(t, c, ns, isGlobal)
				require.ElementsMatch(t, clusterNames, s.namespaceClusterNames(resp))
			}
		}, replicationWaitTime, replicationCheckInterval)
	}

	s.waitForNamespaceCacheRefresh()
	return ns
}

func (s *xdcBaseSuite) updateNamespaceClusters(
	ns string,
	inClusterIndex int,
	clusters []*testcore.TestCluster,
) {
	replicationConfigs := make([]*replicationpb.ClusterReplicationConfig, len(clusters))
	for ci, c := range clusters {
		replicationConfigs[ci] = &replicationpb.ClusterReplicationConfig{ClusterName: c.ClusterName()}
	}
	s.updateNamespaceClustersWithReplicationConfigs(ns, inClusterIndex, clusters, replicationConfigs)
}

func (s *xdcBaseSuite) updateNamespaceClustersWithReplicationConfigs(
	ns string,
	inClusterIndex int,
	clusters []*testcore.TestCluster,
	replicationConfigs []*replicationpb.ClusterReplicationConfig,
) {
	clusterNames := make([]string, len(replicationConfigs))
	for ci, replicationConfig := range replicationConfigs {
		clusterNames[ci] = replicationConfig.GetClusterName()
	}

	_, err := clusters[inClusterIndex].FrontendClient().UpdateNamespace(testcore.NewContext(), &workflowservice.UpdateNamespaceRequest{
		Namespace: ns,
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			Clusters: replicationConfigs,
		}})
	s.NoError(err)

	var isGlobalNamespace bool
	s.EventuallyWithT(func(t *assert.CollectT) {
		resp := s.describeNamespace(t, clusters[inClusterIndex], ns, true)
		require.ElementsMatch(t, clusterNames, s.namespaceClusterNames(resp))
		isGlobalNamespace = resp.GetIsGlobalNamespace()
	}, namespaceCacheWaitTime, namespaceCacheCheckInterval)

	if len(clusters) > 1 && isGlobalNamespace {
		// If namespace is global and config has more than 1 cluster, it should be replicated to these other clusters.
		// Check other clusters too.
		s.EventuallyWithT(func(t *assert.CollectT) {
			for ci, c := range clusters {
				if ci == inClusterIndex {
					continue
				}
				resp := s.describeNamespace(t, c, ns, true)
				require.ElementsMatch(t, clusterNames, s.namespaceClusterNames(resp))
			}
		}, replicationWaitTime, replicationCheckInterval)
	}
	s.waitForNamespaceCacheRefresh()
}

func (s *xdcBaseSuite) promoteNamespace(
	ns string,
	inClusterIndex int,
) {
	_, err := s.clusters[inClusterIndex].FrontendClient().UpdateNamespace(testcore.NewContext(), &workflowservice.UpdateNamespaceRequest{
		Namespace:        ns,
		PromoteNamespace: true,
	})
	s.NoError(err)

	s.EventuallyWithT(func(t *assert.CollectT) {
		s.describeNamespace(t, s.clusters[inClusterIndex], ns, true)
	}, namespaceCacheWaitTime, namespaceCacheCheckInterval)
	s.waitForNamespaceCacheRefresh()
}

func (s *xdcBaseSuite) failover(
	ns string,
	inClusterIndex int,
	targetCluster string,
	targetFailoverVersion int64,
) {
	s.waitForClusterSynced()

	// update namespace to fail over
	updateReq := &workflowservice.UpdateNamespaceRequest{
		Namespace: ns,
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			ActiveClusterName: targetCluster,
		},
	}
	updateResp, err := s.clusters[inClusterIndex].FrontendClient().UpdateNamespace(testcore.NewContext(), updateReq)
	s.NoError(err)
	// TODO (alex): not clear why it matters.
	s.Equal(targetFailoverVersion, updateResp.GetFailoverVersion())

	// check local and remote clusters
	s.EventuallyWithT(func(t *assert.CollectT) {
		for _, c := range s.clusters {
			resp := s.describeNamespace(t, c, ns, true)
			require.Equal(t, targetCluster, resp.GetReplicationConfig().GetActiveClusterName())
		}
	}, replicationWaitTime, replicationCheckInterval)

	s.waitForClusterSynced()
	s.waitForNamespaceCacheRefresh()
}

func (s *xdcBaseSuite) waitForNamespaceCacheRefresh() {
	time.Sleep(namespaceCacheWaitTime) //nolint:forbidigo
}

func (s *xdcBaseSuite) describeNamespace(
	t require.TestingT,
	testCluster *testcore.TestCluster,
	ns string,
	isGlobal bool,
) *workflowservice.DescribeNamespaceResponse {
	resp, err := testCluster.FrontendClient().DescribeNamespace(testcore.NewContext(), &workflowservice.DescribeNamespaceRequest{
		Namespace: ns,
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, isGlobal, resp.GetIsGlobalNamespace())
	if isGlobal {
		require.NotNil(t, resp.GetReplicationConfig())
	}
	return resp
}

func (s *xdcBaseSuite) namespaceClusterNames(resp *workflowservice.DescribeNamespaceResponse) []string {
	replicationConfig := resp.GetReplicationConfig()
	if replicationConfig == nil {
		return nil
	}
	clusters := replicationConfig.GetClusters()
	clusterNames := make([]string, len(clusters))
	for i, replicationCluster := range clusters {
		clusterNames[i] = replicationCluster.GetClusterName()
	}
	return clusterNames
}

func (s *xdcBaseSuite) newClientAndWorker(hostport, ns, taskqueue, identity string) (sdkclient.Client, sdkworker.Worker) {
	sdkClient, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  hostport,
		Namespace: ns,
	})
	s.NoError(err)

	worker := sdkworker.New(sdkClient, taskqueue, sdkworker.Options{
		Identity: identity,
	})

	return sdkClient, worker
}

// waitForVisibilityCount waits for the visibility store to index the expected number of workflow
// executions in the given namespace before proceeding. This is important before starting
// force-replication, which uses ListWorkflowExecutions with an empty query to discover all
// workflows in a namespace.
func (s *xdcBaseSuite) waitForVisibilityCount(ctx context.Context, ns string, expectedCount int64) {
	frontendClient := s.clusters[0].FrontendClient()
	s.Eventually(func() bool {
		countResp, err := frontendClient.CountWorkflowExecutions(ctx, &workflowservice.CountWorkflowExecutionsRequest{
			Namespace: ns,
		})
		if err != nil {
			return false
		}
		return countResp.GetCount() == expectedCount
	}, 15*time.Second, 200*time.Millisecond, "visibility should index %d workflow runs before force-replication", expectedCount)
}
