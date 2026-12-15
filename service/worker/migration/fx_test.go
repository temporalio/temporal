package migration

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/adminservicemock/v1"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/quotas"
	"go.uber.org/mock/gomock"
)

func TestReplicationWorkerUsesLocalAdminClient(t *testing.T) {
	ctrl := gomock.NewController(t)
	metadata := cluster.NewMockMetadata(ctrl)
	metadata.EXPECT().GetCurrentClusterName().Return("local")
	bean := client.NewMockBean(ctrl)
	admin := adminservicemock.NewMockAdminServiceClient(ctrl)
	bean.EXPECT().GetRemoteAdminClient("local").Return(admin, nil)
	params := initParams{
		PersistenceConfig: &config.Persistence{NumHistoryShards: 1},
		ClusterMetadata:   metadata,
		ClientBean:        bean,
		MetricsHandler:    metrics.NoopMetricsHandler,
		DynamicCollection: dynamicconfig.NewNoopCollection(),
	}
	result, err := NewResult(params)
	require.NoError(t, err)
	component := result.Component.(*replicationWorkerComponent)
	activities := component.activities()
	require.NotNil(t, activities.adminClient)
	admin.EXPECT().GenerateLastHistoryReplicationTasks(gomock.Any(), gomock.Any()).
		Return(&adminservice.GenerateLastHistoryReplicationTasksResponse{}, nil)
	require.NoError(t, activities.generateWorkflowReplicationTask(
		context.Background(), quotas.NewRateLimiter(100, 100), "namespace", "namespace-id",
		&ExecutionInfo{BusinessID: "workflow", RunID: "run"}, nil, true,
	))
}

func TestReplicationWorkerReturnsLocalAdminClientError(t *testing.T) {
	ctrl := gomock.NewController(t)
	metadata := cluster.NewMockMetadata(ctrl)
	metadata.EXPECT().GetCurrentClusterName().Return("local")
	bean := client.NewMockBean(ctrl)
	clientErr := errors.New("client unavailable")
	bean.EXPECT().GetRemoteAdminClient("local").Return(nil, clientErr)
	_, err := NewResult(initParams{ClusterMetadata: metadata, ClientBean: bean})
	require.ErrorIs(t, err, clientErr)
	require.ErrorContains(t, err, "local")
}
