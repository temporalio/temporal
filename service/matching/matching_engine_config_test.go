package matching

import (
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestBuildConcurrencyLimitConfig(t *testing.T) {
	updateTime := timestamppb.Now()

	t.Run("set", func(t *testing.T) {
		config := buildConcurrencyLimitConfig(
			&workflowservice.UpdateTaskQueueConfigRequest_ConcurrencyLimitUpdate{
				ConcurrencyLimit: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 42},
				Reason:           "protect downstream",
			},
			updateTime,
			"test-identity",
		)

		require.Equal(t, int32(42), config.GetConcurrencyLimit().GetConcurrentTasks())
		require.Equal(t, "protect downstream", config.GetMetadata().GetReason())
		require.Equal(t, "test-identity", config.GetMetadata().GetUpdateIdentity())
		require.Equal(t, updateTime, config.GetMetadata().GetUpdateTime())
	})

	t.Run("remove", func(t *testing.T) {
		config := buildConcurrencyLimitConfig(
			&workflowservice.UpdateTaskQueueConfigRequest_ConcurrencyLimitUpdate{Reason: "no longer needed"},
			updateTime,
			"test-identity",
		)

		require.Nil(t, config.GetConcurrencyLimit())
		require.Equal(t, "no longer needed", config.GetMetadata().GetReason())
		require.Equal(t, "test-identity", config.GetMetadata().GetUpdateIdentity())
		require.Equal(t, updateTime, config.GetMetadata().GetUpdateTime())
	})
}

func TestUpdateTaskQueueConfig_ConcurrencyLimitsDisabled(t *testing.T) {
	t.Parallel()

	engine := newConcurrencyConfigTestEngine(t, nil)
	_, err := engine.UpdateTaskQueueConfig(t.Context(), newConcurrencyConfigTestRequest(1))
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	require.ErrorContains(t, err, "disabled for this namespace")
}

func TestUpdateTaskQueueConfig_RejectsWorkflowTaskConcurrencyLimit(t *testing.T) {
	t.Parallel()

	engine := newConcurrencyConfigTestEngine(t, dynamicconfig.StaticClient{
		dynamicconfig.MatchingEnableTaskQueueConcurrencyLimits.Key(): true,
	})
	request := newConcurrencyConfigTestRequest(1)
	request.GetUpdateTaskqueueConfig().TaskQueueType = enumspb.TASK_QUEUE_TYPE_WORKFLOW
	_, err := engine.UpdateTaskQueueConfig(t.Context(), request)
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	require.ErrorContains(t, err, "can only be set on activity task queues")
}

func TestUpdateTaskQueueConfig_ConcurrencyLimitBounds(t *testing.T) {
	t.Parallel()

	engine := newConcurrencyConfigTestEngine(t, dynamicconfig.StaticClient{
		dynamicconfig.MatchingEnableTaskQueueConcurrencyLimits.Key(): true,
	})
	_, err := engine.UpdateTaskQueueConfig(t.Context(), newConcurrencyConfigTestRequest(1001))
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	require.ErrorContains(t, err, "between 0 and 1000")

	engine.config = NewConfig(dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		dynamicconfig.MatchingEnableTaskQueueConcurrencyLimits.Key(): true,
		dynamicconfig.MatchingMaxTaskQueueConcurrencyLimit.Key():     20,
	}, log.NewNoopLogger()))
	_, err = engine.UpdateTaskQueueConfig(t.Context(), newConcurrencyConfigTestRequest(21))
	require.ErrorContains(t, err, "between 0 and 20")

	_, err = engine.UpdateTaskQueueConfig(t.Context(), newConcurrencyConfigTestRequest(-1))
	require.ErrorContains(t, err, "between 0 and 20")
}

func newConcurrencyConfigTestEngine(t *testing.T, config dynamicconfig.StaticClient) *matchingEngineImpl {
	t.Helper()
	registry := namespace.NewMockRegistry(gomock.NewController(t))
	registry.EXPECT().GetNamespaceName(namespace.ID("ns-id")).Return(namespace.Name("ns"), nil).AnyTimes()
	return &matchingEngineImpl{
		config:            NewConfig(dynamicconfig.NewCollection(config, log.NewNoopLogger())),
		namespaceRegistry: registry,
	}
}

func newConcurrencyConfigTestRequest(limit int32) *matchingservice.UpdateTaskQueueConfigRequest {
	return &matchingservice.UpdateTaskQueueConfigRequest{
		NamespaceId: "ns-id",
		UpdateTaskqueueConfig: &workflowservice.UpdateTaskQueueConfigRequest{
			TaskQueue:     "tq",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			UpdateQueueConcurrencyLimit: &workflowservice.UpdateTaskQueueConfigRequest_ConcurrencyLimitUpdate{
				ConcurrencyLimit: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: limit},
			},
		},
	}
}
