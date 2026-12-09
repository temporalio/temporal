package interceptor

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common/api"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/tasktoken"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

func TestRoutingKeyInterceptor_AllMethods(t *testing.T) {
	extractor := NewRoutingKeyExtractor()
	logger := log.NewTestLogger()
	interceptor := NewRoutingKeyInterceptor(
		[]RoutingKeyExtractorFunc{WorkflowServiceExtractor(extractor)},
		logger,
	)

	serializer := tasktoken.NewSerializer()
	createTaskToken := func(workflowID string) []byte {
		taskToken := &tokenspb.Task{WorkflowId: workflowID}
		tokenBytes, err := serializer.Serialize(taskToken)
		require.NoError(t, err)
		return tokenBytes
	}

	// Test all methods in methodToPattern
	testCases := []struct {
		methodName         string
		request            any
		expectedRoutingKey namespace.RoutingKey
	}{
		// PatternWorkflowID methods (direct WorkflowId field)
		{
			methodName:         "StartWorkflowExecution",
			request:            &workflowservice.StartWorkflowExecutionRequest{WorkflowId: "wf-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "SignalWithStartWorkflowExecution",
			request:            &workflowservice.SignalWithStartWorkflowExecutionRequest{WorkflowId: "wf-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "PauseWorkflowExecution",
			request:            &workflowservice.PauseWorkflowExecutionRequest{WorkflowId: "wf-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "UnpauseWorkflowExecution",
			request:            &workflowservice.UnpauseWorkflowExecutionRequest{WorkflowId: "wf-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "RecordActivityTaskHeartbeatById",
			request:            &workflowservice.RecordActivityTaskHeartbeatByIdRequest{WorkflowId: "wf-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "RespondActivityTaskCompletedById",
			request:            &workflowservice.RespondActivityTaskCompletedByIdRequest{WorkflowId: "wf-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "RespondActivityTaskCanceledById",
			request:            &workflowservice.RespondActivityTaskCanceledByIdRequest{WorkflowId: "wf-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "RespondActivityTaskFailedById",
			request:            &workflowservice.RespondActivityTaskFailedByIdRequest{WorkflowId: "wf-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},

		// PatternWorkflowExecution methods (GetWorkflowExecution().GetWorkflowId())
		{
			methodName:         "DeleteWorkflowExecution",
			request:            &workflowservice.DeleteWorkflowExecutionRequest{WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "RequestCancelWorkflowExecution",
			request:            &workflowservice.RequestCancelWorkflowExecutionRequest{WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "ResetWorkflowExecution",
			request:            &workflowservice.ResetWorkflowExecutionRequest{WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "SignalWorkflowExecution",
			request:            &workflowservice.SignalWorkflowExecutionRequest{WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "TerminateWorkflowExecution",
			request:            &workflowservice.TerminateWorkflowExecutionRequest{WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "UpdateWorkflowExecution",
			request:            &workflowservice.UpdateWorkflowExecutionRequest{WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "UpdateWorkflowExecutionOptions",
			request:            &workflowservice.UpdateWorkflowExecutionOptionsRequest{WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},

		// PatternExecution methods (GetExecution().GetWorkflowId())
		{
			methodName:         "DescribeWorkflowExecution",
			request:            &workflowservice.DescribeWorkflowExecutionRequest{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "GetWorkflowExecutionHistory",
			request:            &workflowservice.GetWorkflowExecutionHistoryRequest{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "GetWorkflowExecutionHistoryReverse",
			request:            &workflowservice.GetWorkflowExecutionHistoryReverseRequest{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "QueryWorkflow",
			request:            &workflowservice.QueryWorkflowRequest{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "ResetStickyTaskQueue",
			request:            &workflowservice.ResetStickyTaskQueueRequest{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "ResetActivity",
			request:            &workflowservice.ResetActivityRequest{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "PauseActivity",
			request:            &workflowservice.PauseActivityRequest{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "UnpauseActivity",
			request:            &workflowservice.UnpauseActivityRequest{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "UpdateActivityOptions",
			request:            &workflowservice.UpdateActivityOptionsRequest{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "TriggerWorkflowRule",
			request:            &workflowservice.TriggerWorkflowRuleRequest{Execution: &commonpb.WorkflowExecution{WorkflowId: "wf-id"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},

		// PatternTaskToken methods (TaskToken deserialization)
		{
			methodName:         "RecordActivityTaskHeartbeat",
			request:            &workflowservice.RecordActivityTaskHeartbeatRequest{TaskToken: createTaskToken("wf-id")},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "RespondActivityTaskCompleted",
			request:            &workflowservice.RespondActivityTaskCompletedRequest{TaskToken: createTaskToken("wf-id")},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "RespondActivityTaskCanceled",
			request:            &workflowservice.RespondActivityTaskCanceledRequest{TaskToken: createTaskToken("wf-id")},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "RespondActivityTaskFailed",
			request:            &workflowservice.RespondActivityTaskFailedRequest{TaskToken: createTaskToken("wf-id")},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "RespondWorkflowTaskCompleted",
			request:            &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: createTaskToken("wf-id")},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},
		{
			methodName:         "RespondWorkflowTaskFailed",
			request:            &workflowservice.RespondWorkflowTaskFailedRequest{TaskToken: createTaskToken("wf-id")},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},

		// PatternMultiOperation
		{
			methodName: "ExecuteMultiOperation",
			request: &workflowservice.ExecuteMultiOperationRequest{
				Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
					{
						Operation: &workflowservice.ExecuteMultiOperationRequest_Operation_StartWorkflow{
							StartWorkflow: &workflowservice.StartWorkflowExecutionRequest{WorkflowId: "wf-id"},
						},
					},
				},
			},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-id"},
		},

		// task queue name
		{
			methodName:         "UpdateTaskQueueConfig",
			request:            &workflowservice.UpdateTaskQueueConfigRequest{TaskQueue: "test-task-queue"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-task-queue"},
		},
		{
			methodName:         "UpdateWorkerVersioningRules",
			request:            &workflowservice.UpdateWorkerVersioningRulesRequest{TaskQueue: "test-task-queue"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-task-queue"},
		},
		{
			methodName:         "GetWorkerVersioningRules",
			request:            &workflowservice.GetWorkerVersioningRulesRequest{TaskQueue: "test-task-queue"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-task-queue"},
		},
		{
			methodName:         "UpdateWorkerBuildIdCompatibility",
			request:            &workflowservice.UpdateWorkerBuildIdCompatibilityRequest{TaskQueue: "test-task-queue"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-task-queue"},
		},
		{
			methodName:         "GetWorkerBuildIdCompatibility",
			request:            &workflowservice.GetWorkerBuildIdCompatibilityRequest{TaskQueue: "test-task-queue"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-task-queue"},
		},

		// task queue name (from TaskQueue message)
		{
			methodName:         "ListTaskQueuePartitions",
			request:            &workflowservice.ListTaskQueuePartitionsRequest{TaskQueue: &taskqueuepb.TaskQueue{Name: "test-task-queue"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-task-queue"},
		},

		// deployment name
		{
			methodName:         "CreateWorkerDeployment",
			request:            &workflowservice.CreateWorkerDeploymentRequest{DeploymentName: "test-deployment"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-deployment"},
		},
		{
			methodName:         "DescribeWorkerDeployment",
			request:            &workflowservice.DescribeWorkerDeploymentRequest{DeploymentName: "test-deployment"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-deployment"},
		},
		{
			methodName:         "DeleteWorkerDeployment",
			request:            &workflowservice.DeleteWorkerDeploymentRequest{DeploymentName: "test-deployment"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-deployment"},
		},
		{
			methodName:         "SetWorkerDeploymentCurrentVersion",
			request:            &workflowservice.SetWorkerDeploymentCurrentVersionRequest{DeploymentName: "test-deployment"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-deployment"},
		},
		{
			methodName:         "SetWorkerDeploymentManager",
			request:            &workflowservice.SetWorkerDeploymentManagerRequest{DeploymentName: "test-deployment"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-deployment"},
		},
		{
			methodName:         "SetWorkerDeploymentRampingVersion",
			request:            &workflowservice.SetWorkerDeploymentRampingVersionRequest{DeploymentName: "test-deployment"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-deployment"},
		},

		// deployment name (from WorkerDeploymentVersion message)
		{
			methodName:         "DescribeWorkerDeploymentVersion",
			request:            &workflowservice.DescribeWorkerDeploymentVersionRequest{DeploymentVersion: &deploymentpb.WorkerDeploymentVersion{DeploymentName: "test-deployment"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-deployment"},
		},
		{
			methodName:         "DeleteWorkerDeploymentVersion",
			request:            &workflowservice.DeleteWorkerDeploymentVersionRequest{DeploymentVersion: &deploymentpb.WorkerDeploymentVersion{DeploymentName: "test-deployment"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-deployment"},
		},
		{
			methodName:         "UpdateWorkerDeploymentVersionMetadata",
			request:            &workflowservice.UpdateWorkerDeploymentVersionMetadataRequest{DeploymentVersion: &deploymentpb.WorkerDeploymentVersion{DeploymentName: "test-deployment"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-deployment"},
		},
		{
			methodName:         "CreateWorkerDeploymentVersion",
			request:            &workflowservice.CreateWorkerDeploymentVersionRequest{DeploymentVersion: &deploymentpb.WorkerDeploymentVersion{DeploymentName: "test-deployment"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-deployment"},
		},
		{
			methodName:         "UpdateWorkerDeploymentVersionComputeConfig",
			request:            &workflowservice.UpdateWorkerDeploymentVersionComputeConfigRequest{DeploymentVersion: &deploymentpb.WorkerDeploymentVersion{DeploymentName: "test-deployment"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-deployment"},
		},
		{
			methodName:         "ValidateWorkerDeploymentVersionComputeConfig",
			request:            &workflowservice.ValidateWorkerDeploymentVersionComputeConfigRequest{DeploymentVersion: &deploymentpb.WorkerDeploymentVersion{DeploymentName: "test-deployment"}},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-deployment"},
		},

		// standalone activity ID
		{
			methodName:         "DeleteActivityExecution",
			request:            &workflowservice.DeleteActivityExecutionRequest{ActivityId: "test-activity-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-activity-id"},
		},

		// standalone Nexus operation ID
		{
			methodName:         "StartNexusOperationExecution",
			request:            &workflowservice.StartNexusOperationExecutionRequest{OperationId: "test-operation-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-operation-id"},
		},
		{
			methodName:         "DescribeNexusOperationExecution",
			request:            &workflowservice.DescribeNexusOperationExecutionRequest{OperationId: "test-operation-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-operation-id"},
		},
		{
			methodName:         "PollNexusOperationExecution",
			request:            &workflowservice.PollNexusOperationExecutionRequest{OperationId: "test-operation-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-operation-id"},
		},
		{
			methodName:         "RequestCancelNexusOperationExecution",
			request:            &workflowservice.RequestCancelNexusOperationExecutionRequest{OperationId: "test-operation-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-operation-id"},
		},
		{
			methodName:         "TerminateNexusOperationExecution",
			request:            &workflowservice.TerminateNexusOperationExecutionRequest{OperationId: "test-operation-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-operation-id"},
		},
		{
			methodName:         "DeleteNexusOperationExecution",
			request:            &workflowservice.DeleteNexusOperationExecutionRequest{OperationId: "test-operation-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-operation-id"},
		},

		// namespace
		{
			methodName:         "FetchWorkerConfig",
			request:            &workflowservice.FetchWorkerConfigRequest{Namespace: "test-namespace"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-namespace"},
		},
		{
			methodName:         "UpdateWorkerConfig",
			request:            &workflowservice.UpdateWorkerConfigRequest{Namespace: "test-namespace"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-namespace"},
		},
		{
			methodName:         "DescribeWorker",
			request:            &workflowservice.DescribeWorkerRequest{Namespace: "test-namespace"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-namespace"},
		},
		{
			methodName:         "RecordWorkerHeartbeat",
			request:            &workflowservice.RecordWorkerHeartbeatRequest{Namespace: "test-namespace"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-namespace"},
		},
		// workflow ID (from UpdateRef)
		{
			methodName: "PollWorkflowExecutionUpdate",
			request: &workflowservice.PollWorkflowExecutionUpdateRequest{
				UpdateRef: &updatepb.UpdateRef{
					WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "test-workflow-id"},
				},
			},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-workflow-id"},
		},

		// PatternPollerGroupID methods (GetPollerGroupId())
		{
			methodName:         "PollWorkflowTaskQueue",
			request:            &workflowservice.PollWorkflowTaskQueueRequest{PollerGroupId: "test-poller-group-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-poller-group-id", Strategy: namespace.RoutingStrategyPollerGroup},
		},
		{
			methodName:         "PollActivityTaskQueue",
			request:            &workflowservice.PollActivityTaskQueueRequest{PollerGroupId: "test-poller-group-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-poller-group-id", Strategy: namespace.RoutingStrategyPollerGroup},
		},
		{
			methodName:         "PollNexusTaskQueue",
			request:            &workflowservice.PollNexusTaskQueueRequest{PollerGroupId: "test-poller-group-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-poller-group-id", Strategy: namespace.RoutingStrategyPollerGroup},
		},
		{
			methodName:         "RespondQueryTaskCompleted",
			request:            &workflowservice.RespondQueryTaskCompletedRequest{PollerGroupId: "test-poller-group-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-poller-group-id", Strategy: namespace.RoutingStrategyPollerGroup},
		},
		{
			methodName:         "RespondNexusTaskCompleted",
			request:            &workflowservice.RespondNexusTaskCompletedRequest{PollerGroupId: "test-poller-group-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-poller-group-id", Strategy: namespace.RoutingStrategyPollerGroup},
		},
		{
			methodName:         "RespondNexusTaskFailed",
			request:            &workflowservice.RespondNexusTaskFailedRequest{PollerGroupId: "test-poller-group-id"},
			expectedRoutingKey: namespace.RoutingKey{ID: "test-poller-group-id", Strategy: namespace.RoutingStrategyPollerGroup},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.methodName, func(t *testing.T) {
			capturedRoutingKey := namespace.RoutingKey{}
			handler := func(ctx context.Context, req any) (any, error) {
				capturedRoutingKey = GetRoutingKeyFromContext(ctx)
				return nil, nil
			}

			info := &grpc.UnaryServerInfo{
				FullMethod: api.WorkflowServicePrefix + tc.methodName,
			}

			_, err := interceptor.Intercept(context.Background(), tc.request, info, handler)
			require.NoError(t, err)
			require.Equal(t, tc.expectedRoutingKey, capturedRoutingKey)
		})
	}

}

func TestRoutingKeyInterceptor_SkipsNonWorkflowServiceAndUnmappedMethods(t *testing.T) {
	extractor := NewRoutingKeyExtractor()
	logger := log.NewTestLogger()
	interceptor := NewRoutingKeyInterceptor(
		[]RoutingKeyExtractorFunc{WorkflowServiceExtractor(extractor)},
		logger,
	)

	testCases := []struct {
		name       string
		fullMethod string
		request    any
	}{
		{
			name:       "NonWorkflowServiceAPI",
			fullMethod: "/temporal.api.operatorservice.v1.OperatorService/AddSearchAttributes",
			request:    &workflowservice.StartWorkflowExecutionRequest{WorkflowId: "should-not-extract"},
		},
		{
			name:       "UnmappedMethod",
			fullMethod: api.WorkflowServicePrefix + "ListNamespaces",
			request:    &workflowservice.ListNamespacesRequest{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			capturedRoutingKey := namespace.RoutingKey{}
			handler := func(ctx context.Context, req any) (any, error) {
				capturedRoutingKey = GetRoutingKeyFromContext(ctx)
				return nil, nil
			}

			info := &grpc.UnaryServerInfo{FullMethod: tc.fullMethod}
			_, err := interceptor.Intercept(context.Background(), tc.request, info, handler)
			require.NoError(t, err)
			require.Empty(t, capturedRoutingKey)
		})
	}
}

func TestRoutingKeyInterceptor_EdgeCases(t *testing.T) {
	extractor := NewRoutingKeyExtractor()
	logger := log.NewTestLogger()
	interceptor := NewRoutingKeyInterceptor(
		[]RoutingKeyExtractorFunc{WorkflowServiceExtractor(extractor)},
		logger,
	)

	testCases := []struct {
		name               string
		methodName         string
		request            any
		expectedRoutingKey namespace.RoutingKey
	}{
		{
			name:               "NilWorkflowExecution",
			methodName:         "TerminateWorkflowExecution",
			request:            &workflowservice.TerminateWorkflowExecutionRequest{WorkflowExecution: nil},
			expectedRoutingKey: namespace.RoutingKey{},
		},
		{
			name:               "InvalidTaskToken",
			methodName:         "RespondActivityTaskCompleted",
			request:            &workflowservice.RespondActivityTaskCompletedRequest{TaskToken: []byte("invalid")},
			expectedRoutingKey: namespace.RoutingKey{},
		},
		{
			name:               "EmptyMultiOperations",
			methodName:         "ExecuteMultiOperation",
			request:            &workflowservice.ExecuteMultiOperationRequest{Operations: nil},
			expectedRoutingKey: namespace.RoutingKey{},
		},
		{
			name:       "MultiOperation_UpdateWorkflowFallback",
			methodName: "ExecuteMultiOperation",
			request: &workflowservice.ExecuteMultiOperationRequest{
				Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{
					{
						Operation: &workflowservice.ExecuteMultiOperationRequest_Operation_UpdateWorkflow{
							UpdateWorkflow: &workflowservice.UpdateWorkflowExecutionRequest{
								WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "wf-update"},
								Request:           &updatepb.Request{},
							},
						},
					},
				},
			},
			expectedRoutingKey: namespace.RoutingKey{ID: "wf-update"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			capturedRoutingKey := namespace.RoutingKey{}
			handler := func(ctx context.Context, req any) (any, error) {
				capturedRoutingKey = GetRoutingKeyFromContext(ctx)
				return nil, nil
			}

			info := &grpc.UnaryServerInfo{
				FullMethod: api.WorkflowServicePrefix + tc.methodName,
			}

			_, err := interceptor.Intercept(context.Background(), tc.request, info, handler)
			require.NoError(t, err)
			require.Equal(t, tc.expectedRoutingKey, capturedRoutingKey)
		})
	}
}

func TestRoutingKeyContext(t *testing.T) {
	t.Run("RoundTrip", func(t *testing.T) {
		ctx := AddRoutingKeyToContext(context.Background(), namespace.RoutingKey{ID: "test-business-id"})
		require.Equal(t, namespace.RoutingKey{ID: "test-business-id"}, GetRoutingKeyFromContext(ctx))
	})

	t.Run("MissingReturnsRoutingKey{}", func(t *testing.T) {
		require.Equal(t, namespace.RoutingKey{}, GetRoutingKeyFromContext(context.Background()))
	})
}

func TestRoutingKeyInterceptor_MultipleExtractors(t *testing.T) {
	logger := log.NewTestLogger()

	// Create two custom extractors
	customExtractor1 := func(_ context.Context, req any, fullMethod string) namespace.RoutingKey {
		if fullMethod == "/custom.service/Method1" {
			return namespace.RoutingKey{ID: "extractor1-result"}
		}
		return namespace.RoutingKey{}
	}
	customExtractor2 := func(_ context.Context, req any, fullMethod string) namespace.RoutingKey {
		if fullMethod == "/custom.service/Method2" {
			return namespace.RoutingKey{ID: "extractor2-result"}
		}
		return namespace.RoutingKey{}
	}

	interceptor := NewRoutingKeyInterceptor(
		[]RoutingKeyExtractorFunc{customExtractor1, customExtractor2},
		logger,
	)

	testCases := []struct {
		name               string
		fullMethod         string
		expectedRoutingKey namespace.RoutingKey
	}{
		{
			name:               "FirstExtractorMatches",
			fullMethod:         "/custom.service/Method1",
			expectedRoutingKey: namespace.RoutingKey{ID: "extractor1-result"},
		},
		{
			name:               "SecondExtractorMatches",
			fullMethod:         "/custom.service/Method2",
			expectedRoutingKey: namespace.RoutingKey{ID: "extractor2-result"},
		},
		{
			name:               "NoExtractorMatches",
			fullMethod:         "/custom.service/Method3",
			expectedRoutingKey: namespace.RoutingKey{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			capturedRoutingKey := namespace.RoutingKey{}
			handler := func(ctx context.Context, req any) (any, error) {
				capturedRoutingKey = GetRoutingKeyFromContext(ctx)
				return nil, nil
			}

			info := &grpc.UnaryServerInfo{FullMethod: tc.fullMethod}
			_, err := interceptor.Intercept(context.Background(), nil, info, handler)
			require.NoError(t, err)
			require.Equal(t, tc.expectedRoutingKey, capturedRoutingKey)
		})
	}
}

func TestRoutingKeyInterceptor_WithExtractors(t *testing.T) {
	logger := log.NewTestLogger()

	// Original extractor
	originalExtractor := func(_ context.Context, req any, fullMethod string) namespace.RoutingKey {
		if fullMethod == "/original/Method" {
			return namespace.RoutingKey{ID: "original-result"}
		}
		return namespace.RoutingKey{}
	}

	// New extractor to prepend
	newExtractor := func(_ context.Context, req any, fullMethod string) namespace.RoutingKey {
		if fullMethod == "/new/Method" {
			return namespace.RoutingKey{ID: "new-result"}
		}
		return namespace.RoutingKey{}
	}

	// Create interceptor with original extractor
	originalInterceptor := NewRoutingKeyInterceptor(
		[]RoutingKeyExtractorFunc{originalExtractor},
		logger,
	)

	// Add new extractor using WithExtractors
	extendedInterceptor := originalInterceptor.WithExtractors(newExtractor)

	t.Run("NewExtractorMatchesFirst", func(t *testing.T) {
		capturedRoutingKey := namespace.RoutingKey{}
		handler := func(ctx context.Context, req any) (any, error) {
			capturedRoutingKey = GetRoutingKeyFromContext(ctx)
			return nil, nil
		}

		info := &grpc.UnaryServerInfo{FullMethod: "/new/Method"}
		_, err := extendedInterceptor.Intercept(context.Background(), nil, info, handler)
		require.NoError(t, err)
		require.Equal(t, namespace.RoutingKey{ID: "new-result"}, capturedRoutingKey)
	})

	t.Run("OriginalExtractorStillWorks", func(t *testing.T) {
		capturedRoutingKey := namespace.RoutingKey{}
		handler := func(ctx context.Context, req any) (any, error) {
			capturedRoutingKey = GetRoutingKeyFromContext(ctx)
			return nil, nil
		}

		info := &grpc.UnaryServerInfo{FullMethod: "/original/Method"}
		_, err := extendedInterceptor.Intercept(context.Background(), nil, info, handler)
		require.NoError(t, err)
		require.Equal(t, namespace.RoutingKey{ID: "original-result"}, capturedRoutingKey)
	})

	t.Run("OriginalInterceptorUnchanged", func(t *testing.T) {
		capturedRoutingKey := namespace.RoutingKey{}
		handler := func(ctx context.Context, req any) (any, error) {
			capturedRoutingKey = GetRoutingKeyFromContext(ctx)
			return nil, nil
		}

		// Original interceptor should not have the new extractor
		info := &grpc.UnaryServerInfo{FullMethod: "/new/Method"}
		_, err := originalInterceptor.Intercept(context.Background(), nil, info, handler)
		require.NoError(t, err)
		require.Equal(t, namespace.RoutingKey{}, capturedRoutingKey)
	})
}

func TestRoutingKeyInterceptor_FirstMatchingExtractorWins(t *testing.T) {
	logger := log.NewTestLogger()

	// Both extractors match the same method, but first should win
	extractor1 := func(_ context.Context, req any, fullMethod string) namespace.RoutingKey {
		if fullMethod == "/test/Method" {
			return namespace.RoutingKey{ID: "first-wins"}
		}
		return namespace.RoutingKey{}
	}
	extractor2 := func(_ context.Context, req any, fullMethod string) namespace.RoutingKey {
		if fullMethod == "/test/Method" {
			return namespace.RoutingKey{ID: "second-loses"}
		}
		return namespace.RoutingKey{}
	}

	interceptor := NewRoutingKeyInterceptor(
		[]RoutingKeyExtractorFunc{extractor1, extractor2},
		logger,
	)

	capturedRoutingKey := namespace.RoutingKey{}
	handler := func(ctx context.Context, req any) (any, error) {
		capturedRoutingKey = GetRoutingKeyFromContext(ctx)
		return nil, nil
	}

	info := &grpc.UnaryServerInfo{FullMethod: "/test/Method"}
	_, err := interceptor.Intercept(context.Background(), nil, info, handler)
	require.NoError(t, err)
	require.Equal(t, namespace.RoutingKey{ID: "first-wins"}, capturedRoutingKey)
}

// TestMethodToPatternMapping verifies the fallback map covers only cases the
// codegen-driven extractor (routing_key_extractor_gen.go) cannot express:
// task token deserialization, ExecuteMultiOperation, namespace-level routing,
// and the legacy GetWorkflowId() fallback for *ById methods whose callers
// have not yet populated the resource_id proto field.
func TestMethodToPatternMapping(t *testing.T) {
	expectedMappings := map[string]RoutingKeyPattern{
		// PatternWorkflowID — legacy fallback for *ById methods.
		"RecordActivityTaskHeartbeatById":  PatternWorkflowID,
		"RespondActivityTaskCompletedById": PatternWorkflowID,
		"RespondActivityTaskCanceledById":  PatternWorkflowID,
		"RespondActivityTaskFailedById":    PatternWorkflowID,

		// PatternTaskToken
		"RespondActivityTaskHandoff":   PatternActivityTaskToken,
		"RecordActivityTaskHeartbeat":  PatternTaskToken,
		"RespondActivityTaskCompleted": PatternTaskToken,
		"RespondActivityTaskCanceled":  PatternTaskToken,
		"RespondActivityTaskFailed":    PatternTaskToken,
		"RespondWorkflowTaskCompleted": PatternTaskToken,
		"RespondWorkflowTaskFailed":    PatternTaskToken,

		// PatternMultiOperation
		"ExecuteMultiOperation": PatternMultiOperation,

		// PatternNamespace
		"FetchWorkerConfig":     PatternNamespace,
		"UpdateWorkerConfig":    PatternNamespace,
		"DescribeWorker":        PatternNamespace,
		"RecordWorkerHeartbeat": PatternNamespace,
	}

	require.Equal(t, expectedMappings, methodToPattern)
}

func TestActivityHandoffRouting(t *testing.T) {
	t.Parallel()

	ref, err := proto.Marshal(&persistencespb.ChasmComponentRef{NamespaceId: "namespace-id", BusinessId: "activity-id"})
	require.NoError(t, err)
	missingNamespace, err := proto.Marshal(&persistencespb.ChasmComponentRef{BusinessId: "activity-id"})
	require.NoError(t, err)
	missingBusinessID, err := proto.Marshal(&persistencespb.ChasmComponentRef{NamespaceId: "namespace-id"})
	require.NoError(t, err)

	serializer := tasktoken.NewSerializer()
	t.Run("malformed task token", func(t *testing.T) {
		t.Parallel()
		extract := WorkflowServiceExtractor(NewRoutingKeyExtractor())
		got := extract(t.Context(), &workflowservice.RespondActivityTaskHandoffRequest{TaskToken: []byte{0xff}},
			api.WorkflowServicePrefix+"RespondActivityTaskHandoff")
		require.Equal(t, namespace.RoutingKey{}, got)
	})
	t.Run("request without task token getter", func(t *testing.T) {
		t.Parallel()
		got := NewRoutingKeyExtractor().Extract(struct{}{}, PatternActivityTaskToken)
		require.Equal(t, namespace.RoutingKey{}, got)
	})
	for _, tc := range []struct {
		name       string
		token      *tokenspb.Task
		resourceID string
		want       string
	}{
		{name: "standalone token", token: &tokenspb.Task{NamespaceId: "namespace-id", ComponentRef: ref}, want: "activity-id"},
		{name: "workflow token", token: &tokenspb.Task{NamespaceId: "namespace-id", WorkflowId: "workflow-id"}, want: "workflow-id"},
		{name: "resource ID takes precedence", token: &tokenspb.Task{WorkflowId: "workflow-id"}, resourceID: "activity:explicit-id", want: "explicit-id"},
		{name: "malformed component never falls back to workflow", token: &tokenspb.Task{ComponentRef: []byte("bad-ref"), WorkflowId: "wrong-workflow"}},
		{name: "invalid component", token: &tokenspb.Task{ComponentRef: []byte{0x08, 1}, WorkflowId: "wrong-workflow"}},
		{name: "missing component namespace never falls back to workflow", token: &tokenspb.Task{ComponentRef: missingNamespace, WorkflowId: "wrong-workflow"}},
		{name: "missing component business ID never falls back to workflow", token: &tokenspb.Task{ComponentRef: missingBusinessID, WorkflowId: "wrong-workflow"}},
		{name: "empty token", token: &tokenspb.Task{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b, err := serializer.Serialize(tc.token)
			require.NoError(t, err)
			extract := WorkflowServiceExtractor(NewRoutingKeyExtractor())
			got := extract(t.Context(), &workflowservice.RespondActivityTaskHandoffRequest{
				TaskToken: b, ResourceId: tc.resourceID,
			}, api.WorkflowServicePrefix+"RespondActivityTaskHandoff")
			require.Equal(t, namespace.RoutingKey{ID: tc.want}, got)
		})
	}
}
