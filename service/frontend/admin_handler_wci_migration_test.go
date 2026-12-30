package frontend

import (
	"context"

	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	wciiface "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
)

func (s *adminHandlerSuite) TestMigrateWorkerControllerInstance() {
	fake := &fakeWCIClient{}
	s.handler.wciClient = fake
	request := &adminservice.MigrateWorkerControllerInstanceRequest{
		Namespace: s.namespace.String(), DeploymentName: "dep", BuildId: "build", Identity: "me",
	}
	instanceID := wciclient.GenerateWorkerControllerInstanceWorkflowID(&deploymentpb.WorkerDeploymentVersion{DeploymentName: "dep", BuildId: "build"})

	s.mockNamespaceCache.EXPECT().GetNamespace(s.namespace).Return(s.namespaceEntry, nil)
	_, err := s.handler.MigrateWorkerControllerInstance(context.Background(), request)
	s.NoError(err)
	s.Equal(s.namespaceID.String(), fake.req.GetNamespaceId())
	s.Equal(instanceID, fake.req.GetInstanceId())

	fake.err = serviceerror.NewNotFound("missing")
	s.mockNamespaceCache.EXPECT().GetNamespace(s.namespace).Return(s.namespaceEntry, nil)
	_, err = s.handler.MigrateWorkerControllerInstance(context.Background(), request)
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)

	_, err = s.handler.MigrateWorkerControllerInstance(context.Background(), &adminservice.MigrateWorkerControllerInstanceRequest{Namespace: s.namespace.String(), Identity: "me"})
	var invalid *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalid)
}

// The migrate log names the authenticated principal next to the caller-supplied identity.
func (s *adminHandlerSuite) TestMigrateWorkerControllerInstanceLogsPrincipal() {
	s.handler.wciClient = &fakeWCIClient{}
	request := &adminservice.MigrateWorkerControllerInstanceRequest{
		Namespace: s.namespace.String(), DeploymentName: "dep", BuildId: "build", Identity: "me",
	}
	tagValues := func(tags []tag.Tag) map[string]any {
		out := map[string]any{}
		for _, t := range tags {
			out[t.Key()] = t.Value()
		}
		return out
	}
	for name, principal := range map[string]*commonpb.Principal{
		"with principal":    {Type: "users", Name: "alice"},
		"without principal": nil,
	} {
		s.Run(name, func() {
			logger := log.NewMockLogger(s.controller)
			s.handler.logger = logger
			var got map[string]any
			logger.EXPECT().Info("Migrating worker controller instance", gomock.Any()).Do(func(_ string, tags ...tag.Tag) { got = tagValues(tags) })
			ctx := context.Background()
			if principal != nil {
				ctx = headers.SetPrincipal(ctx, principal)
			}
			s.mockNamespaceCache.EXPECT().GetNamespace(s.namespace).Return(s.namespaceEntry, nil)
			_, err := s.handler.MigrateWorkerControllerInstance(ctx, request)
			s.NoError(err)
			s.Equal("me", got["identity"])
			if principal == nil {
				s.NotContains(got, "principal-type")
				return
			}
			s.Equal("users", got["principal-type"])
			s.Equal("alice", got["principal-name"])
		})
	}
}

// TARGET_CHASM sends the workflow's migrate-to-chasm update; the CHASM client is not called.
func (s *adminHandlerSuite) TestMigrateWorkerControllerInstanceToCHASM() {
	fake := &fakeWCIClient{}
	s.handler.wciClient = fake
	request := &adminservice.MigrateWorkerControllerInstanceRequest{
		Namespace: s.namespace.String(), DeploymentName: "dep", BuildId: "build", Identity: "me",
		Target: adminservice.MigrateWorkerControllerInstanceRequest_TARGET_CHASM,
	}
	instanceID := wciclient.GenerateWorkerControllerInstanceWorkflowID(&deploymentpb.WorkerDeploymentVersion{DeploymentName: "dep", BuildId: "build"})

	s.mockNamespaceCache.EXPECT().GetNamespace(s.namespace).Return(s.namespaceEntry, nil)
	s.mockHistoryClient.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, req *historyservice.UpdateWorkflowExecutionRequest, _ ...grpc.CallOption) (*historyservice.UpdateWorkflowExecutionResponse, error) {
			s.Equal(s.namespaceID.String(), req.GetNamespaceId())
			s.Equal(instanceID, req.GetRequest().GetWorkflowExecution().GetWorkflowId())
			s.Equal(wciiface.UpdateMigrateToCHASM, req.GetRequest().GetRequest().GetInput().GetName())
			return &historyservice.UpdateWorkflowExecutionResponse{Response: &workflowservice.UpdateWorkflowExecutionResponse{
				Stage:   enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
				Outcome: &updatepb.Outcome{Value: &updatepb.Outcome_Success{Success: &commonpb.Payloads{}}},
			}}, nil
		})
	_, err := s.handler.MigrateWorkerControllerInstance(context.Background(), request)
	s.NoError(err)
	s.Nil(fake.req)

	// Already on CHASM: no workflow runs the WCI.
	s.mockNamespaceCache.EXPECT().GetNamespace(s.namespace).Return(s.namespaceEntry, nil)
	s.mockHistoryClient.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewNotFound("workflow execution already completed"))
	_, err = s.handler.MigrateWorkerControllerInstance(context.Background(), request)
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)
}
