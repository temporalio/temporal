package frontend

import (
	"context"

	deploymentpb "go.temporal.io/api/deployment/v1"
	"go.temporal.io/api/serviceerror"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/server/api/adminservice/v1"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/namespace"
)

// MigrateWorkerControllerInstance moves a CHASM-backed WCI to its workflow; see ASW docs/chasm-migration.md.
func (adh *AdminHandler) MigrateWorkerControllerInstance(
	ctx context.Context,
	request *adminservice.MigrateWorkerControllerInstanceRequest,
) (_ *adminservice.MigrateWorkerControllerInstanceResponse, retErr error) {
	defer log.CapturePanic(adh.logger, &retErr)
	if request == nil {
		return nil, errRequestNotSet
	}
	if request.GetNamespace() == "" {
		return nil, errNamespaceNotSet
	}
	if request.GetDeploymentName() == "" || request.GetBuildId() == "" {
		return nil, serviceerror.NewInvalidArgument("DeploymentName and BuildId must be set on request.")
	}
	if request.GetIdentity() == "" {
		return nil, errIdentityNotSet
	}
	nsEntry, err := adh.namespaceRegistry.GetNamespace(namespace.Name(request.GetNamespace()))
	if err != nil {
		return nil, err
	}
	version := &deploymentpb.WorkerDeploymentVersion{
		DeploymentName: request.GetDeploymentName(),
		BuildId:        request.GetBuildId(),
	}
	instanceID := wciclient.GenerateWorkerControllerInstanceWorkflowID(version)
	target := request.GetTarget()
	tags := []tag.Tag{tag.WorkflowNamespace(request.GetNamespace()), tag.WorkflowID(instanceID), tag.NewStringTag("identity", request.GetIdentity()),
		tag.NewStringerTag("target", target)}
	// The identity is whatever the caller sent; the principal is who authenticated, when the principal header is on.
	if principal := headers.GetPrincipal(ctx); principal != nil {
		tags = append(tags, tag.NewStringTag("principal-type", principal.GetType()), tag.NewStringTag("principal-name", principal.GetName()))
	}
	adh.logger.Info("Migrating worker controller instance", tags...)

	switch target {
	case adminservice.MigrateWorkerControllerInstanceRequest_TARGET_UNSPECIFIED, adminservice.MigrateWorkerControllerInstanceRequest_TARGET_WORKFLOW:
		_, err := adh.wciClient.MigrateToWorkflow(ctx, &workercontrollerpb.MigrateToWorkflowRequest{
			NamespaceId: nsEntry.ID().String(),
			InstanceId:  instanceID,
		})
		if err != nil {
			return nil, err
		}
	case adminservice.MigrateWorkerControllerInstanceRequest_TARGET_CHASM:
		if err := wciclient.RequestMigrationToCHASM(ctx, adh.historyClient, nsEntry, version, request.GetIdentity()); err != nil {
			return nil, err
		}
	default:
		return nil, serviceerror.NewInvalidArgumentf("unknown target: %v", target)
	}
	return &adminservice.MigrateWorkerControllerInstanceResponse{}, nil
}
