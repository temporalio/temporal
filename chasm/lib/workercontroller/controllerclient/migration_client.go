package controllerclient

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	"go.temporal.io/api/serviceerror"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/chasm/lib/workercontroller"
	"go.temporal.io/server/chasm/lib/workercontroller/convert"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/chasm/lib/workercontroller/handoverstate"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The handover side of Client: it implements ASW's workflow-side MigrationClient.

// CreateFromWorkflowState implements the workflow-side MigrationClient: it prepares a pending target.
func (c *Client) CreateFromWorkflowState(ctx context.Context, args *iface.WorkerControllerInstanceWorkflowArgs, token string, expireTime time.Time) error {
	req, err := handoverstate.WorkflowStateToCHASM(migrationInstanceID(args), args)
	if err != nil {
		return err
	}
	req.MigrationToken = token
	req.ExpireTime = timestamppb.New(expireTime)
	_, err = c.service.CreateFromMigrationState(ctx, req)
	return mapError(err)
}

func (c *Client) ActivateMigration(ctx context.Context, args *iface.WorkerControllerInstanceWorkflowArgs, token string, pendingTaskAdds []*iface.SignalTaskAddRequest) error {
	events := make([]*workercontrollerpb.TaskAddEvent, 0, len(pendingTaskAdds))
	for _, req := range pendingTaskAdds {
		if req != nil {
			events = append(events, convert.TaskAddToCHASM(req))
		}
	}
	var statuses map[string]*commonpb.Payload
	if args.State != nil {
		var err error
		if statuses, err = handoverstate.StatusesToCHASM(args.State.ScalingStatus); err != nil {
			return err
		}
	}
	_, err := c.service.ActivateMigration(ctx, &workercontrollerpb.ActivateMigrationRequest{
		NamespaceId:     args.NamespaceId,
		InstanceId:      migrationInstanceID(args),
		MigrationToken:  token,
		PendingTaskAdds: events,
		// The run's queue only grows during its handover, so a position is a stable sequence number.
		FirstTaskAddSeq:   1,
		AlgorithmStatuses: statuses,
	})
	return migrationError(err)
}

// RecordTaskAdds hands an unactivated workflow run's task-adds back to CHASM. A missing or closed instance owns
// nothing here, so they are dropped.
func (c *Client) RecordTaskAdds(ctx context.Context, args *iface.WorkerControllerInstanceWorkflowArgs, taskAdds []*iface.SignalTaskAddRequest) error {
	for _, req := range taskAdds {
		_, err := c.service.RecordTaskAdd(ctx, &workercontrollerpb.RecordTaskAddRequest{
			NamespaceId: args.NamespaceId,
			InstanceId:  migrationInstanceID(args),
			Event:       convert.TaskAddToCHASM(req),
		})
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok || errors.Is(mapError(err), wciclient.ErrInstanceClosed) {
			return nil
		}
		if err != nil {
			return mapError(err)
		}
	}
	return nil
}

func (c *Client) AbortMigration(ctx context.Context, args *iface.WorkerControllerInstanceWorkflowArgs, token string) error {
	_, err := c.service.AbortMigration(ctx, &workercontrollerpb.AbortMigrationRequest{
		NamespaceId:    args.NamespaceId,
		InstanceId:     migrationInstanceID(args),
		MigrationToken: token,
	})
	return migrationError(err)
}

func migrationInstanceID(args *iface.WorkerControllerInstanceWorkflowArgs) string {
	return instanceID(&deploymentpb.WorkerDeploymentVersion{DeploymentName: args.DeploymentName, BuildId: args.BuildId})
}

// migrationError makes "target gone" definitive for the workflow; everything else stays ambiguous.
func migrationError(err error) error {
	var notFound *serviceerror.NotFound
	var precondition *serviceerror.FailedPrecondition
	switch {
	case err == nil:
		return nil
	case errors.As(err, &notFound),
		errors.As(err, &precondition) && strings.Contains(precondition.Message, workercontroller.ErrMigrationNotPending.Error()):
		return fmt.Errorf("%w: %w", wciclient.ErrMigrationAborted, err)
	default:
		return mapError(err)
	}
}
