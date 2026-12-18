package scheduleinvariants

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/service/worker/scheduler/scheduleaudit"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// auditLoaders feeds the schedule audit from inside the server, for one namespace. Unlike the
// tdbg loaders it never retries: a busy or failing namespace is skipped for this pass.
//
//   - DescribeNamespace is answered from the namespace registry, with no RPC.
//   - LookupSchedule calls DescribeSchedule on the frontend, under the sampled audit's own
//     frontend limiter.
//   - ListExecutions reads the visibility manager directly, under the scanner's visibility
//     limiter, so it does not count against the namespace's frontend visibility limit.
type auditLoaders struct {
	a  *Activities
	ns *namespace.Namespace
	// loaded is every visibility row read, per schedule.
	loaded map[string][]scheduleaudit.Execution
}

var _ scheduleaudit.ScheduleLoader = (*auditLoaders)(nil)
var _ scheduleaudit.ExecutionLoader = (*auditLoaders)(nil)

func (l *auditLoaders) ListScheduleIDs(context.Context, string, func(string) error) error {
	return errors.New("the sampled audit names its schedules; it never lists a namespace")
}

func (l *auditLoaders) LookupSchedule(ctx context.Context, nsName, scheduleID string) (scheduleaudit.ScheduleEntry, error) {
	if err := l.a.frontendLimiter.Wait(ctx); err != nil {
		return scheduleaudit.ScheduleEntry{}, err
	}
	resp, err := l.a.sdkClientFactory.GetSystemClient().WorkflowService().DescribeSchedule(ctx, &workflowservice.DescribeScheduleRequest{
		Namespace:  nsName,
		ScheduleId: scheduleID,
	})
	if isNotFound(err) {
		// Deleted since it was listed. Report it paused so the audit drops it, as it does for
		// schedules it lists itself; it treats a missing named schedule as an error.
		return scheduleaudit.ScheduleEntry{ID: scheduleID, Paused: true}, nil
	}
	if err != nil {
		return scheduleaudit.ScheduleEntry{}, err
	}
	return scheduleaudit.ScheduleEntryFromDescribe(scheduleID, resp), nil
}

func (l *auditLoaders) DescribeNamespace(context.Context, string) (scheduleaudit.NamespaceInfo, error) {
	return scheduleaudit.NamespaceInfo{ID: l.ns.ID().String(), Retention: l.ns.Retention()}, nil
}

func (l *auditLoaders) ListExecutions(
	ctx context.Context,
	nsName string,
	scheduleIDs []string,
	queryStart, windowEnd time.Time,
) (map[string][]scheduleaudit.Execution, error) {
	wanted := make(map[string]struct{}, len(scheduleIDs))
	for _, id := range scheduleIDs {
		wanted[id] = struct{}{}
	}
	out := make(map[string][]scheduleaudit.Execution, len(scheduleIDs))
	query := scheduleaudit.ExecutionQuery(scheduleIDs, queryStart, windowEnd)
	var pageToken []byte
	for page := 0; ; page++ {
		if page == sampledAuditMaxExecutionPages {
			return nil, fmt.Errorf("more than %d pages of executions for %d schedules in %s; skipped",
				sampledAuditMaxExecutionPages, len(scheduleIDs), nsName)
		}
		if err := l.a.rateLimiter.Wait(ctx); err != nil {
			return nil, err
		}
		resp, err := l.a.visibilityManager.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
			NamespaceID:   l.ns.ID(),
			Namespace:     l.ns.Name(),
			PageSize:      sampledAuditExecutionPageSize,
			NextPageToken: pageToken,
			Query:         query,
		})
		if err != nil {
			return nil, err
		}
		scheduleaudit.AppendExecutions(resp.Executions, wanted, out)
		if len(resp.NextPageToken) == 0 {
			break
		}
		pageToken = resp.NextPageToken
	}
	for id, execs := range out {
		l.loaded[id] = append(l.loaded[id], execs...)
	}
	return out, nil
}

// isNotFound reports whether err is a NotFound, whether it arrives as a serviceerror or as a
// raw gRPC status.
func isNotFound(err error) bool {
	return err != nil && (common.IsNotFoundError(err) || status.Code(err) == codes.NotFound)
}
