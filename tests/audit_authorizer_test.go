package tests

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/tests/testcore"
)

type AuditAuthorizerSuite struct {
	parallelsuite.Suite[*AuditAuthorizerSuite]
}

func TestAuditAuthorizerSuite(t *testing.T) {
	parallelsuite.Run(t, &AuditAuthorizerSuite{})
}

type auditEventRecorder struct {
	mu     sync.Mutex
	events []authorization.AuditEvent
}

func (r *auditEventRecorder) Record(event authorization.AuditEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
}

func (r *auditEventRecorder) Events() []authorization.AuditEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]authorization.AuditEvent(nil), r.events...)
}

func (s *AuditAuthorizerSuite) TestDeniedAndAllowedCallsAreAudited() {
	env := testcore.NewEnv(s.T(), testcore.WithDedicatedCluster())
	recorder := &auditEventRecorder{}
	denyTerminate := true
	var denyMu sync.Mutex
	delegate := authorizerFunc(func(_ context.Context, _ *authorization.Claims, target *authorization.CallTarget) (authorization.Result, error) {
		denyMu.Lock()
		defer denyMu.Unlock()
		if denyTerminate && target.APIName == "/temporal.api.workflowservice.v1.WorkflowService/TerminateWorkflowExecution" {
			return authorization.Result{Decision: authorization.DecisionDeny}, nil
		}
		return authorization.Result{Decision: authorization.DecisionAllow}, nil
	})
	auditAuthorizer := authorization.NewAuditAuthorizer(delegate, recorder)
	env.SetOnAuthorize(auditAuthorizer.Authorize)

	workflowID := "audit-" + uuid.NewString()
	startResp, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
		RequestId:    uuid.NewString(),
		Namespace:    env.Namespace().String(),
		WorkflowId:   workflowID,
		WorkflowType: &commonpb.WorkflowType{Name: "audit-workflow-type"},
		TaskQueue:    &taskqueuepb.TaskQueue{Name: env.Tv().TaskQueue().Name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Input:        &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("sensitive input")}}},
	})
	s.NoError(err)
	terminate := &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace:         env.Namespace().String(),
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: startResp.GetRunId()},
		Reason:            "sensitive reason",
	}

	_, err = env.FrontendClient().TerminateWorkflowExecution(s.Context(), terminate)
	s.ErrorAs(err, new(*serviceerror.PermissionDenied))
	denyMu.Lock()
	denyTerminate = false
	denyMu.Unlock()
	_, err = env.FrontendClient().TerminateWorkflowExecution(s.Context(), terminate)
	s.NoError(err)

	events := recorder.Events()
	s.Len(events, 2)
	for _, event := range events {
		s.Equal("TerminateWorkflowExecution", event.Action)
		s.Equal(authorization.AuditTarget{
			Namespace:  env.Namespace().String(),
			WorkflowID: workflowID,
			RunID:      startResp.GetRunId(),
		}, event.Target)
		s.NotEmpty(event.Origin.ClientIP)
	}
	s.Equal("PERMISSION_DENIED", events[0].Result)
	s.Equal("OK", events[1].Result)
}

type authorizerFunc func(context.Context, *authorization.Claims, *authorization.CallTarget) (authorization.Result, error)

func (f authorizerFunc) Authorize(ctx context.Context, claims *authorization.Claims, target *authorization.CallTarget) (authorization.Result, error) {
	return f(ctx, claims, target)
}
