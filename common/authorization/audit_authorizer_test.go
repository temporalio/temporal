package authorization

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/api"
	"google.golang.org/grpc/peer"
)

const workflowServicePrefix = "/temporal.api.workflowservice.v1.WorkflowService/"

type stubAuthorizer struct {
	result Result
	err    error
}

func (s stubAuthorizer) Authorize(context.Context, *Claims, *CallTarget) (Result, error) {
	return s.result, s.err
}

type recordingSink struct {
	events []AuditEvent
}

func (r *recordingSink) Record(event AuditEvent) {
	r.events = append(r.events, event)
}

type testExtensions struct{}

func (testExtensions) AuditAttributes() map[string]string {
	return map[string]string{"objectId": "object-id"}
}

func TestAuditAuthorizerAllowedCall(t *testing.T) {
	ctx := peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("10.1.2.3"), Port: 5555}})
	claims := &Claims{
		Subject:    "alice@example.com",
		AuthType:   "jwt",
		System:     RoleReader,
		Namespaces: map[string]Role{"ns": RoleWriter | RoleAdmin},
		Extensions: testExtensions{},
	}
	target := &CallTarget{
		APIName:   workflowServicePrefix + "TerminateWorkflowExecution",
		Namespace: "ns",
		Request: &workflowservice.TerminateWorkflowExecutionRequest{
			Namespace:         "ns",
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "wf", RunId: "run"},
			Reason:            "secret reason",
			Details:           &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("secret payload")}}},
		},
	}

	sink := &recordingSink{}
	authorizer := NewAuditAuthorizer(stubAuthorizer{result: Result{Decision: DecisionAllow}}, sink)

	result, err := authorizer.Authorize(ctx, claims, target)

	require.NoError(t, err)
	require.Equal(t, DecisionAllow, result.Decision)
	require.Len(t, sink.events, 1)
	event := sink.events[0]
	require.WithinDuration(t, time.Now(), event.Timestamp, time.Minute)
	require.Equal(t, time.UTC, event.Timestamp.Location())
	event.Timestamp = time.Time{}
	require.Equal(t, AuditEvent{
		Action: "TerminateWorkflowExecution",
		Caller: AuditCaller{
			Subject:    "alice@example.com",
			AuthType:   "jwt",
			Attributes: map[string]string{"objectId": "object-id"},
			Roles: AuditRoles{
				System:     []string{"reader"},
				Namespaces: map[string][]string{"ns": {"writer", "admin"}},
			},
		},
		Target: AuditTarget{Namespace: "ns", WorkflowID: "wf", RunID: "run"},
		Origin: AuditOrigin{ClientIP: "10.1.2.3"},
		Result: "OK",
	}, event)
}

func TestAuditAuthorizerDeniedCall(t *testing.T) {
	target := &CallTarget{
		APIName:   workflowServicePrefix + "DeleteSchedule",
		Namespace: "ns",
		Request:   &workflowservice.DeleteScheduleRequest{Namespace: "ns", ScheduleId: "schedule"},
	}

	sink := &recordingSink{}
	authorizer := NewAuditAuthorizer(stubAuthorizer{result: Result{Decision: DecisionDeny}}, sink)

	result, err := authorizer.Authorize(context.Background(), nil, target)

	require.NoError(t, err)
	require.Equal(t, DecisionDeny, result.Decision)
	require.Len(t, sink.events, 1)
	require.Equal(t, "PERMISSION_DENIED", sink.events[0].Result)
	require.Equal(t, AuditTarget{Namespace: "ns", ScheduleID: "schedule"}, sink.events[0].Target)
}

func TestAuditAuthorizerDelegateError(t *testing.T) {
	target := &CallTarget{APIName: workflowServicePrefix + "RegisterNamespace", Namespace: "ns"}
	delegateErr := serviceerror.NewUnavailable("unavailable")

	sink := &recordingSink{}
	authorizer := NewAuditAuthorizer(stubAuthorizer{err: delegateErr}, sink)

	_, err := authorizer.Authorize(context.Background(), nil, target)

	require.ErrorIs(t, err, delegateErr)
	require.Len(t, sink.events, 1)
	require.Equal(t, "UNAVAILABLE", sink.events[0].Result)
}

func TestAuditAuthorizerIgnoresOtherServices(t *testing.T) {
	target := &CallTarget{APIName: api.AdminServicePrefix + "DeleteWorkflowExecution", Namespace: "ns"}
	sink := &recordingSink{}
	authorizer := NewAuditAuthorizer(stubAuthorizer{result: Result{Decision: DecisionAllow}}, sink)

	_, err := authorizer.Authorize(context.Background(), nil, target)

	require.NoError(t, err)
	require.Empty(t, sink.events)
}

func TestAuditAuthorizerIgnoresWorkerCommands(t *testing.T) {
	target := &CallTarget{
		APIName:   workflowServicePrefix + "RequestCancelWorkflowExecution",
		Namespace: "other-ns",
		Request:   &workflowservice.RespondWorkflowTaskCompletedRequest{Namespace: "ns"},
	}
	sink := &recordingSink{}
	authorizer := NewAuditAuthorizer(stubAuthorizer{result: Result{Decision: DecisionDeny}}, sink)

	_, err := authorizer.Authorize(context.Background(), nil, target)

	require.NoError(t, err)
	require.Empty(t, sink.events)
}

func TestAuditAuthorizerIgnoresOtherCalls(t *testing.T) {
	target := &CallTarget{APIName: workflowServicePrefix + "StartWorkflowExecution", Namespace: "ns"}

	sink := &recordingSink{}
	authorizer := NewAuditAuthorizer(stubAuthorizer{err: errors.New("boom")}, sink)

	_, err := authorizer.Authorize(context.Background(), nil, target)

	require.ErrorContains(t, err, "boom")
	require.Empty(t, sink.events)
}
