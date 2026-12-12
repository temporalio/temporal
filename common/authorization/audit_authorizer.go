package authorization

import (
	"context"
	"net"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/api"
	"google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
)

type (
	// AuditSink receives the audit events of an audit authorizer.
	AuditSink interface {
		Record(event AuditEvent)
	}

	// AuditAttributesProvider can be implemented by Claims.Extensions to add identity attributes
	// of the caller, such as a directory object ID, to audit events.
	AuditAttributesProvider interface {
		AuditAttributes() map[string]string
	}

	// AuditEvent describes one call to a privileged API.
	AuditEvent struct {
		Timestamp time.Time   `json:"timestamp"`
		Action    string      `json:"action"`
		Caller    AuditCaller `json:"caller"`
		Target    AuditTarget `json:"target"`
		Origin    AuditOrigin `json:"origin"`
		// Result is the name of the gRPC code of the authorization decision.
		Result string `json:"result"`
	}

	AuditCaller struct {
		Subject    string            `json:"subject,omitempty"`
		AuthType   string            `json:"authType,omitempty"`
		Attributes map[string]string `json:"attributes,omitempty"`
		Roles      AuditRoles        `json:"roles"`
	}

	AuditRoles struct {
		System     []string            `json:"system,omitempty"`
		Namespaces map[string][]string `json:"namespaces,omitempty"`
	}

	AuditTarget struct {
		Namespace  string `json:"namespace,omitempty"`
		WorkflowID string `json:"workflowId,omitempty"`
		RunID      string `json:"runId,omitempty"`
		ScheduleID string `json:"scheduleId,omitempty"`
	}

	AuditOrigin struct {
		ClientIP        string   `json:"clientIp,omitempty"`
		CertificateSANs []string `json:"certificateSans,omitempty"`
	}

	// auditAuthorizer delegates every decision to another Authorizer and records an audit event
	// for privileged APIs. The event result is the gRPC code of the authorization decision,
	// not of the API handler that runs afterwards.
	auditAuthorizer struct {
		delegate Authorizer
		sink     AuditSink
	}

	hasWorkflowExecution interface {
		GetWorkflowExecution() *commonpb.WorkflowExecution
	}

	hasScheduleID interface {
		GetScheduleId() string
	}
)

var _ Authorizer = (*auditAuthorizer)(nil)

// auditedMethods are the privileged WorkflowService methods that produce an audit event.
var auditedMethods = map[string]struct{}{
	"RegisterNamespace":              {},
	"UpdateNamespace":                {},
	"DeprecateNamespace":             {},
	"TerminateWorkflowExecution":     {},
	"ResetWorkflowExecution":         {},
	"RequestCancelWorkflowExecution": {},
	"DeleteWorkflowExecution":        {},
	"CreateSchedule":                 {},
	"UpdateSchedule":                 {},
	"DeleteSchedule":                 {},
	"PatchSchedule":                  {},
}

// NewAuditAuthorizer creates an Authorizer that wraps delegate and records an audit event in sink
// for each allowed or denied call to a privileged API.
func NewAuditAuthorizer(delegate Authorizer, sink AuditSink) Authorizer {
	return &auditAuthorizer{delegate: delegate, sink: sink}
}

func (a *auditAuthorizer) Authorize(ctx context.Context, claims *Claims, target *CallTarget) (Result, error) {
	result, err := a.delegate.Authorize(ctx, claims, target)

	if action, ok := auditedAction(target); ok {
		a.sink.Record(AuditEvent{
			Timestamp: time.Now().UTC(),
			Action:    action,
			Caller:    newAuditCaller(claims),
			Target:    newAuditTarget(target),
			Origin:    newAuditOrigin(ctx),
			Result:    code.Code(authorizeCode(result, err)).String(),
		})
	}
	return result, err
}

// auditedAction returns the audited method name of the call target, if it has one.
// Commands in a workflow task response are authorized against the target namespace with the API
// name of the matching request, but they are worker commands and not calls to that API.
func auditedAction(target *CallTarget) (string, bool) {
	if !strings.HasPrefix(target.APIName, api.WorkflowServicePrefix) {
		return "", false
	}
	if _, ok := target.Request.(*workflowservice.RespondWorkflowTaskCompletedRequest); ok {
		return "", false
	}
	action := api.MethodName(target.APIName)
	_, ok := auditedMethods[action]
	return action, ok
}

func authorizeCode(result Result, err error) codes.Code {
	switch {
	case err != nil:
		return serviceerror.ToStatus(err).Code()
	case result.Decision != DecisionAllow:
		return codes.PermissionDenied
	default:
		return codes.OK
	}
}

func newAuditCaller(claims *Claims) AuditCaller {
	if claims == nil {
		return AuditCaller{}
	}
	roles := AuditRoles{System: roleNames(claims.System)}
	if len(claims.Namespaces) > 0 {
		roles.Namespaces = make(map[string][]string, len(claims.Namespaces))
		for ns, role := range claims.Namespaces {
			roles.Namespaces[ns] = roleNames(role)
		}
	}
	caller := AuditCaller{Subject: claims.Subject, AuthType: claims.AuthType, Roles: roles}
	if provider, ok := claims.Extensions.(AuditAttributesProvider); ok {
		caller.Attributes = provider.AuditAttributes()
	}
	return caller
}

// newAuditTarget copies only identifiers from the request, never its payloads.
func newAuditTarget(target *CallTarget) AuditTarget {
	t := AuditTarget{Namespace: target.Namespace}
	if req, ok := target.Request.(hasWorkflowExecution); ok {
		t.WorkflowID = req.GetWorkflowExecution().GetWorkflowId()
		t.RunID = req.GetWorkflowExecution().GetRunId()
	}
	if req, ok := target.Request.(hasScheduleID); ok {
		t.ScheduleID = req.GetScheduleId()
	}
	return t
}

func newAuditOrigin(ctx context.Context) AuditOrigin {
	var origin AuditOrigin
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		origin.ClientIP = p.Addr.String()
		if host, _, err := net.SplitHostPort(origin.ClientIP); err == nil {
			origin.ClientIP = host
		}
	}
	if cert := PeerCert(TLSInfoFromContext(ctx)); cert != nil {
		origin.CertificateSANs = append(origin.CertificateSANs, cert.DNSNames...)
		origin.CertificateSANs = append(origin.CertificateSANs, cert.EmailAddresses...)
		for _, ip := range cert.IPAddresses {
			origin.CertificateSANs = append(origin.CertificateSANs, ip.String())
		}
		for _, uri := range cert.URIs {
			origin.CertificateSANs = append(origin.CertificateSANs, uri.String())
		}
	}
	return origin
}

func roleNames(role Role) []string {
	var names []string
	for _, r := range []struct {
		role Role
		name string
	}{
		{RoleWorker, "worker"},
		{RoleReader, "reader"},
		{RoleWriter, "writer"},
		{RoleAdmin, "admin"},
	} {
		if role&r.role != 0 {
			names = append(names, r.name)
		}
	}
	return names
}
