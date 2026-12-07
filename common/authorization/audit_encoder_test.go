package authorization

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/log"
)

var testAuditEvent = AuditEvent{
	Timestamp: time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC),
	Action:    "TerminateWorkflowExecution",
	Caller: AuditCaller{
		Subject:    "alice",
		AuthType:   "jwt",
		Attributes: map[string]string{"objectId": "object-id"},
		Roles: AuditRoles{
			System:     []string{"reader"},
			Namespaces: map[string][]string{"ns": {"writer", "admin"}},
		},
	},
	Target: AuditTarget{Namespace: "ns", WorkflowID: "wf", RunID: "run"},
	Origin: AuditOrigin{ClientIP: "10.1.2.3", CertificateSANs: []string{"client.example.com"}},
	Result: "PERMISSION_DENIED",
}

func TestAuditEncoderJSON(t *testing.T) {
	line, err := encodeAuditEventJSON(testAuditEvent)

	require.NoError(t, err)
	var decoded AuditEvent
	require.NoError(t, json.Unmarshal([]byte(line), &decoded))
	require.Equal(t, testAuditEvent, decoded)
}

func TestAuditEncoderLogfmt(t *testing.T) {
	line, err := encodeAuditEventLogfmt(testAuditEvent)

	require.NoError(t, err)
	require.Equal(t, `timestamp="2026-12-07T10:00:00.000Z" action="TerminateWorkflowExecution" `+
		`result="PERMISSION_DENIED" subject="alice" auth_type="jwt" system_roles="reader" namespace="ns" `+
		`workflow_id="wf" run_id="run" client_ip="10.1.2.3" certificate_sans="client.example.com" `+
		`namespace_roles.ns="writer,admin" caller.objectId="object-id"`, line)
}

func TestNewLoggerAuditSinkFormats(t *testing.T) {
	for _, format := range []string{"", "json", "JSON", "logfmt"} {
		_, err := newLoggerAuditSink(log.NewNoopLogger(), format)
		require.NoError(t, err, format)
	}

	_, err := newLoggerAuditSink(log.NewNoopLogger(), "xml")

	require.ErrorContains(t, err, "unknown audit format: xml")
}
