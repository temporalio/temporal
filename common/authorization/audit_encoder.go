package authorization

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
)

type (
	// auditEncoder converts an audit event to one line of text.
	auditEncoder func(AuditEvent) (string, error)

	// loggerAuditSink writes encoded audit events to the server logger.
	loggerAuditSink struct {
		logger log.Logger
		encode auditEncoder
	}
)

var _ AuditSink = (*loggerAuditSink)(nil)

// newLoggerAuditSink returns a sink that logs events in the given format, either "json" or "logfmt".
// An empty format means "json".
func newLoggerAuditSink(logger log.Logger, format string) (AuditSink, error) {
	var encode auditEncoder
	switch strings.ToLower(format) {
	case "", "json":
		encode = encodeAuditEventJSON
	case "logfmt":
		encode = encodeAuditEventLogfmt
	default:
		return nil, fmt.Errorf("unknown audit format: %s", format)
	}
	return &loggerAuditSink{logger: logger, encode: encode}, nil
}

func (s *loggerAuditSink) Record(event AuditEvent) {
	line, err := s.encode(event)
	if err != nil {
		s.logger.Error("Failed to encode audit event.", tag.Error(err))
		return
	}
	s.logger.Info("Audit event.", tag.NewStringTag("audit", line))
}

func encodeAuditEventJSON(event AuditEvent) (string, error) {
	encoded, err := json.Marshal(event)
	return string(encoded), err
}

func encodeAuditEventLogfmt(event AuditEvent) (string, error) {
	fields := [][2]string{
		{"timestamp", event.Timestamp.Format("2006-01-02T15:04:05.000Z07:00")},
		{"action", event.Action},
		{"result", event.Result},
		{"subject", event.Caller.Subject},
		{"auth_type", event.Caller.AuthType},
		{"system_roles", strings.Join(event.Caller.Roles.System, ",")},
		{"namespace", event.Target.Namespace},
		{"workflow_id", event.Target.WorkflowID},
		{"run_id", event.Target.RunID},
		{"schedule_id", event.Target.ScheduleID},
		{"client_ip", event.Origin.ClientIP},
		{"certificate_sans", strings.Join(event.Origin.CertificateSANs, ",")},
	}
	for _, ns := range slices.Sorted(maps.Keys(event.Caller.Roles.Namespaces)) {
		fields = append(fields, [2]string{"namespace_roles." + ns, strings.Join(event.Caller.Roles.Namespaces[ns], ",")})
	}
	for _, key := range slices.Sorted(maps.Keys(event.Caller.Attributes)) {
		fields = append(fields, [2]string{"caller." + key, event.Caller.Attributes[key]})
	}

	var line strings.Builder
	for _, field := range fields {
		if field[1] == "" {
			continue
		}
		if line.Len() > 0 {
			line.WriteByte(' ')
		}
		line.WriteString(field[0] + "=" + strconv.Quote(field[1]))
	}
	return line.String(), nil
}
