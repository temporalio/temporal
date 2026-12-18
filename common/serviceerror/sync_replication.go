package serviceerror

import (
	"errors"

	enumspb "go.temporal.io/api/enums/v1"
	errordetailspb "go.temporal.io/api/errordetails/v1"
	"go.temporal.io/api/serviceerror"
	errordetailsspb "go.temporal.io/server/api/errordetails/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Typed sync replication errors (SRV-ERR). Inside the server they are matched by type (errors.As),
// never by message. On the wire they keep the gRPC code and the message prefix of the prototype
// contract ("ReplicationUnavailable:", "ReplicationUnconfirmed:", "ReplicationBusy:") so that clients
// built against the prototype keep working until the public API carries a typed failure detail.

const (
	SyncReplicationUnavailablePrefix = "ReplicationUnavailable:"
	SyncReplicationUnconfirmedPrefix = "ReplicationUnconfirmed:"
	SyncReplicationBusyPrefix        = "ReplicationBusy:"
)

type (
	// SyncReplicationUnavailable: rejected BEFORE commit (passive degraded, OnUnavailable=FAIL).
	SyncReplicationUnavailable struct {
		Message string
		st      *status.Status
	}
	// SyncReplicationUnconfirmed: committed, not confirmed in time; outcome unknown. Never retried
	// inside the server (the caller retries with the same request id).
	SyncReplicationUnconfirmed struct {
		Message string
		st      *status.Status
	}
)

func NewSyncReplicationUnavailable(detail string) error {
	return &SyncReplicationUnavailable{Message: SyncReplicationUnavailablePrefix + " " + detail}
}

func NewSyncReplicationUnconfirmed(detail string) error {
	return &SyncReplicationUnconfirmed{Message: SyncReplicationUnconfirmedPrefix + " " + detail}
}

// NewSyncReplicationBusy: a replicated signal rejected before commit while a workflow task is in flight
// (in-flight policy "reject"); retryable by the caller. It stays the PUBLIC ResourceExhausted type
// (cause BUSY_WORKFLOW, first detail ResourceExhaustedFailure) so every existing busy-workflow retry
// path keeps working; the SyncReplicationBusyFailure detail that follows makes it recognizable by type
// (IsSyncReplicationBusy), across RPCs too.
func NewSyncReplicationBusy(detail string) error {
	st, _ := status.New(codes.ResourceExhausted, SyncReplicationBusyPrefix+" "+detail).WithDetails(
		&errordetailspb.ResourceExhaustedFailure{
			Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
			Scope: enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
		},
		&errordetailsspb.SyncReplicationBusyFailure{},
	)
	return serviceerror.FromStatus(st)
}

// IsSyncReplicationBusy reports whether err is a NewSyncReplicationBusy rejection (by detail, not message).
func IsSyncReplicationBusy(err error) bool {
	var re *serviceerror.ResourceExhausted
	if !errors.As(err, &re) {
		return false
	}
	return hasSyncReplicationBusyDetail(re.Status())
}

func (e *SyncReplicationUnavailable) Error() string { return e.Message }
func (e *SyncReplicationUnconfirmed) Error() string { return e.Message }

func (e *SyncReplicationUnavailable) Status() *status.Status {
	if e.st != nil {
		return e.st
	}
	st, _ := status.New(codes.FailedPrecondition, e.Message).WithDetails(&errordetailsspb.SyncReplicationUnavailableFailure{})
	return st
}

func (e *SyncReplicationUnconfirmed) Status() *status.Status {
	if e.st != nil {
		return e.st
	}
	st, _ := status.New(codes.Unavailable, e.Message).WithDetails(&errordetailsspb.SyncReplicationUnconfirmedFailure{})
	return st
}

func newSyncReplicationUnavailable(st *status.Status) error {
	return &SyncReplicationUnavailable{Message: st.Message(), st: st}
}

func newSyncReplicationUnconfirmed(st *status.Status) error {
	return &SyncReplicationUnconfirmed{Message: st.Message(), st: st}
}

func hasSyncReplicationBusyDetail(st *status.Status) bool {
	for _, d := range st.Details() {
		if _, ok := d.(*errordetailsspb.SyncReplicationBusyFailure); ok {
			return true
		}
	}
	return false
}
