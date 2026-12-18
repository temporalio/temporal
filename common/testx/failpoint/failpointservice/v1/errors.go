package failpointservicev1

import (
	"context"
	"errors"

	"go.temporal.io/testx/failpoint/failpointcontrol"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const errorDetailPrefix = "testx.failpointservice.v1/"

var controlErrors = [...]struct {
	cause  error
	code   codes.Code
	detail string
}{
	{failpointcontrol.ErrNotFound, codes.NotFound, ""},
	{failpointcontrol.ErrInvalidArgument, codes.InvalidArgument, ""},
	{failpointcontrol.ErrLimit, codes.ResourceExhausted, ""},
	{failpointcontrol.ErrProcessOwned, codes.FailedPrecondition, "PROCESS_OWNED"},
	{failpointcontrol.ErrNotBlocked, codes.FailedPrecondition, "NOT_BLOCKED"},
	{failpointcontrol.ErrRulesOwned, codes.FailedPrecondition, "RULES_OWNED"},
	{failpointcontrol.ErrRulesClosed, codes.Unavailable, "RULES_CLOSED"},
	{failpointcontrol.ErrClosed, codes.Unavailable, "CLOSED"},
	{failpointcontrol.ErrConflict, codes.InvalidArgument, "CONFLICT"},
	{context.Canceled, codes.Canceled, ""},
	{context.DeadlineExceeded, codes.DeadlineExceeded, ""},
}

// ControlStatus maps a controller error to a status. An existing status and the end of
// the context stay as they are.
func ControlStatus(err error) error {
	for _, entry := range controlErrors {
		if errors.Is(err, entry.cause) {
			st := status.New(entry.code, err.Error())
			if entry.detail != "" {
				withDetail, detailErr := st.WithDetails(wrapperspb.String(errorDetailPrefix + entry.detail))
				if detailErr == nil {
					st = withDetail
				}
			}
			return st.Err()
		}
	}
	if st, ok := status.FromError(err); ok {
		return st.Err()
	}
	return status.Error(codes.Internal, err.Error())
}

// ControlError restores the portable error while retaining the gRPC status.
func ControlError(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	var cause error
	details := st.Details()
	for _, entry := range controlErrors {
		if st.Code() != entry.code {
			continue
		}
		if entry.detail == "" {
			cause = entry.cause
			continue
		}
		for _, detail := range details {
			if value, ok := detail.(*wrapperspb.StringValue); ok && value.GetValue() == errorDetailPrefix+entry.detail {
				return controlError{err: err, status: st, cause: entry.cause}
			}
		}
	}
	if cause == nil {
		return err
	}
	return controlError{err: err, status: st, cause: cause}
}

type controlError struct {
	err    error
	status *status.Status
	cause  error
}

func (e controlError) Error() string              { return e.err.Error() }
func (e controlError) GRPCStatus() *status.Status { return e.status }
func (e controlError) Unwrap() error              { return e.cause }
