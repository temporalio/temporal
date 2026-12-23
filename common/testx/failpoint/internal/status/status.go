// Package status encodes and decodes failpoint control errors over gRPC.
package status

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
	{failpointcontrol.ErrNotFound, codes.NotFound, "NOT_FOUND"},
	{failpointcontrol.ErrInvalidArgument, codes.InvalidArgument, "INVALID_ARGUMENT"},
	{failpointcontrol.ErrLimit, codes.ResourceExhausted, "LIMIT"},
	{failpointcontrol.ErrLimit, codes.ResourceExhausted, "LISTING_LIMIT"},
	{failpointcontrol.ErrProcessOwned, codes.FailedPrecondition, "PROCESS_OWNED"},
	{failpointcontrol.ErrNotBlocked, codes.FailedPrecondition, "NOT_BLOCKED"},
	{failpointcontrol.ErrRulesOwned, codes.FailedPrecondition, "RULES_OWNED"},
	{failpointcontrol.ErrRulesClosed, codes.Unavailable, "RULES_CLOSED"},
	{failpointcontrol.ErrClosed, codes.Unavailable, "CLOSED"},
	{failpointcontrol.ErrConflict, codes.InvalidArgument, "CONFLICT"},
	{context.Canceled, codes.Canceled, "CANCELED"},
	{context.DeadlineExceeded, codes.DeadlineExceeded, "DEADLINE_EXCEEDED"},
}

// Encode maps controller errors to marked statuses and preserves existing gRPC statuses.
func Encode(err error) error {
	if err == nil {
		return nil
	}
	for _, entry := range controlErrors {
		if errors.Is(err, entry.cause) {
			return marked(entry.code, entry.detail, err.Error())
		}
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Internal, err.Error())
}

// InvalidArgument marks errors raised while validating wire fields.
func InvalidArgument(message string) error {
	return marked(codes.InvalidArgument, "INVALID_ARGUMENT", message)
}

// Limit marks errors raised when admitting work.
func Limit(message string) error {
	return marked(codes.ResourceExhausted, "LIMIT", message)
}

// ListingLimit marks a key whose listing exceeds the serialized page limit.
func ListingLimit(message string) error {
	return marked(codes.ResourceExhausted, "LISTING_LIMIT", message)
}

func marked(code codes.Code, detail, message string) error {
	st := status.New(code, message)
	withDetail, err := st.WithDetails(wrapperspb.String(errorDetailPrefix + detail))
	if err != nil {
		return st.Err()
	}
	return withDetail.Err()
}

// Decode restores a marked portable error while retaining the gRPC status.
func Decode(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	for _, detail := range st.Details() {
		value, ok := detail.(*wrapperspb.StringValue)
		if !ok {
			continue
		}
		for _, entry := range controlErrors {
			if st.Code() == entry.code && value.GetValue() == errorDetailPrefix+entry.detail {
				return controlError{err: err, status: st, cause: entry.cause}
			}
		}
	}
	return err
}

type controlError struct {
	err    error
	status *status.Status
	cause  error
}

func (e controlError) Error() string              { return e.err.Error() }
func (e controlError) GRPCStatus() *status.Status { return e.status }
func (e controlError) Unwrap() error              { return e.cause }
