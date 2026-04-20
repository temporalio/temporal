package gocql

import (
	"context"
	"errors"
	"fmt"
	"strings"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

func ConvertError(
	operation string,
	err error,
) error {
	if err == nil {
		return nil
	}

	// The caller canceled the request. Keep context.Canceled in the error chain so callers can
	// tell it apart from a real store failure (same as the SQL store, see #12083).
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("operation %v encountered %w", operation, err)
	}

	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, gocql.ErrTimeoutNoResponse) || errors.Is(err, gocql.ErrConnectionClosed) {
		return &persistence.TimeoutError{Msg: fmt.Sprintf("operation %v encountered %v", operation, err.Error())}
	}
	if errors.Is(err, gocql.ErrNotFound) {
		return serviceerror.NewNotFoundf("operation %v encountered %v", operation, err.Error())
	}

	if cqlTimeoutErr, ok := errors.AsType[*gocql.RequestErrWriteTimeout](err); ok {
		return &persistence.TimeoutError{Msg: fmt.Sprintf("operation %v encountered %v", operation, cqlTimeoutErr.Error())}
	}

	if cqlRequestErr, ok := errors.AsType[gocql.RequestError](err); ok {
		if cqlRequestErr.Code() == gocql.ErrCodeOverloaded {
			return &serviceerror.ResourceExhausted{
				Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
				Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
				Message: fmt.Sprintf("operation %v encountered %v", operation, cqlRequestErr.Error()),
			}
		}

		if cqlRequestErr.Code() == gocql.ErrCodeInvalid {
			// NB: See https://cassandra.apache.org/_/blog/Apache-Cassandra-4.1-Features-Guardrails-Framework.html
			if strings.Contains(strings.ToLower(cqlRequestErr.Message()), "disk usage exceeds failure threshold") {
				return &serviceerror.ResourceExhausted{
					Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_PERSISTENCE_STORAGE_LIMIT,
					Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
					Message: fmt.Sprintf("operation %v encountered %v", operation, cqlRequestErr.Error()),
				}
			}

			return serviceerror.NewUnavailablef("operation %v encountered %v", operation, cqlRequestErr.Error())
		}
	}

	if e, ok := errors.AsType[*serviceerror.ResourceExhausted](err); ok {
		return e
	}

	return serviceerror.NewUnavailablef("operation %v encountered %v", operation, err.Error())
}

func IsNotFoundError(err error) bool {
	return errors.Is(err, gocql.ErrNotFound)
}
