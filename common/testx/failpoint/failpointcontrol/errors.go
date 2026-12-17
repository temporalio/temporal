package failpointcontrol

import (
	"errors"
	"fmt"
)

var (
	ErrNotFound        = errors.New("unknown failpoint")
	ErrInvalidArgument = errors.New("invalid failpoint argument")
	ErrProcessOwned    = errors.New("failpoint is registered by the process")
	ErrLimit           = errors.New("failpoint control limit reached")
	ErrClosed          = errors.New("failpoint control is shutting down")
)

type controlError struct {
	cause   error
	message string
}

func (e controlError) Error() string { return e.message }
func (e controlError) Unwrap() error { return e.cause }

func errorf(cause error, format string, args ...any) error {
	return controlError{cause: cause, message: fmt.Sprintf(format, args...)}
}
