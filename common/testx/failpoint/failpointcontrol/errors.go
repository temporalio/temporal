package failpointcontrol

import "errors"

var (
	ErrNotFound        = errors.New("unknown failpoint")
	ErrInvalidArgument = errors.New("invalid failpoint argument")
	ErrProcessOwned    = errors.New("failpoint is registered by the process")
	ErrLimit           = errors.New("failpoint control limit reached")
	ErrClosed          = errors.New("failpoint control is shutting down")
)
