package control

import "fmt"

type controlError struct {
	cause   error
	message string
}

func (e controlError) Error() string { return e.message }
func (e controlError) Unwrap() error { return e.cause }

func errorf(cause error, format string, args ...any) error {
	return controlError{cause: cause, message: fmt.Sprintf(format, args...)}
}

// DiagnosticKey bounds the length of a key shown in an error message.
func DiagnosticKey(key string) string {
	const maxDiagnosticKeyBytes = 128
	if len(key) > maxDiagnosticKeyBytes {
		return key[:maxDiagnosticKeyBytes] + "…"
	}
	return key
}
