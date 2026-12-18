package failpointcontrol

import (
	"context"
	"maps"
	"time"

	"go.temporal.io/testx/failpoint"
)

// Control operates on the declared failpoints of a process by name.
type Control interface {
	Return(ctx context.Context, key string, err error, opts ...Option) error
	Block(ctx context.Context, key string, opts ...Option) error
	WaitForBlock(ctx context.Context, key string, opts ...Option) error
	Panic(ctx context.Context, key, message string, opts ...Option) error
	Pause(ctx context.Context, key string, duration time.Duration, opts ...Option) error
	EnableSwitch(ctx context.Context, key string, opts ...Option) error
	Disable(ctx context.Context, key string, opts ...Option) error
	DisableAll(ctx context.Context) error
	List(ctx context.Context) ([]KeyState, error)
	ApplyRules(ctx context.Context, set RuleSetSpec) error
}

// ErrorName selects an error from the process's declared-error catalog when passed to Return.
type ErrorName string

func (e ErrorName) Error() string { return string(e) }

// RuleSetSpec is the data form of a failpoint rule set.
type RuleSetSpec = failpoint.RuleSetSpec

// Settings holds the options for a by-name operation.
type Settings struct {
	Scope     map[string]string // Treat as read-only.
	Once      bool
	RequestID string
}

// Option configures a by-name operation.
type Option func(*Settings)

// ResolveOptions applies the options in order and returns the resulting settings.
func ResolveOptions(opts ...Option) Settings {
	var settings Settings
	for _, opt := range opts {
		opt(&settings)
	}
	return settings
}

// WithScope selects the exact scope for the operation. An empty scope means any execution.
func WithScope(scope map[string]string) Option {
	snapshot := maps.Clone(scope)
	return func(s *Settings) { s.Scope = snapshot }
}

// Once makes an injection fire on the first matching execution.
func Once() Option {
	return func(s *Settings) { s.Once = true }
}

// WithRequestID sets the ID that makes an injection safe to retry. The service replays a successful result
// for the same injection and rejects reuse for a different one. Pass the same ID to retry a call whose
// outcome you did not see. Without it, each call gets a new ID, which covers the retries that the gRPC
// transport makes of the same request.
func WithRequestID(id string) Option {
	return func(s *Settings) { s.RequestID = id }
}
