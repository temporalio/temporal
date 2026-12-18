package failpointcontrol

import (
	"context"
	"maps"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/internal/options"
)

// Control operates on the declared failpoints of a process by name.
// Cancellation after an injection commits leaves it active until it exhausts its fires or is removed.
//
// After the underlying control closes, List, Remove, and RemoveAll remain available.
// Fresh injections return ErrClosed, WaitBlocked and fresh UnblockOne calls return ErrNotBlocked,
// and valid rule writes return ErrRulesClosed.
type Control interface {
	Return(ctx context.Context, key string, err error, opts ...Option) error
	Block(ctx context.Context, key string, opts ...Option) error
	WaitBlocked(ctx context.Context, key string, opts ...Option) error
	// UnblockOne releases exactly one execution, the longest-waiting one at the exact key and scope.
	// The execution proceeds with err. A nil err lets it proceed normally. ErrorName selects a declared
	// error as in Return. UnblockOne returns ErrNotBlocked when no execution is currently held.
	UnblockOne(ctx context.Context, key string, err error, opts ...Option) error
	Panic(ctx context.Context, key, message string, opts ...Option) error
	Pause(ctx context.Context, key string, duration time.Duration, opts ...Option) error
	EnableSwitch(ctx context.Context, key string, opts ...Option) error
	// Remove removes the registration at the exact key and scope and releases all executions it holds.
	Remove(ctx context.Context, key string, opts ...Option) error
	// RemoveAll removes all registrations installed through Control and releases all executions they hold.
	RemoveAll(ctx context.Context) error
	List(ctx context.Context) ([]KeyState, error)
	ApplyRules(ctx context.Context, set RuleSetSpec) error
}

// ErrorName selects an error from the process's declared-error catalog when passed to Return or UnblockOne.
type ErrorName string

func (e ErrorName) Error() string { return string(e) }

// RuleSetSpec is the data form of a failpoint rule set.
type RuleSetSpec = failpoint.RuleSetSpec

// Option configures a by-name operation.
type Option = options.Option

// WithScope selects the exact scope for the operation. An empty scope matches any
// execution for injections and selects only the unscoped registration for Remove,
// WaitBlocked, and UnblockOne.
func WithScope(scope map[string]string) Option {
	snapshot := maps.Clone(scope)
	return func(s *options.Settings) { s.Scope = snapshot }
}

// Once makes an injection fire on the first matching execution. Return, Block, Panic,
// Pause, and EnableSwitch accept it.
func Once() Option {
	return func(s *options.Settings) { s.Once = true }
}

// WithRequestID gives Return, Block, UnblockOne, Panic, Pause, and EnableSwitch an ID of up to
// 128 bytes. The controller remembers the last 1024 successful IDs across local and
// gRPC calls. An identical retry succeeds without re-arming the injection or releasing another
// execution. Reusing a remembered ID for a different operation returns ErrConflict. Pass the same ID to
// retry a call whose outcome you did not see. With an empty ID, local calls always run
// and the gRPC client generates a new ID for each call to cover transport retries.
func WithRequestID(id string) Option {
	return func(s *options.Settings) { s.RequestID = id }
}
