package parallelsuite

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/await"
)

type Suite[T any] struct{ *require.Assertions }

// Sequential marks a suite method that runs without t.Parallel().
type Sequential struct{}

func Run[T any](*testing.T, T, ...any)                 {}
func RunLegacySequential[T any](*testing.T, T, ...any) {}

func (*Suite[T]) Run(string, func(T)) bool               { return true }
func (*Suite[T]) RunSequential(string, func(T)) bool     { return true }
func (*Suite[T]) Synctest(func(T))                       {}
func (*Suite[T]) Go(func(T))                             {}
func (*Suite[T]) T() *testing.T                          { return nil }
func (*Suite[T]) TB() testing.TB                         { return nil }
func (*Suite[T]) Context() context.Context               { return nil }
func (*Suite[T]) Require() *require.Assertions           { return nil }
func (*Suite[T]) AssertionT() require.TestingT           { return nil }
func (*Suite[T]) Assert() *require.Assertions            { return nil }
func (*Suite[T]) SetT(*testing.T)                        {}
func (*Suite[T]) SetS(any)                               {}
func (*Suite[T]) Await(func(T), ...await.Option)         {}
func (*Suite[T]) AwaitTrue(func() bool, ...await.Option) {}
func (*Suite[T]) Rcv[V any](<-chan V) V                  { var zero V; return zero }
func (*Suite[T]) Snd[V any](chan<- V, V)                 {}
func (*Suite[T]) TryRcv[V any](<-chan V) (V, bool)       { var zero V; return zero, false }
func (*Suite[T]) TrySnd[V any](chan<- V, V) bool         { return false }
func (*Suite[T]) Done() <-chan struct{}                  { return nil }

type Scope interface {
	Context() context.Context
	TB() testing.TB
	Require() *require.Assertions
	AssertionT() require.TestingT
}
