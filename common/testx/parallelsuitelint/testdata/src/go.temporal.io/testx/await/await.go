// Package await stands in for the await package so fixtures can call it.
package await

import (
	"context"
	"sync"
	"testing"
	"time"
)

type T struct{}

func Require(context.Context, testing.TB, func(*T), time.Duration, time.Duration)                  {}
func Requiref(context.Context, testing.TB, func(*T), time.Duration, time.Duration, string, ...any) {}
func RequireTrue(testing.TB, func() bool, time.Duration, time.Duration)                            {}
func RequireTruef(testing.TB, func() bool, time.Duration, time.Duration, string, ...any)           {}
func Rcv[V any](testing.TB, <-chan V) V                                                            { var zero V; return zero }
func Snd[V any](testing.TB, chan<- V, V)                                                           {}
func WaitGroup(testing.TB, *sync.WaitGroup)                                                        {}
