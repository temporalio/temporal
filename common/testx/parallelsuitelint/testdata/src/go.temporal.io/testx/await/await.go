// Package await stands in for the await package so fixtures can call it.
package await

import (
	"context"
	"sync"
	"testing"
	"time"
)

type T struct{}

type Option func(*config)

type config struct{}

func Timeout(time.Duration) Option                             { return nil }
func PollFixed(time.Duration) Option                           { return nil }
func Messagef(string, ...any) Option                           { return nil }
func Require(context.Context, testing.TB, func(*T), ...Option) {}
func RequireTrue(testing.TB, func() bool, ...Option)           {}
func Rcv[V any](testing.TB, <-chan V) V                        { var zero V; return zero }
func Snd[V any](testing.TB, chan<- V, V)                       {}
func WaitGroup(testing.TB, *sync.WaitGroup)                    {}
