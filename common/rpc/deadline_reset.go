package rpc

import (
	"sync"
	"sync/atomic"
	"time"
	_ "unsafe" // Required for go:linkname.

	"go.temporal.io/server/common/dynamicconfig"
)

// grpcTimer matches grpc/internal.Timer.
type grpcTimer interface{ Stop() bool }

// grpcTimeAfterFunc arms grpc-go's server deadline reset, which drops the handler's status.
//
//go:linkname grpcTimeAfterFunc google.golang.org/grpc/internal.TimeAfterFunc
var grpcTimeAfterFunc func(time.Duration, func()) grpcTimer

// Cached because it is read per stream under grpc-go's connection lock.
var serverDeadlineResetDelay atomic.Int64

func init() {
	grpcTimeAfterFunc = func(d time.Duration, f func()) grpcTimer {
		return time.AfterFunc(d+time.Duration(serverDeadlineResetDelay.Load()), f)
	}
}

// SubscribeServerDeadlineResetDelay delays grpc-go's deadline reset by the setting's value, so
// handlers that return within the delay send their own status.
func SubscribeServerDeadlineResetDelay(subscribe dynamicconfig.TypedSubscribable[time.Duration]) (cancel func()) {
	var mu sync.Mutex
	updated := false
	initial, cancel := subscribe(func(delay time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		updated = true
		setServerDeadlineResetDelay(delay)
	})
	mu.Lock()
	defer mu.Unlock()
	// An update that already arrived is newer than initial.
	if !updated {
		setServerDeadlineResetDelay(initial)
	}
	return cancel
}

func setServerDeadlineResetDelay(delay time.Duration) {
	serverDeadlineResetDelay.Store(int64(max(0, delay)))
}
