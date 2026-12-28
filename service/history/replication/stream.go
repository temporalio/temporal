package replication

import (
	"context"
	"errors"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/channel"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/service/history/configs"
)

type (
	Stream          BiDirectionStream[*adminservice.StreamWorkflowReplicationMessagesRequest, *adminservice.StreamWorkflowReplicationMessagesResponse]
	ClusterShardKey struct {
		ClusterID int32
		ShardID   int32
	}
	ClusterShardKeyPair struct {
		Client ClusterShardKey
		Server ClusterShardKey
	}
)

func ClusterIDToClusterNameShardCount(
	allClusterInfo map[string]cluster.ClusterInformation,
	clusterID int32,
) (string, int32, error) {
	for clusterName, clusterInfo := range allClusterInfo {
		if int32(clusterInfo.InitialFailoverVersion) == clusterID {
			return clusterName, clusterInfo.ShardCount, nil
		}
	}
	return "", 0, serviceerror.NewInternalf("unknown cluster ID: %v", clusterID)
}

func WrapEventLoop(
	ctx context.Context,
	originalEventLoop func() error,
	streamStopper func(),
	logger log.Logger,
	metricsHandler metrics.Handler,
	fromClusterKey ClusterShardKey,
	toClusterKey ClusterShardKey,
	dc *configs.Config,
) {
	defer streamStopper()

	streamRetryPolicy := backoff.NewExponentialRetryPolicy(500 * time.Millisecond).
		WithMaximumAttempts(dc.ReplicationStreamEventLoopRetryMaxAttempts()).
		WithMaximumInterval(time.Second * 2)
	ops := func() error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := originalEventLoop()

		if err != nil {
			if streamError, ok := errors.AsType[*StreamError](err); ok {
				metrics.ReplicationStreamError.With(metricsHandler).Record(
					int64(1),
					metrics.ServiceErrorTypeTag(streamError.cause),
					metrics.FromClusterIDTag(fromClusterKey.ClusterID),
					metrics.ToClusterIDTag(toClusterKey.ClusterID),
				)
				logger.Warn("ReplicationStreamError", tag.Error(err))
			} else {
				metrics.ReplicationServiceError.With(metricsHandler).Record(
					int64(1),
					metrics.ServiceErrorTypeTag(err),
					metrics.FromClusterIDTag(fromClusterKey.ClusterID),
					metrics.ToClusterIDTag(toClusterKey.ClusterID),
				)
				logger.Error("ReplicationServiceError", tag.Error(err))
			}
			return err
		}
		// shutdown case
		return nil
	}
	_ = backoff.ThrottleRetry(ops, streamRetryPolicy, isRetryableError)
}

// livenessMonitor stops the stream when no signal arrives within timeoutFn x timeoutMultiplier.
// This check starts at the first signal. Before the first signal, the monitor stops the stream
// after firstSignalTimeoutFn, which it reads once at start. A non-positive value disables that
// timeout.
func livenessMonitor(
	signalChan <-chan struct{},
	firstSignalTimeoutFn dynamicconfig.DurationPropertyFn,
	timeoutFn dynamicconfig.DurationPropertyFn,
	timeoutMultiplier dynamicconfig.IntPropertyFn,
	shutdownChan channel.ShutdownOnce,
	stopStream func(),
	logger log.Logger,
) {
	if !waitForFirstSignal(signalChan, firstSignalTimeoutFn(), shutdownChan, stopStream, logger) {
		return
	}

	heartbeatTimeout := time.NewTimer(timeoutFn() * time.Duration(timeoutMultiplier()))
	defer heartbeatTimeout.Stop()

	for !shutdownChan.IsShutdown() {
		select {
		case <-shutdownChan.Channel():
			return
		case <-heartbeatTimeout.C:
			select {
			case <-signalChan:
				if !heartbeatTimeout.Stop() {
					select {
					case <-heartbeatTimeout.C:
					default:
					}
				}
				heartbeatTimeout.Reset(timeoutFn() * time.Duration(timeoutMultiplier()))
				continue
			default:
				logger.Warn("No liveness signal received. Stop the replication stream.")
				stopStream()
				return
			}
		}
	}
}

// waitForFirstSignal blocks until the first signal arrives and returns true. It returns false
// if the stream shuts down first. It also returns false if firstSignalTimeout is positive and
// elapses first, and then it stops the stream. This bounds a stream whose data never reaches the
// receiver, for example because a proxy holds it behind stalled HTTP/2 flow control.
func waitForFirstSignal(
	signalChan <-chan struct{},
	firstSignalTimeout time.Duration,
	shutdownChan channel.ShutdownOnce,
	stopStream func(),
	logger log.Logger,
) bool {
	var timeoutC <-chan time.Time
	if firstSignalTimeout > 0 {
		timer := time.NewTimer(firstSignalTimeout)
		defer timer.Stop()
		timeoutC = timer.C
	}

	select {
	case <-shutdownChan.Channel():
		return false
	case <-signalChan:
		return true
	case <-timeoutC:
		select {
		case <-signalChan:
			return true
		default:
		}
		logger.Warn("No message received on the replication stream before the first message timeout. Stop the replication stream.",
			tag.NewDurationTag("first-message-timeout", firstSignalTimeout))
		stopStream()
		return false
	}
}

// maxLifetimeMonitor bounds the lifetime of a replication stream. When maxLifetime (jittered)
// elapses, it stops the stream. The stream receiver monitor then reopens a fresh stream, which
// can land on a different (non-draining) connection. This lets proxies such as Envoy gracefully
// drain connections that would otherwise be pinned open forever by endless replication streams.
// A non-positive maxLifetime disables the monitor. The jitter (mirroring gRPC's MaxConnectionAge
// +/-10% jitter) staggers recycling so streams sharing a connection do not all recycle at once,
// which is what lets a GOAWAY'd connection monotonically drain. maxLifetimeFn/jitterFn are read
// once when the stream starts; changed values take effect the next time the stream is (re)created.
func maxLifetimeMonitor(
	maxLifetimeFn dynamicconfig.DurationPropertyFn,
	jitterFn dynamicconfig.FloatPropertyFn,
	shutdownChan channel.ShutdownOnce,
	stopStream func(),
	logger log.Logger,
) {
	// Guard against a panic in this goroutine taking down the whole process.
	var panicErr error
	defer log.CapturePanic(logger, &panicErr)

	maxLifetime := maxLifetimeFn()
	if maxLifetime <= 0 {
		return
	}

	// backoff.Jitter clamps the (dynamic) coefficient into [0, 1] internally.
	timer := time.NewTimer(backoff.Jitter(maxLifetime, jitterFn()))
	defer timer.Stop()

	select {
	case <-shutdownChan.Channel():
		return
	case <-timer.C:
		logger.Info("Replication stream reached max lifetime, recycling stream.")
		stopStream()
	}
}

func isRetryableError(err error) bool {
	var streamError *StreamError
	var shardOwnershipLostError *persistence.ShardOwnershipLostError
	var shardOwnershipLost *serviceerrors.ShardOwnershipLost
	switch {
	case errors.As(err, &shardOwnershipLostError):
		return false
	case errors.As(err, &shardOwnershipLost):
		return false
	case errors.As(err, &streamError):
		return false
	case errors.Is(err, context.Canceled):
		return false
	default:
		return true
	}
}
