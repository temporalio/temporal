package frontend

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	versionpb "go.temporal.io/api/version/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/versioninfo"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestIsUpdateNeeded(t *testing.T) {
	tests := []struct {
		name     string
		metadata *persistence.GetClusterMetadataResponse
		want     bool
	}{
		{
			name: "nil VersionInfo returns true",
			metadata: &persistence.GetClusterMetadataResponse{
				ClusterMetadata: &persistencespb.ClusterMetadata{
					VersionInfo: nil,
				},
			},
			want: true,
		},
		{
			name: "nil Current returns true",
			metadata: &persistence.GetClusterMetadataResponse{
				ClusterMetadata: &persistencespb.ClusterMetadata{
					VersionInfo: &versionpb.VersionInfo{
						Current:        nil,
						LastUpdateTime: timestamppb.New(time.Now()),
					},
				},
			},
			want: true,
		},
		{
			name: "different server version returns true",
			metadata: &persistence.GetClusterMetadataResponse{
				ClusterMetadata: &persistencespb.ClusterMetadata{
					VersionInfo: &versionpb.VersionInfo{
						Current: &versionpb.ReleaseInfo{
							Version: "0.0.0-old-version",
						},
						LastUpdateTime: timestamppb.New(time.Now()),
					},
				},
			},
			want: true,
		},
		{
			name: "same version with recent LastUpdateTime returns false",
			metadata: &persistence.GetClusterMetadataResponse{
				ClusterMetadata: &persistencespb.ClusterMetadata{
					VersionInfo: &versionpb.VersionInfo{
						Current: &versionpb.ReleaseInfo{
							Version: headers.ServerVersion,
						},
						LastUpdateTime: timestamppb.New(time.Now()),
					},
				},
			},
			want: false,
		},
		{
			name: "same version with old LastUpdateTime returns true",
			metadata: &persistence.GetClusterMetadataResponse{
				ClusterMetadata: &persistencespb.ClusterMetadata{
					VersionInfo: &versionpb.VersionInfo{
						Current: &versionpb.ReleaseInfo{
							Version: headers.ServerVersion,
						},
						LastUpdateTime: timestamppb.New(time.Now().Add(-2 * time.Hour)),
					},
				},
			},
			want: true,
		},
		{
			name: "same version with nil LastUpdateTime returns false",
			metadata: &persistence.GetClusterMetadataResponse{
				ClusterMetadata: &persistencespb.ClusterMetadata{
					VersionInfo: &versionpb.VersionInfo{
						Current: &versionpb.ReleaseInfo{
							Version: headers.ServerVersion,
						},
						LastUpdateTime: nil,
					},
				},
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isUpdateNeeded(tt.metadata)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestNextVersionCheckDelay(t *testing.T) {
	errUnavailable := errors.New("bad response code 503")
	errNotFound := fmt.Errorf("%w: bad response code 404", versioninfo.ErrVersionNotFound)

	tests := []struct {
		name          string
		err           error
		retryInterval time.Duration
		wantRetry     time.Duration
	}{
		{name: "first failure", err: errUnavailable, retryInterval: 0, wantRetry: time.Minute},
		{name: "second failure", err: errUnavailable, retryInterval: time.Minute, wantRetry: 2 * time.Minute},
		{name: "third failure", err: errUnavailable, retryInterval: 2 * time.Minute, wantRetry: 4 * time.Minute},
		{name: "capped at the interval", err: errUnavailable, retryInterval: 16 * time.Hour, wantRetry: VersionCheckInterval},
		{name: "stays at the interval", err: errUnavailable, retryInterval: VersionCheckInterval, wantRetry: VersionCheckInterval},
		{name: "success resets", err: nil, retryInterval: 4 * time.Minute, wantRetry: 0},
		{name: "not found resets", err: errNotFound, retryInterval: 4 * time.Minute, wantRetry: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for range 100 {
				next, retry := nextVersionCheckDelay(tt.err, tt.retryInterval)
				require.Equal(t, tt.wantRetry, retry)
				if tt.wantRetry == 0 {
					require.Equal(t, VersionCheckInterval, next)
					continue
				}
				require.GreaterOrEqual(t, next, time.Duration(float64(tt.wantRetry)*0.8))
				require.LessOrEqual(t, next, time.Duration(float64(tt.wantRetry)*1.2))
			}
		})
	}
}

func TestNextVersionCheckDelay_ManyFailures(t *testing.T) {
	var next, retry time.Duration
	for range 12 {
		next, retry = nextVersionCheckDelay(errors.New("unavailable"), retry)
	}
	require.Equal(t, VersionCheckInterval, retry)
	require.LessOrEqual(t, next, time.Duration(float64(VersionCheckInterval)*1.2))
}

type versionCheckLoopHarness struct {
	t          *testing.T
	timeSource *clock.EventTimeSource
	checker    *VersionChecker
	capture    *metricstest.Capture
	done       chan struct{}
	enabled    atomic.Bool

	mu        sync.Mutex
	results   []error
	callTimes []time.Time
	requests  []*versioninfo.VersionCheckRequest
}

// newVersionCheckLoopHarness returns a checker whose VIS calls return the given results in order;
// a nil result is a valid answer for the current server version.
func newVersionCheckLoopHarness(t *testing.T, metadata func() *persistence.GetClusterMetadataResponse, saved func() bool, results ...error) *versionCheckLoopHarness {
	ctrl := gomock.NewController(t)
	manager := persistence.NewMockClusterMetadataManager(ctrl)
	manager.EXPECT().GetCurrentClusterMetadata(gomock.Any()).DoAndReturn(
		func(context.Context) (*persistence.GetClusterMetadataResponse, error) { return metadata(), nil },
	).AnyTimes()
	manager.EXPECT().GetName().Return("sqlite").AnyTimes()
	manager.EXPECT().SaveClusterMetadata(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *persistence.SaveClusterMetadataRequest) (bool, error) { return saved(), nil },
	).AnyTimes()

	metricsHandler := metricstest.NewCaptureHandler()
	h := &versionCheckLoopHarness{
		t:          t,
		timeSource: clock.NewEventTimeSource().Update(time.Unix(1_800_000_000, 0)),
		capture:    metricsHandler.StartCapture(),
		done:       make(chan struct{}),
		results:    results,
	}
	t.Cleanup(func() { metricsHandler.StopCapture(h.capture) })
	h.enabled.Store(true)
	config := &Config{EnableServerVersionCheck: h.enabled.Load}
	h.checker = NewVersionChecker(config, metricsHandler, manager, interceptor.NewSDKVersionInterceptor())
	h.checker.timeSource = h.timeSource
	h.checker.callVersionInfo = h.call
	return h
}

func (h *versionCheckLoopHarness) call(req *versioninfo.VersionCheckRequest) (*versioninfo.VersionCheckResponse, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.callTimes = append(h.callTimes, h.timeSource.Now())
	h.requests = append(h.requests, req)
	var err error
	if len(h.results) > 0 {
		err, h.results = h.results[0], h.results[1:]
	}
	if err != nil {
		return nil, err
	}
	release := versioninfo.ReleaseInfo{Version: headers.ServerVersion}
	return &versioninfo.VersionCheckResponse{Products: []versioninfo.ProductVersionReport{
		{Product: headers.ClientNameServer, Current: release, Recommended: release},
	}}, nil
}

func (h *versionCheckLoopHarness) start() {
	go func() {
		defer close(h.done)
		h.checker.versionCheckLoop(context.Background())
	}()
}

func (h *versionCheckLoopHarness) numCalls() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.callTimes)
}

// waitForTimer waits until the loop has finished a round and set its next timer.
func (h *versionCheckLoopHarness) waitForTimer() {
	await.RequireTrue(h.t, func() bool { return h.timeSource.NumTimers() == 1 })
}

// fireTimer fires the pending timer and waits for the next round's timer.
func (h *versionCheckLoopHarness) fireTimer() {
	h.timeSource.AdvanceNext()
	h.waitForTimer()
}

func (h *versionCheckLoopHarness) delays() []time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	var delays []time.Duration
	for i := 1; i < len(h.callTimes); i++ {
		delays = append(delays, h.callTimes[i].Sub(h.callTimes[i-1]))
	}
	return delays
}

func (h *versionCheckLoopHarness) stop() {
	h.checker.Stop()
	await.RequireTrue(h.t, func() bool {
		select {
		case <-h.done:
			return true
		default:
			return false
		}
	})
}

func (h *versionCheckLoopHarness) failedCount() int {
	return len(h.capture.Snapshot()[metrics.VersionCheckFailedCount.Name()])
}

func staleVersionMetadata() *persistence.GetClusterMetadataResponse {
	return &persistence.GetClusterMetadataResponse{
		ClusterMetadata: &persistencespb.ClusterMetadata{ClusterId: "cluster-id"},
	}
}

func requireRetryDelay(t *testing.T, base time.Duration, got time.Duration) {
	require.GreaterOrEqual(t, got, time.Duration(float64(base)*0.8))
	require.LessOrEqual(t, got, time.Duration(float64(base)*1.2))
}

func TestVersionCheckLoop_RetriesWithBackoff(t *testing.T) {
	unavailable := errors.New("bad response code 503")
	h := newVersionCheckLoopHarness(t, staleVersionMetadata, func() bool { return true },
		unavailable, unavailable, unavailable, nil, unavailable)
	h.start()
	h.waitForTimer()
	require.Equal(t, 1, h.failedCount())
	for range 4 {
		h.fireTimer()
	}
	h.stop()

	delays := h.delays()
	require.Len(t, delays, 4)
	requireRetryDelay(t, time.Minute, delays[0])
	requireRetryDelay(t, 2*time.Minute, delays[1])
	requireRetryDelay(t, 4*time.Minute, delays[2])
	require.Equal(t, VersionCheckInterval, delays[3])
	require.Equal(t, 4, h.failedCount())

	// The success reset the backoff: the next failure retries after about a minute again.
	h2 := newVersionCheckLoopHarness(t, staleVersionMetadata, func() bool { return true }, nil, unavailable, unavailable)
	h2.start()
	h2.waitForTimer()
	h2.fireTimer()
	h2.fireTimer()
	h2.stop()
	delays = h2.delays()
	require.Equal(t, VersionCheckInterval, delays[0])
	requireRetryDelay(t, time.Minute, delays[1])
}

func TestVersionCheckLoop_NotFoundWaitsFullInterval(t *testing.T) {
	unavailable := errors.New("bad response code 503")
	notFound := fmt.Errorf("%w: bad response code 404", versioninfo.ErrVersionNotFound)
	h := newVersionCheckLoopHarness(t, staleVersionMetadata, func() bool { return true },
		unavailable, unavailable, notFound, unavailable)
	h.start()
	h.waitForTimer()
	for range 3 {
		h.fireTimer()
	}
	h.stop()

	delays := h.delays()
	require.Len(t, delays, 3)
	requireRetryDelay(t, time.Minute, delays[0])
	requireRetryDelay(t, 2*time.Minute, delays[1])
	require.Equal(t, VersionCheckInterval, delays[2])
	require.Equal(t, 4, h.failedCount())
}

func TestVersionCheckLoop_LostSaveRetries(t *testing.T) {
	var mu sync.Mutex
	saves := 0
	h := newVersionCheckLoopHarness(t, staleVersionMetadata, func() bool {
		mu.Lock()
		defer mu.Unlock()
		saves++
		return saves > 1
	})
	h.start()
	h.waitForTimer()
	h.fireTimer()
	h.stop()

	delays := h.delays()
	require.Len(t, delays, 1)
	requireRetryDelay(t, time.Minute, delays[0])
	require.Equal(t, 1, h.failedCount())
}

func TestVersionCheckLoop_FreshRecordIsNotAFailure(t *testing.T) {
	h := newVersionCheckLoopHarness(t, func() *persistence.GetClusterMetadataResponse {
		return &persistence.GetClusterMetadataResponse{
			ClusterMetadata: &persistencespb.ClusterMetadata{
				ClusterId: "cluster-id",
				VersionInfo: &versionpb.VersionInfo{
					Current:        &versionpb.ReleaseInfo{Version: headers.ServerVersion},
					LastUpdateTime: timestamppb.New(time.Now().Add(-10 * time.Minute)),
				},
			},
		}
	}, func() bool { return true })
	h.start()
	h.waitForTimer()
	before := h.timeSource.Now()
	h.fireTimer()
	h.stop()

	require.Equal(t, 0, h.numCalls())
	require.Equal(t, 0, h.failedCount())
	require.Equal(t, VersionCheckInterval, h.timeSource.Now().Sub(before))
}

func TestVersionCheckLoop_StopsWhileWaiting(t *testing.T) {
	h := newVersionCheckLoopHarness(t, staleVersionMetadata, func() bool { return true }, errors.New("unavailable"))
	h.start()
	h.waitForTimer()
	h.stop()
	h.timeSource.Advance(VersionCheckInterval)
	require.Equal(t, 1, h.numCalls())
}

func TestVersionCheckLoop_RetrySendsRecordedVersions(t *testing.T) {
	h := newVersionCheckLoopHarness(t, staleVersionMetadata, func() bool { return true }, errors.New("unavailable"))
	h.checker.sdkVersionRecorder.RecordSDKInfo(headers.ClientNameGoSDK, "1.36.0")
	h.checker.sdkVersionRecorder.RecordSDKInfo(headers.ClientNameTypeScriptSDK, "1.13.2")
	h.start()
	h.waitForTimer()
	h.checker.sdkVersionRecorder.RecordSDKInfo(headers.ClientNameJavaSDK, "1.30.0")
	h.fireTimer()
	h.stop()

	h.mu.Lock()
	defer h.mu.Unlock()
	require.Len(t, h.requests, 2)
	require.ElementsMatch(t, []versioninfo.SDKInfo{
		{Name: headers.ClientNameGoSDK, Version: "1.36.0"},
		{Name: headers.ClientNameTypeScriptSDK, Version: "1.13.2"},
	}, h.requests[0].SDKInfo)
	require.ElementsMatch(t, []versioninfo.SDKInfo{
		{Name: headers.ClientNameGoSDK, Version: "1.36.0"},
		{Name: headers.ClientNameTypeScriptSDK, Version: "1.13.2"},
		{Name: headers.ClientNameJavaSDK, Version: "1.30.0"},
	}, h.requests[1].SDKInfo)
}

func TestVersionCheckLoop_FlagTurnedOffStopsRetries(t *testing.T) {
	unavailable := errors.New("unavailable")
	h := newVersionCheckLoopHarness(t, staleVersionMetadata, func() bool { return true }, unavailable, unavailable, unavailable)
	h.start()
	h.waitForTimer()
	h.enabled.Store(false)
	before := h.timeSource.Now()
	h.fireTimer()
	afterFirstRound := h.timeSource.Now()
	h.fireTimer()
	h.stop()

	require.Equal(t, 1, h.numCalls())
	require.Equal(t, VersionCheckInterval, h.timeSource.Now().Sub(afterFirstRound))
	require.Less(t, afterFirstRound.Sub(before), 2*time.Minute)
}

func TestVersionCheckLoop_StopsAfterFlagTurnedOff(t *testing.T) {
	h := newVersionCheckLoopHarness(t, staleVersionMetadata, func() bool { return true }, errors.New("unavailable"))
	h.start()
	h.waitForTimer()
	h.enabled.Store(false)
	h.stop()
	h.timeSource.Advance(VersionCheckInterval)
	require.Equal(t, 1, h.numCalls())
}
