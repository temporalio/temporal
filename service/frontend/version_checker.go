package frontend

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	versionpb "go.temporal.io/api/version/v1"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/common/versioninfo"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	VersionCheckInterval = 24 * time.Hour

	versionCheckInitialRetryInterval = time.Minute
	versionCheckRetryJitter          = 0.2
)

type VersionChecker struct {
	config                 *Config
	shutdownChan           chan struct{}
	metricsHandler         metrics.Handler
	clusterMetadataManager persistence.ClusterMetadataManager
	startOnce              sync.Once
	stopOnce               sync.Once
	sdkVersionRecorder     *interceptor.SDKVersionInterceptor
	timeSource             clock.TimeSource
	callVersionInfo        func(*versioninfo.VersionCheckRequest) (*versioninfo.VersionCheckResponse, error)
}

func NewVersionChecker(
	config *Config,
	metricsHandler metrics.Handler,
	clusterMetadataManager persistence.ClusterMetadataManager,
	sdkVersionRecorder *interceptor.SDKVersionInterceptor,
) *VersionChecker {
	return &VersionChecker{
		config:                 config,
		shutdownChan:           make(chan struct{}),
		metricsHandler:         metricsHandler.WithTags(metrics.OperationTag(metrics.VersionCheckScope)),
		clusterMetadataManager: clusterMetadataManager,
		sdkVersionRecorder:     sdkVersionRecorder,
		timeSource:             clock.NewRealTimeSource(),
		callVersionInfo:        versioninfo.NewCaller().Call,
	}
}

func (vc *VersionChecker) Start() {
	if vc.config.EnableServerVersionCheck() {
		vc.startOnce.Do(func() {
			// TODO: specify a timeout for the context
			ctx := headers.SetCallerInfo(
				context.TODO(),
				headers.SystemBackgroundHighCallerInfo,
			)

			go vc.versionCheckLoop(ctx)
		})
	}
}

// Stop ends the loop whether or not the check is still enabled: the flag can change after Start.
func (vc *VersionChecker) Stop() {
	vc.stopOnce.Do(func() {
		close(vc.shutdownChan)
	})
}

func (vc *VersionChecker) versionCheckLoop(
	ctx context.Context,
) {
	var retryInterval time.Duration
	for {
		next := VersionCheckInterval
		if vc.config.EnableServerVersionCheck() {
			next, retryInterval = nextVersionCheckDelay(vc.performVersionCheck(ctx), retryInterval)
		} else {
			retryInterval = 0
		}
		timerC, timer := vc.timeSource.NewTimer(next)
		select {
		case <-vc.shutdownChan:
			timer.Stop()
			return
		case <-timerC:
		}
	}
}

// nextVersionCheckDelay returns the delay before the next check and the retry interval to carry over.
// A failed check is retried with exponential backoff. A version that the version info service does not
// know, such as a dev build, waits the full interval, so that such builds do not call it every few minutes.
func nextVersionCheckDelay(err error, retryInterval time.Duration) (delay time.Duration, nextRetryInterval time.Duration) {
	if err == nil || errors.Is(err, versioninfo.ErrVersionNotFound) {
		return VersionCheckInterval, 0
	}
	nextRetryInterval = versionCheckInitialRetryInterval
	if retryInterval > 0 {
		nextRetryInterval = min(2*retryInterval, VersionCheckInterval)
	}
	return backoff.Jitter(nextRetryInterval, versionCheckRetryJitter), nextRetryInterval
}

func (vc *VersionChecker) performVersionCheck(
	ctx context.Context,
) error {
	startTime := time.Now().UTC()
	defer func() {
		metrics.VersionCheckLatency.With(vc.metricsHandler).Record(time.Since(startTime))
	}()
	metadata, err := vc.clusterMetadataManager.GetCurrentClusterMetadata(ctx)
	if err != nil {
		metrics.VersionCheckFailedCount.With(vc.metricsHandler).Record(1)
		return err
	}

	if !isUpdateNeeded(metadata) {
		return nil
	}

	req, err := vc.createVersionCheckRequest(metadata)
	if err != nil {
		metrics.VersionCheckFailedCount.With(vc.metricsHandler).Record(1)
		return err
	}
	resp, err := vc.callVersionInfo(req)
	if err != nil {
		vc.sdkVersionRecorder.RestoreSDKInfo(req.SDKInfo)
		metrics.VersionCheckRequestFailedCount.With(vc.metricsHandler).Record(1)
		metrics.VersionCheckFailedCount.With(vc.metricsHandler).Record(1)
		return err
	}
	err = vc.saveVersionInfo(ctx, resp)
	if err != nil {
		vc.sdkVersionRecorder.RestoreSDKInfo(req.SDKInfo)
		metrics.VersionCheckFailedCount.With(vc.metricsHandler).Record(1)
		return err
	}
	metrics.VersionCheckSuccessCount.With(vc.metricsHandler).Record(1)
	return nil
}

func isUpdateNeeded(metadata *persistence.GetClusterMetadataResponse) bool {
	if metadata.VersionInfo == nil {
		return true
	}
	// Check if the server version has changed since last version check.
	// This ensures upgrade notifications are cleared after cluster upgrade.
	if metadata.VersionInfo.Current == nil ||
		metadata.VersionInfo.Current.Version != headers.ServerVersion {
		return true
	}
	return metadata.VersionInfo.LastUpdateTime != nil &&
		metadata.VersionInfo.LastUpdateTime.AsTime().Before(time.Now().Add(-time.Hour))
}

func (vc *VersionChecker) createVersionCheckRequest(metadata *persistence.GetClusterMetadataResponse) (*versioninfo.VersionCheckRequest, error) {
	return &versioninfo.VersionCheckRequest{
		Product:   headers.ClientNameServer,
		Version:   headers.ServerVersion,
		Arch:      runtime.GOARCH,
		OS:        runtime.GOOS,
		DB:        vc.clusterMetadataManager.GetName(),
		ClusterID: metadata.ClusterId,
		Timestamp: time.Now().UnixNano(),
		SDKInfo:   vc.sdkVersionRecorder.GetAndResetSDKInfo(),
	}, nil
}

func (vc *VersionChecker) saveVersionInfo(ctx context.Context, resp *versioninfo.VersionCheckResponse) error {
	metadata, err := vc.clusterMetadataManager.GetCurrentClusterMetadata(ctx)
	if err != nil {
		return err
	}
	// TODO(bergundy): Extract and save version info per SDK
	versionInfo, err := toVersionInfo(resp)
	if err != nil {
		return err
	}
	metadata.VersionInfo = versionInfo
	saved, err := vc.clusterMetadataManager.SaveClusterMetadata(ctx, &persistence.SaveClusterMetadataRequest{
		ClusterMetadata: metadata.ClusterMetadata, Version: metadata.Version})
	if err != nil {
		return err
	}
	if !saved {
		return serviceerror.NewUnavailable("version info update hasn't been applied")
	}
	return nil
}

func toVersionInfo(resp *versioninfo.VersionCheckResponse) (*versionpb.VersionInfo, error) {
	for _, product := range resp.Products {
		if product.Product == headers.ClientNameServer {
			return &versionpb.VersionInfo{
				Current:        convertReleaseInfo(product.Current),
				Recommended:    convertReleaseInfo(product.Recommended),
				Instructions:   product.Instructions,
				Alerts:         convertAlerts(product.Alerts),
				LastUpdateTime: timestamppb.New(time.Now().UTC()),
			}, nil
		}
	}
	return nil, serviceerror.NewNotFound("version info update was not found in response")
}

func convertAlerts(alerts []versioninfo.Alert) []*versionpb.Alert {
	var result []*versionpb.Alert
	for _, alert := range alerts {
		result = append(result, &versionpb.Alert{
			Message:  alert.Message,
			Severity: enumspb.Severity(alert.Severity),
		})
	}
	return result
}

func convertReleaseInfo(releaseInfo versioninfo.ReleaseInfo) *versionpb.ReleaseInfo {
	return &versionpb.ReleaseInfo{
		Version:     releaseInfo.Version,
		ReleaseTime: timestamp.UnixOrZeroTimePtr(releaseInfo.ReleaseTime),
		Notes:       releaseInfo.Notes,
	}
}
