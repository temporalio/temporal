package interceptor

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/aggregate"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/health"
	"go.temporal.io/server/common/log"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

const (
	chasmProtoPrefix   = "temporal/server/chasm/lib/"
	serviceProtoSuffix = "/service.proto"
)

type (

	// HealthCheckInterceptor is a gRPC interceptor that records health metrics
	HealthCheckInterceptor struct {
		healthSignalAggregator HealthSignalAggregator
	}

	// HealthSignalAggregator interface for aggregating health signals.
	// The accessors return false when no signal is available, which callers must not
	// confuse with a healthy zero reading.
	HealthSignalAggregator interface {
		Record(rpcMethod string, latency time.Duration, err error)
		AverageLatency() float64
		LatencyQuantile(quantile float64) (float64, bool)
		LatencyQuantileByGroup(groupName string, quantile float64) (float64, bool)
		ErrorRatio() (float64, bool)
		ErrorRatioByGroup(groupName string) (float64, bool)
		Stop()
	}

	// HealthSignalAggregatorImpl implements HealthSignalAggregator
	healthSignalAggregatorImpl struct {
		aggregatorEnabled  dynamicconfig.BoolPropertyFn
		percentilesEnabled dynamicconfig.BoolPropertyFn

		latencyAverage aggregate.MovingWindowAverage
		errorRatio     aggregate.MovingWindowAverage
		healthSignals  *health.SignalAggregator

		logger log.Logger
	}
)

// excludedAPIs maps full method names to true if they should be excluded from health signals.
// This includes both long-polling APIs and system APIs.
// Built lazily on first use from proto method options.
var (
	excludedAPIs     map[string]bool
	excludedAPIsOnce sync.Once
)

func initExcludedAPIs() {
	excludedAPIs = make(map[string]bool)
	excludedCategories := map[commonspb.ApiCategory]bool{
		commonspb.API_CATEGORY_LONG_POLL: true,
		commonspb.API_CATEGORY_SYSTEM:    true,
	}

	// Process HistoryService explicitly.
	processServiceFile(historyservice.File_temporal_server_api_historyservice_v1_service_proto, excludedCategories)

	// Auto-detect all registered chasm/lib service files.
	// New services under chasm/lib are picked up automatically without code changes here.
	protoregistry.GlobalFiles.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		path := string(fd.Path())
		if strings.HasPrefix(path, chasmProtoPrefix) && strings.HasSuffix(path, serviceProtoSuffix) {
			processServiceFile(fd, excludedCategories)
		}
		return true
	})
}

// processServiceFile enumerates all methods in a service file and adds excluded categories to excludedAPIs.
func processServiceFile(file protoreflect.FileDescriptor, excludedCategories map[commonspb.ApiCategory]bool) {
	services := file.Services()
	for i := 0; i < services.Len(); i++ {
		service := services.Get(i)
		methods := service.Methods()
		for j := 0; j < methods.Len(); j++ {
			method := methods.Get(j)
			opts, ok := method.Options().(*descriptorpb.MethodOptions)
			if ok && proto.HasExtension(opts, commonspb.E_ApiCategory) {
				categoryOpts, ok := proto.GetExtension(opts, commonspb.E_ApiCategory).(*commonspb.ApiCategoryOptions)
				if ok && categoryOpts != nil && excludedCategories[categoryOpts.GetCategory()] {
					fullMethod := fmt.Sprintf("/%s/%s", service.FullName(), method.Name())
					excludedAPIs[fullMethod] = true
				}
			}
		}
	}
}

// isExcludedAPI checks if an API is marked as a non-standard API via proto options.
func isExcludedAPI(fullMethod string) bool {
	excludedAPIsOnce.Do(initExcludedAPIs)
	return excludedAPIs[fullMethod]
}

// NewHealthCheckInterceptor creates a new health check interceptor
func NewHealthCheckInterceptor(healthSignalAggregator HealthSignalAggregator) *HealthCheckInterceptor {
	return &HealthCheckInterceptor{
		healthSignalAggregator: healthSignalAggregator,
	}
}

// UnaryIntercept implements the gRPC unary interceptor interface
func (h *HealthCheckInterceptor) UnaryIntercept(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	startTime := time.Now()
	resp, err := handler(ctx, req)
	noUserLatency, _, _ := noUserLatency(ctx, time.Since(startTime))

	// Skip health signal recording for non-standard APIs
	if isExcludedAPI(info.FullMethod) {
		return resp, err
	}

	if specialCaseAPIIsPolling(req) {
		return resp, err
	}

	// Record health signal for standard APIs
	h.healthSignalAggregator.Record(info.FullMethod, noUserLatency, err)

	return resp, err
}

// specialCaseAPIIsPolling checks if an API is a long-polling API and should be excluded from health signals.
// Note that this interceptor may run in multiple Temporal services, so it needs to handle every version of
// each special request type. (for example, historyservice GetWorkflowExecutionHistory vs. workflowservice)
func specialCaseAPIIsPolling(req any) bool {
	switch request := req.(type) {
	// history
	case *historyservice.GetWorkflowExecutionHistoryRequest:
		inner := request.GetRequest()
		return inner != nil && inner.GetWaitNewEvent()

	// frontend
	case *workflowservice.GetWorkflowExecutionHistoryRequest:
		return request.GetWaitNewEvent()
	case *workflowservice.DescribeActivityExecutionRequest:
		return len(request.GetLongPollToken()) > 0
	default:
		return false
	}
}

// NewHealthSignalAggregator creates a new instance of HealthSignalAggregatorImpl
func NewHealthSignalAggregator(
	logger log.Logger,
	aggregatorEnabled dynamicconfig.BoolPropertyFn,
	percentilesEnabled dynamicconfig.BoolPropertyFn,
	getSettings dynamicconfig.TypedPropertyFn[health.Settings],
	windowSize time.Duration,
	maxBufferSize int,
) *healthSignalAggregatorImpl {
	signals := health.NewSignalAggregator(logger, getSettings, health.WithIsUnhealthy(isUnhealthyError))
	signals.Start()

	return &healthSignalAggregatorImpl{
		logger:             logger,
		aggregatorEnabled:  aggregatorEnabled,
		percentilesEnabled: percentilesEnabled,
		latencyAverage:     aggregate.NewMovingWindowAvgImpl(windowSize, maxBufferSize),
		errorRatio:         aggregate.NewMovingWindowAvgImpl(windowSize, maxBufferSize),
		healthSignals:      signals,
	}
}

func (s *healthSignalAggregatorImpl) Record(rpcMethod string, latency time.Duration, err error) {
	if !s.aggregatorEnabled() {
		s.logger.Debug("health signal aggregator is disabled")
		return
	}

	s.latencyAverage.Record(latency.Milliseconds())

	if s.percentilesEnabled() {
		s.healthSignals.Record(rpcMethod, latency, err)
	}

	if isUnhealthyError(err) {
		s.errorRatio.Record(1)
	} else {
		s.errorRatio.Record(0)
	}
}

func (s *healthSignalAggregatorImpl) AverageLatency() float64 {
	if !s.aggregatorEnabled() {
		s.logger.Debug("health signal average aggregator is disabled")
		return 0
	}

	return s.latencyAverage.Average()
}

func (s *healthSignalAggregatorImpl) LatencyQuantile(quantile float64) (float64, bool) {
	if !s.percentilesEnabled() {
		s.logger.Debug("health signal percentile aggregator is disabled")
		return 0, false
	}

	return s.healthSignals.LatencyQuantile(quantile)
}

func (s *healthSignalAggregatorImpl) LatencyQuantileByGroup(groupName string, quantile float64) (float64, bool) {
	if !s.percentilesEnabled() {
		s.logger.Debug("health signal percentile aggregator is disabled")
		return 0, false
	}

	return s.healthSignals.LatencyQuantileByGroup(groupName, quantile)
}

// NOTE: as of right now, this is just using the original error ratio instead of the
// signals overall one. this is fine for now and will be removed once we know signals
// is good to go
func (s *healthSignalAggregatorImpl) ErrorRatio() (float64, bool) {
	if !s.aggregatorEnabled() {
		s.logger.Debug("health signal aggregator is disabled")
		return 0, false
	}

	return s.errorRatio.Average(), true
}

// TODO: (temporary) this gates the per-group error ratio behind the percentiles flag
// even though it isn't a percentile. having the health signal aggregator impl that is here
// will likely change in future PRs once we finalize the design
func (s *healthSignalAggregatorImpl) ErrorRatioByGroup(groupName string) (float64, bool) {
	if !s.percentilesEnabled() {
		s.logger.Debug("health signal percentile aggregator is disabled")
		return 0, false
	}

	return s.healthSignals.ErrorRatioByGroup(groupName)
}

// Stop halts the underlying signal aggregator's settings refresh loop.
func (s *healthSignalAggregatorImpl) Stop() {
	s.healthSignals.Stop()
}

func isUnhealthyError(err error) bool {
	if err == nil {
		return false
	}
	if common.IsContextCanceledErr(err) {
		return true
	}
	if common.IsContextDeadlineExceededErr(err) {
		return true
	}

	switch err.(type) {
	case *serviceerror.Unavailable,
		*serviceerror.DeadlineExceeded,
		*serviceerror.Canceled:
		return true
	}
	return false
}
