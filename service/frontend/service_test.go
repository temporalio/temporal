package frontend

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/test/bufconn"
)

func TestConfig_IsExperimentAllowed(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		namespace  string
		experiment string
		setupFunc  func(namespace string) []string
		expected   bool
	}{
		{
			name:       "no experiments allowed",
			namespace:  "test-namespace",
			experiment: "chasm-scheduler",
			setupFunc:  func(ns string) []string { return []string{} },
			expected:   false,
		},
		{
			name:       "specific experiment match",
			namespace:  "test-namespace",
			experiment: "chasm-scheduler",
			setupFunc:  func(ns string) []string { return []string{"chasm-scheduler"} },
			expected:   true,
		},
		{
			name:       "specific experiment no match",
			namespace:  "test-namespace",
			experiment: "other-experiment",
			setupFunc:  func(ns string) []string { return []string{"chasm-scheduler"} },
			expected:   false,
		},
		{
			name:       "wildcard allows any",
			namespace:  "test-namespace",
			experiment: "any-experiment",
			setupFunc:  func(ns string) []string { return []string{"*"} },
			expected:   true,
		},
		{
			name:       "namespace specific wildcard",
			namespace:  "ns-with-wildcard",
			experiment: "any-experiment",
			setupFunc: func(ns string) []string {
				if ns == "ns-with-wildcard" {
					return []string{"*"}
				}
				return nil
			},
			expected: true,
		},
		{
			name:       "namespace specific match",
			namespace:  "ns-with-specific",
			experiment: "chasm-scheduler",
			setupFunc: func(ns string) []string {
				if ns == "ns-with-specific" {
					return []string{"chasm-scheduler"}
				}
				return nil
			},
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			config := &Config{
				AllowedExperiments: tt.setupFunc,
			}

			result := config.IsExperimentAllowed(tt.experiment, tt.namespace)
			require.Equal(t, tt.expected, result)
		})
	}
}

type closeSignalingListener struct {
	net.Listener
	closed chan struct{}
}

func (l *closeSignalingListener) Close() error {
	close(l.closed)
	return l.Listener.Close()
}

type blockingCountHandler struct {
	workflowservice.UnimplementedWorkflowServiceServer

	entered  chan struct{}
	release  chan struct{}
	inFlight atomic.Bool
}

func (h *blockingCountHandler) GetConfig() *Config { return &Config{} }
func (h *blockingCountHandler) Start()             {}
func (h *blockingCountHandler) Stop()              {}

func (h *blockingCountHandler) CountWorkflowExecutions(
	_ context.Context,
	_ *workflowservice.CountWorkflowExecutionsRequest,
) (*workflowservice.CountWorkflowExecutionsResponse, error) {
	h.inFlight.Store(true)
	close(h.entered)
	<-h.release
	h.inFlight.Store(false)
	return nil, errors.New("released")
}

func TestServiceStop_ClosesVisibilityAfterDrainingRequests(t *testing.T) {
	t.Parallel()

	config := &Config{
		ShutdownDrainDuration:           dynamicconfig.GetDurationPropertyFn(time.Minute),
		ShutdownFailHealthCheckDuration: dynamicconfig.GetDurationPropertyFn(0),
		EnableServerVersionCheck:        dynamicconfig.GetBoolPropertyFn(false),
	}
	bufLis := bufconn.Listen(1 << 20)
	lis := &closeSignalingListener{
		Listener: bufLis,
		closed:   make(chan struct{}),
	}
	server := grpc.NewServer()
	healthServer := health.NewServer()
	handler := &blockingCountHandler{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	workflowservice.RegisterWorkflowServiceServer(server, handler)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	ctrl := gomock.NewController(t)
	membershipMonitor := membership.NewMockMonitor(ctrl)
	membershipMonitor.EXPECT().SetDraining(true).Return(nil)

	// The store must stay open until grace starts cancelling in-flight requests,
	// which happens when the gRPC server closes its listener.
	visibilityManager := manager.NewMockVisibilityManager(ctrl)
	var closeErr error
	visibilityManager.EXPECT().Close().Do(func() {
		select {
		case <-lis.closed:
		default:
			closeErr = errors.New("visibility store closed before drain started")
		}
		if handler.inFlight.Load() {
			closeErr = errors.New("visibility store closed while a request was still in flight")
		}
	})

	svc := &Service{
		config:            config,
		healthServer:      healthServer,
		handler:           handler,
		adminHandler:      &AdminHandler{healthServer: healthServer},
		operatorHandler:   &OperatorHandlerImpl{healthServer: healthServer},
		versionChecker:    NewVersionChecker(config, metrics.NoopMetricsHandler, nil, nil),
		visibilityManager: visibilityManager,
		server:            server,
		logger:            log.NewNoopLogger(),
		membershipMonitor: membershipMonitor,
	}

	conn, err := grpc.NewClient(
		"passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return bufLis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := workflowservice.NewWorkflowServiceClient(conn)

	rpcErr := make(chan error, 1)
	go func() {
		_, err := client.CountWorkflowExecutions(context.Background(), &workflowservice.CountWorkflowExecutionsRequest{})
		rpcErr <- err
	}()
	<-handler.entered

	stopDone := make(chan struct{})
	go func() {
		svc.Stop()
		close(stopDone)
	}()

	<-lis.closed
	close(handler.release)
	<-stopDone

	require.Error(t, <-rpcErr)
	require.NoError(t, closeErr)
}
