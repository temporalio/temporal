package telemetry_test

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	metricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracespb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"go.temporal.io/server/common/telemetry"
	"go.temporal.io/server/common/testing/testtelemetry"
	"go.temporal.io/server/tests/testutils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"gopkg.in/yaml.v3"
)

var basicOTLPTraceOnlyConfig = `
exporters:
  - kind:
      signal: traces
      model: otlp
      protocol: grpc
    spec:
      headers:
        a: b
        c: d
      timeout: 10s
      retry:
        enabled: true
        initial_interval: 1s
        max_interval: 1s
        max_elapsed_time: 1s
      connection:
        block: false
        insecure: true
        endpoint: localhost:4317
`

var sharedConnOTLPConfig = `
otel:
  connections:
    - kind: grpc
      metadata:
        name: conn1
      spec:
        endpoint: localhost:4317
  exporters:
    - kind:
        signal: traces
        model: otlp
        protocol: grpc
      spec:
        connection_name: conn1
    - kind:
        signal: metrics
        model: otlp
        protocol: grpc
      spec:
        connection_name: conn1
`

func TestEmptyConfig(t *testing.T) {
	cfg := telemetry.ExportConfig{}
	exporters, err := cfg.SpanExporters()
	require.NoError(t, err)
	require.Len(t, exporters, 0)
}

func TestExportersWithSharedConn(t *testing.T) {
	root := struct{ Otel telemetry.PrivateExportConfig }{}
	err := yaml.Unmarshal([]byte(sharedConnOTLPConfig), &root)
	require.NoError(t, err)
	cfg := &root.Otel

	spanExporters, err := cfg.SpanExporters()
	require.NoError(t, err)
	require.Len(t, spanExporters, 1)

	metricExporters, err := cfg.MetricExporters()
	require.NoError(t, err)
	require.Len(t, metricExporters, 1)
}

func TestSharedConn(t *testing.T) {
	root := struct{ Otel telemetry.PrivateExportConfig }{}
	err := yaml.Unmarshal([]byte(sharedConnOTLPConfig), &root)
	require.NoError(t, err)
	cfg := &root.Otel
	require.Len(t, cfg.Connections, 1)
	require.Len(t, cfg.Exporters, 2)

	exp := cfg.Exporters[0]
	require.Equal(t, exp.Kind.Signal, "traces")
	require.Equal(t, exp.Kind.Model, "otlp")
	require.Equal(t, exp.Kind.Protocol, "grpc")
	require.NotNil(t, exp.Spec)
	sspec, ok := exp.Spec.(*telemetry.OTLPGRPCSpanExporter)
	require.True(t, ok)
	require.Equal(t, "conn1", sspec.ConnectionName)

	exp = cfg.Exporters[1]
	require.Equal(t, exp.Kind.Signal, "metrics")
	require.Equal(t, exp.Kind.Model, "otlp")
	require.Equal(t, exp.Kind.Protocol, "grpc")
	require.NotNil(t, exp.Spec)
	mspec, ok := exp.Spec.(*telemetry.OTLPGRPCMetricExporter)
	require.True(t, ok)
	require.Equal(t, "conn1", mspec.ConnectionName)
}

func TestOTLPTraceGRPC(t *testing.T) {
	cfg := telemetry.PrivateExportConfig{}
	err := yaml.Unmarshal([]byte(basicOTLPTraceOnlyConfig), &cfg)
	require.NoError(t, err)
	require.Len(t, cfg.Connections, 0)
	require.Len(t, cfg.Exporters, 1)

	exp := cfg.Exporters[0]
	require.Equal(t, exp.Kind.Signal, "traces")
	require.Equal(t, exp.Kind.Model, "otlp")
	require.Equal(t, exp.Kind.Protocol, "grpc")
	require.NotNil(t, exp.Spec)

	spec, ok := exp.Spec.(*telemetry.OTLPGRPCSpanExporter)
	require.True(t, ok)
	require.Equal(t, map[string]string{"a": "b", "c": "d"}, spec.Headers)
	require.Equal(t, 10*time.Second, spec.Timeout)
	require.True(t, spec.Retry.Enabled)
	require.Equal(t, time.Second, spec.Retry.InitialInterval)
	require.Equal(t, time.Second, spec.Retry.MaxInterval)
	require.Equal(t, time.Second, spec.Retry.MaxElapsedTime)

	conn := spec.Connection
	require.True(t, conn.Insecure)
	require.Equal(t, "localhost:4317", conn.Endpoint)
	require.False(t, conn.Block)
}

func TestInlineOTLPExportersUseConfiguredTLS(t *testing.T) {
	const host = "127.0.0.1"
	chain, err := testutils.GenerateTestChain(t.TempDir(), host)
	require.NoError(t, err)
	serverCreds, err := credentials.NewServerTLSFromFile(chain.CertPubFile, chain.CertKeyFile)
	require.NoError(t, err)

	server := grpc.NewServer(grpc.Creds(serverCreds))
	traceCollector := &testtelemetry.MemoryCollector{}
	metricCollector := &otlpMetricCollector{}
	tracespb.RegisterTraceServiceServer(server, traceCollector)
	metricspb.RegisterMetricsServiceServer(server, metricCollector)
	listener, err := net.Listen("tcp", host+":0")
	require.NoError(t, err)
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE", chain.CaPubFile)
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE", chain.CaPubFile)
	endpoint := listener.Addr().String()
	var cfg telemetry.ExportConfig
	require.NoError(t, yaml.Unmarshal(fmt.Appendf(nil, `
exporters:
  - kind: {signal: traces, model: otlp, protocol: grpc}
    spec:
      timeout: 5s
      connection: {endpoint: %q, insecure: true}
  - kind: {signal: metrics, model: otlp, protocol: grpc}
    spec:
      timeout: 5s
      connection: {endpoint: %q, insecure: true}
`, endpoint, endpoint), &cfg))

	t.Run("traces", func(t *testing.T) {
		ctx := t.Context()
		exporters, err := cfg.SpanExporters()
		require.NoError(t, err)
		exporter := exporters[telemetry.OtelTracesOtlpExporterType]
		starter, ok := exporter.(interface{ Start(context.Context) error })
		require.True(t, ok)
		require.NoError(t, starter.Start(ctx))
		defer func() { require.NoError(t, exporter.Shutdown(ctx)) }()

		spans := tracetest.SpanStubs{{Name: "test", Resource: resource.Empty()}}
		require.NoError(t, exporter.ExportSpans(ctx, spans.Snapshots()))
		require.Len(t, traceCollector.Spans(), 1)
	})
	t.Run("metrics", func(t *testing.T) {
		ctx := t.Context()
		exporters, err := cfg.MetricExporters()
		require.NoError(t, err)
		require.Len(t, exporters, 1)
		exporter := exporters[0]
		defer func() { require.NoError(t, exporter.Shutdown(ctx)) }()

		require.NoError(t, exporter.Export(ctx, &metricdata.ResourceMetrics{Resource: resource.Empty()}))
		require.Equal(t, int32(1), metricCollector.exports.Load())
	})
}

type otlpMetricCollector struct {
	metricspb.UnimplementedMetricsServiceServer
	exports atomic.Int32
}

func (c *otlpMetricCollector) Export(
	context.Context,
	*metricspb.ExportMetricsServiceRequest,
) (*metricspb.ExportMetricsServiceResponse, error) {
	c.exports.Add(1)
	return &metricspb.ExportMetricsServiceResponse{}, nil
}
