package metrics

import (
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/uber-go/tally/v4"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/testx/freeport"
	"go.temporal.io/testx/softassert"
	"go.uber.org/mock/gomock"
)

type MetricsSuite struct {
	*require.Assertions
	suite.Suite
	controller *gomock.Controller
}

func TestMetricsSuite(t *testing.T) {
	suite.Run(t, new(MetricsSuite))
}

func (s *MetricsSuite) SetupTest() {
	s.Assertions = require.New(s.T())
	s.controller = gomock.NewController(s.T())
}

func (s *MetricsSuite) TestStatsd() {
	statsd := &StatsdConfig{
		HostPort: "127.0.0.1:8125",
		Prefix:   "testStatsd",
	}

	config := new(Config)
	config.Statsd = statsd
	scope := NewScope(log.NewNoopLogger(), config)
	s.NotNil(scope)
}

func (s *MetricsSuite) TestPrometheus() {
	prom := &PrometheusConfig{
		OnError:       "panic",
		TimerType:     "histogram",
		ListenAddress: "127.0.0.1:0",
	}
	config := new(Config)
	config.Prometheus = prom
	scope := NewScope(log.NewNoopLogger(), config)
	s.NotNil(scope)
}

func (s *MetricsSuite) TestPrometheusWithSanitizeOptions() {
	validChars := &ValidCharacters{
		Ranges: []SanitizeRange{
			{
				StartRange: "a",
				EndRange:   "z",
			},
			{
				StartRange: "A",
				EndRange:   "Z",
			},
			{
				StartRange: "0",
				EndRange:   "9",
			},
		},
		SafeCharacters: "-",
	}

	prom := &PrometheusConfig{
		OnError:       "panic",
		TimerType:     "histogram",
		ListenAddress: "127.0.0.1:0",
		SanitizeOptions: &SanitizeOptions{
			NameCharacters:       validChars,
			KeyCharacters:        validChars,
			ValueCharacters:      validChars,
			ReplacementCharacter: "_",
		},
	}
	config := new(Config)
	config.Prometheus = prom
	scope := NewScope(log.NewNoopLogger(), config)
	s.NotNil(scope)
}

func (s *MetricsSuite) TestNoop() {
	config := &Config{}
	scope := NewScope(log.NewNoopLogger(), config)
	s.Equal(tally.NoopScope, scope)
}

func (s *MetricsSuite) TestSetDefaultPerUnitHistogramBoundaries() {
	type histogramTest struct {
		input        map[string][]float64
		expectResult map[string][]float64
	}

	testCases := []histogramTest{
		{
			input: nil,
			expectResult: map[string][]float64{
				Dimensionless: defaultPerUnitHistogramBoundaries[Dimensionless],
				Milliseconds:  defaultPerUnitHistogramBoundaries[Milliseconds],
				Seconds:       {0.001, 0.002, 0.005, 0.010, 0.020, 0.050, 0.100, 0.200, 0.500, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000},
				Bytes:         defaultPerUnitHistogramBoundaries[Bytes],
			},
		},
		{
			input: map[string][]float64{
				UnitNameDimensionless: {1},
				UnitNameMilliseconds:  {10, 1000, 2000},
				"notDefine":           {1},
			},
			expectResult: map[string][]float64{
				Dimensionless: {1},
				Milliseconds:  {10, 1000, 2000},
				Seconds:       {0.01, 1, 2},
				Bytes:         defaultPerUnitHistogramBoundaries[Bytes],
			},
		},
	}

	for _, test := range testCases {
		config := &ClientConfig{PerUnitHistogramBoundaries: test.input}
		setDefaultPerUnitHistogramBoundaries(config)
		s.Equal(test.expectResult, config.PerUnitHistogramBoundaries)
	}
}

func TestPrometheusReporterErrors(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		recordingTags []map[string]string
		wantLogLevel  testlogger.Level
		wantError     string
	}{
		{
			name: "label collision",
			recordingTags: []map[string]string{
				{"outcome": "fired", "reason": ""},
				{"outcome": "skipped", "reason": ""},
				{"outcome": "invalidated"},
			},
			wantLogLevel: testlogger.Error,
			wantError:    `a previously registered descriptor with the same fully-qualified name as Desc{fqName: "test_counter", help: "test_counter counter", unit: "", constLabels: {}, variableLabels: {outcome}} has different label names or a different help string`,
		},
		{
			name: "label collision on root scope",
			recordingTags: []map[string]string{
				{"outcome": "fired"},
				nil,
			},
			wantLogLevel: testlogger.Error,
			wantError:    `a previously registered descriptor with the same fully-qualified name as Desc{fqName: "test_counter", help: "test_counter counter", unit: "", constLabels: {}, variableLabels: {}} has different label names or a different help string`,
		},
		{
			name: "invalid label",
			recordingTags: []map[string]string{
				{"__reserved": "value"},
			},
			wantLogLevel: testlogger.Warn,
			wantError:    `descriptor Desc{fqName: "test_counter", help: "test_counter counter", unit: "", constLabels: {}, variableLabels: {__reserved}} is invalid: "__reserved" is not a valid label name for metric "test_counter"`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			logger := testlogger.NewTestLogger(t, testlogger.FailOnAnyUnexpectedError)
			logTags := []tag.Tag{tag.String("error", "^"+regexp.QuoteMeta(tc.wantError)+"$")}
			wantDefinitionConflicts := 0
			if tc.wantLogLevel == testlogger.Error {
				logTags = append(logTags, softassert.FailedAssertion)
				wantDefinitionConflicts = 1
			}
			expected := logger.Expect(tc.wantLogLevel, "error in prometheus reporter$", logTags...)

			address := fmt.Sprintf("127.0.0.1:%d", freeport.MustGetFreePort())
			scope := NewScope(logger, &Config{Prometheus: &PrometheusConfig{ListenAddress: address}})
			t.Cleanup(func() { require.NoError(t, scope.(io.Closer).Close()) })

			for _, recordingTags := range tc.recordingTags {
				scope.Tagged(recordingTags).Counter("test_counter").Inc(1)
			}

			require.Equal(t, int64(1), expected.MatchCount())

			await.Require(t.Context(), t, func(t *await.T) {
				require.NoError(t, testutil.ScrapeAndCompare(
					"http://"+address+"/metrics",
					strings.NewReader(fmt.Sprintf(`# HELP prometheus_metric_definition_conflicts prometheus_metric_definition_conflicts counter
# TYPE prometheus_metric_definition_conflicts counter
prometheus_metric_definition_conflicts %d
`, wantDefinitionConflicts)),
					"prometheus_metric_definition_conflicts",
				))
			}, await.Timeout(5*time.Second), await.PollFixed(10*time.Millisecond))
		})
	}
}

// TestPrometheusScrapeWithInvalidTagValue verifies that a tag value that cannot be translated to a Prometheus label
// does not fail the whole scrape. The exporter reports the untranslatable metric as an error while the metrics that do
// translate are still served.
func TestPrometheusScrapeWithInvalidTagValue(t *testing.T) {
	t.Parallel()

	logger := testlogger.NewTestLogger(t, testlogger.FailOnAnyUnexpectedError)
	expected := logger.Expect(testlogger.Error, `^Prometheus metrics handler error\.$`)
	address := fmt.Sprintf("127.0.0.1:%d", freeport.MustGetFreePort())
	provider, err := NewOpenTelemetryProviderWithPrometheus(logger, &PrometheusConfig{
		Framework:     FrameworkOpentelemetry,
		ListenAddress: address,
	}, &ClientConfig{}, false)
	require.NoError(t, err)
	t.Cleanup(func() { provider.Stop(logger) })

	handler, err := NewOtelMetricsHandler(logger, provider, ClientConfig{}, false)
	require.NoError(t, err)
	handler.WithTags(StringTag("operation", "valid")).Counter("test_counter").Record(1)
	handler.WithTags(StringTag("operation", "invalid\xff\xfe")).Counter("test_counter").Record(1)

	await.Require(t.Context(), t, func(t *await.T) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+address+"/metrics", nil)
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer func() { require.NoError(t, resp.Body.Close()) }()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Contains(t, string(body), `test_counter_total{operation="valid",`)
		require.NotContains(t, string(body), `operation="invalid`)
	}, await.Timeout(5*time.Second), await.PollFixed(10*time.Millisecond))

	require.GreaterOrEqual(t, expected.MatchCount(), int64(1))
}

func TestMetricsHandlerFromConfig(t *testing.T) {
	t.Parallel()

	logger := log.NewTestLogger()

	for _, c := range []struct {
		name         string
		cfg          *Config
		expectedType any
	}{
		{
			name:         "nil config",
			cfg:          nil,
			expectedType: &noopMetricsHandler{},
		},
		{
			name: "tally",
			cfg: &Config{
				Prometheus: &PrometheusConfig{
					Framework:     FrameworkTally,
					ListenAddress: "localhost:0",
				},
			},
			expectedType: &tallyMetricsHandler{},
		},
		{
			name: "opentelemetry",
			cfg: &Config{
				Prometheus: &PrometheusConfig{
					Framework:     FrameworkOpentelemetry,
					ListenAddress: "localhost:0",
				},
			},
			expectedType: &otelMetricsHandler{},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			handler, err := MetricsHandlerFromConfig(logger, c.cfg)
			require.NoError(t, err)
			t.Cleanup(func() {
				handler.Stop(logger)
			})
			assert.IsType(t, c.expectedType, handler)
		})
	}
}
