package log

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/tests/testutils"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type LogSuite struct {
	*require.Assertions
	suite.Suite
}

func TestLogSuite(t *testing.T) {
	suite.Run(t, new(LogSuite))
}

func (s *LogSuite) SetupTest() {
	s.Assertions = require.New(s.T())
}

func (s *LogSuite) TestParseLogLevel() {
	s.Equal(zap.DebugLevel, ParseZapLevel("debug"))
	s.Equal(zap.InfoLevel, ParseZapLevel("info"))
	s.Equal(zap.WarnLevel, ParseZapLevel("warn"))
	s.Equal(zap.ErrorLevel, ParseZapLevel("error"))
	s.Equal(zap.FatalLevel, ParseZapLevel("fatal"))
	s.Equal(zap.DPanicLevel, ParseZapLevel("dpanic"))
	s.Equal(zap.PanicLevel, ParseZapLevel("panic"))
	s.Equal(zap.InfoLevel, ParseZapLevel("unknown"))
}

func (s *LogSuite) TestNewLogger() {
	dir := testutils.MkdirTemp(s.T(), "", "config.testNewLogger")

	cfg := Config{
		Level:      "info",
		OutputFile: dir + "/test.log",
	}

	log := BuildZapLogger(cfg)
	s.NotNil(log)
	_, err := os.Stat(dir + "/test.log")
	s.Nil(err)
	log.DPanic("Development default is false; should not panic here!")
	s.Panics(nil, func() {
		log.Panic("Must Panic")
	})

	cfg = Config{
		Level:       "info",
		OutputFile:  dir + "/test.log",
		Development: true,
	}
	log = BuildZapLogger(cfg)
	s.NotNil(log)
	_, err = os.Stat(dir + "/test.log")
	s.Nil(err)
	s.Panics(nil, func() {
		log.DPanic("Must panic!")
	})
	s.Panics(nil, func() {
		log.Panic("Must panic!")
	})

}

type panickingMarshaler struct{}

func (panickingMarshaler) MarshalJSON() ([]byte, error) {
	panic("boom")
}

func (s *LogSuite) TestReflectedEncoderRecoversFromPanic() {
	dir := testutils.MkdirTemp(s.T(), "", "config.testReflectedEncoder")
	logFile := dir + "/test.log"

	zl := BuildZapLogger(Config{Level: "info", OutputFile: logFile})
	logger := NewZapLogger(zl)

	// A panicking MarshalJSON on a reflected (tag.Any) field must not take down the process.
	s.NotPanics(func() {
		logger.Info("reflected field", tag.Any("key", panickingMarshaler{}))
	})
	s.NoError(zl.Sync())

	out, err := os.ReadFile(logFile)
	s.NoError(err)
	s.Contains(string(out), "panic serializing log field")
}

func TestDefaultLogger(t *testing.T) {
	old := os.Stdout // keep backup of the real stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	outC := make(chan string)
	// copy the output in a separate goroutine so logging can't block indefinitely
	go func() {
		var buf bytes.Buffer
		_, err := io.Copy(&buf, r)
		assert.NoError(t, err)
		outC <- buf.String()
	}()

	logger := NewZapLogger(zap.NewExample())
	preCaller := caller(1)
	logger.With(tag.Error(fmt.Errorf("test error"))).Info("test info", tag.WorkflowActionWorkflowStarted)

	// Test tags with duplicate keys are replaced
	withLogger := With(logger,
		tag.String("xray", "alpha"), tag.String("xray", "yankee")) // alpha will never be seen
	withLogger = With(withLogger, tag.String("xray", "zulu"))
	withLogger.Info("Log message with tag")

	// put Stdout back to normal state
	require.Nil(t, w.Close())
	os.Stdout = old // restoring the real stdout
	out := <-outC
	sps := strings.Split(preCaller, ":")
	par, err := strconv.Atoi(sps[1])
	assert.Nil(t, err)
	lineNum := fmt.Sprintf("%v", par+1)
	assert.Regexp(t, `{"level":"info","msg":"test info","error":"test error","wf-action":"add-workflow-started-event","logging-call-at":".*zap_logger_test.go:`+lineNum+`"}`+"\n", out)

	assert.NotRegexp(t, `alpha`, out)  // replaced value
	assert.Regexp(t, `xray`, out)      // key
	assert.NotRegexp(t, `yankee`, out) // replaced value
	assert.Regexp(t, `zulu`, out)      // override value
}

func TestThrottleLogger(t *testing.T) {
	old := os.Stdout // keep backup of the real stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	outC := make(chan string)
	// copy the output in a separate goroutine so logging can't block indefinitely
	go func() {
		var buf bytes.Buffer
		_, err := io.Copy(&buf, r)
		assert.NoError(t, err)
		outC <- buf.String()
	}()

	// The service tag is applied before the throttled logger wraps it (and calls Skip()), exactly as
	// the production ThrottledLoggerProvider does. Skip() must carry that tag forward so the later
	// With() calls, which rebuild the logger from its untagged base, don't drop it.
	logger := NewThrottledLogger(
		With(NewZapLogger(zap.NewExample()), tag.Service("test-service")),
		func() float64 { return 1 })
	preCaller := caller(1)
	With(With(logger, tag.Error(fmt.Errorf("test error"))), tag.ComponentShardContext).Info("test info", tag.WorkflowActionWorkflowStarted)

	// back to normal state
	require.Nil(t, w.Close())
	os.Stdout = old // restoring the real stdout
	out := <-outC
	sps := strings.Split(preCaller, ":")
	par, err := strconv.Atoi(sps[1])
	assert.Nil(t, err)
	lineNum := fmt.Sprintf("%v", par+1)
	fmt.Println(out, lineNum)
	require.Regexp(t, `{"level":"info","msg":"test info","service":"test-service","error":"test error","component":"shard-context","wf-action":"add-workflow-started-event","logging-call-at":".*zap_logger_test.go:`+lineNum+`"}`+"\n", out)
}

func TestEmptyMsg(t *testing.T) {
	old := os.Stdout // keep backup of the real stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	outC := make(chan string)
	// copy the output in a separate goroutine so logging can't block indefinitely
	go func() {
		var buf bytes.Buffer
		_, err := io.Copy(&buf, r)
		assert.NoError(t, err)
		outC <- buf.String()
	}()

	logger := NewZapLogger(zap.NewExample())
	preCaller := caller(1)
	logger.With(tag.Error(fmt.Errorf("test error"))).Info("", tag.WorkflowActionWorkflowStarted)

	// back to normal state
	require.Nil(t, w.Close())
	os.Stdout = old // restoring the real stdout
	out := <-outC
	sps := strings.Split(preCaller, ":")
	par, err := strconv.Atoi(sps[1])
	assert.Nil(t, err)
	lineNum := fmt.Sprintf("%v", par+1)
	fmt.Println(out, lineNum)
	assert.Regexp(t, `{"level":"info","msg":"`+defaultMsgForEmpty+`","error":"test error","wf-action":"add-workflow-started-event","logging-call-at":".*zap_logger_test.go:`+lineNum+`"}`+"\n", out)
}

// buildZapLoggerToFile builds a logger through the same path the server uses
// and returns what it wrote, so the tests assert on the bytes on the wire
// rather than on the encoder config that produced them.
func buildZapLoggerToFile(t *testing.T, cfg Config, write func(*zap.Logger)) []map[string]any {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "log-*.json")
	require.NoError(t, err)
	require.NoError(t, f.Close())
	cfg.OutputFile = f.Name()

	logger := buildZapLogger(cfg, false)
	write(logger)
	_ = logger.Sync()

	raw, err := os.ReadFile(f.Name())
	require.NoError(t, err)
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &rec), "not JSON: %s", line)
		records = append(records, rec)
	}
	return records
}

func TestECSFormatUsesECSFieldNames(t *testing.T) {
	recs := buildZapLoggerToFile(t, Config{Format: "ecs", Level: "info"}, func(l *zap.Logger) {
		l.Named("history").Info("shard acquired", zap.Int("shard-id", 7))
	})
	require.Len(t, recs, 1)
	rec := recs[0]

	require.Equal(t, "shard acquired", rec["message"])
	require.Equal(t, "info", rec["log.level"])
	require.Equal(t, "history", rec["log.logger"])
	require.Equal(t, ecsVersion, rec["ecs.version"], "ECS requires ecs.version on every record")
	require.EqualValues(t, 7, rec["shard-id"], "caller fields pass through unchanged")
	require.Contains(t, rec, "@timestamp")

	// None of the default-format keys may leak through alongside the ECS ones,
	// or a consumer would index both.
	for _, k := range []string{"msg", "level", "ts", "logger"} {
		require.NotContains(t, rec, k, "default key %q leaked into ECS output", k)
	}
}

func TestECSTimestampIsUTCWithMillis(t *testing.T) {
	recs := buildZapLoggerToFile(t, Config{Format: "ecs", Level: "info"}, func(l *zap.Logger) {
		l.Info("tick")
	})
	require.Len(t, recs, 1)
	ts, ok := recs[0]["@timestamp"].(string)
	require.True(t, ok, "@timestamp must be a string")

	parsed, err := time.Parse("2006-01-02T15:04:05.000Z", ts)
	require.NoError(t, err, "@timestamp %q is not UTC RFC 3339 with millis", ts)
	require.WithinDuration(t, time.Now().UTC(), parsed, time.Minute)
	require.True(t, strings.HasSuffix(ts, "Z"), "@timestamp %q must be UTC, not a local offset", ts)
}

func TestECSStacktraceKey(t *testing.T) {
	recs := buildZapLoggerToFile(t, Config{Format: "ecs", Level: "info"}, func(l *zap.Logger) {
		l.WithOptions(zap.AddStacktrace(zap.ErrorLevel)).Error("boom")
	})
	require.Len(t, recs, 1)
	require.Contains(t, recs[0], "error.stack_trace")
	require.NotContains(t, recs[0], "stacktrace")
}

func TestDefaultFormatIsUnchangedByECS(t *testing.T) {
	// The default must not pick up ECS keys or ecs.version: existing pipelines
	// parse "msg" and "level", and silently renaming them would break them.
	for _, format := range []string{"", "json"} {
		recs := buildZapLoggerToFile(t, Config{Format: format, Level: "info"}, func(l *zap.Logger) {
			l.Info("hello")
		})
		require.Len(t, recs, 1, "format %q", format)
		require.Equal(t, "hello", recs[0]["msg"], "format %q", format)
		require.Equal(t, "info", recs[0]["level"], "format %q", format)
		require.NotContains(t, recs[0], "message", "format %q", format)
		require.NotContains(t, recs[0], "ecs.version", "format %q", format)
	}
}

// TestECSTimeEncoderConvertsToUTC drives the encoder with a fixed non-UTC time.
// TestECSTimestampIsUTCWithMillis goes through time.Now(), so on a host already
// running in UTC a local-time encoder would print the same "Z" and pass; this
// one cannot be satisfied by the host's zone.
func TestECSTimeEncoderConvertsToUTC(t *testing.T) {
	pst := time.FixedZone("PST", -8*60*60)
	in := time.Date(2026, 3, 9, 23, 30, 15, 123000000, pst)

	enc := &stringArrayEncoder{}
	ecsTimeEncoder(in, enc)

	require.Len(t, enc.values, 1)
	require.Equal(t, "2026-03-10T07:30:15.123Z", enc.values[0],
		"23:30 PST must render as 07:30 the next day in UTC")
}

// stringArrayEncoder captures what a zapcore time encoder appends.
type stringArrayEncoder struct {
	zapcore.PrimitiveArrayEncoder
	values []string
}

func (e *stringArrayEncoder) AppendString(v string) { e.values = append(e.values, v) }
