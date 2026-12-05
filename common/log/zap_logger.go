package log

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/server/common/log/tag"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

const (
	skipForZapLogger = 3
	// we put a default message when it is empty so that the log can be searchable/filterable
	defaultMsgForEmpty = "none"
	// TODO: once `NewTestLogger` has been removed, move these vars into testlogger.TestLogger

	// Console output (testing.T.Log):
	TestLogFormatEnvVar = "TEMPORAL_TEST_LOG_FORMAT" // "console" (default) or "json"
	TestLogLevelEnvVar  = "TEMPORAL_TEST_LOG_LEVEL"  // min level written to console (default: debug)

	// File output (written once per process to a shared file):
	TestLogFileEnvVar       = "TEMPORAL_TEST_LOG_FILE"        // path to log file; empty disables file logging
	TestLogFileFormatEnvVar = "TEMPORAL_TEST_LOG_FILE_FORMAT" // "json" (default) or "console"
	TestLogFileLevelEnvVar  = "TEMPORAL_TEST_LOG_FILE_LEVEL"  // min level written to file (default: debug)
)

var DefaultZapEncoderConfig = zapcore.EncoderConfig{
	TimeKey:             "ts",
	LevelKey:            "level",
	NameKey:             "logger",
	CallerKey:           zapcore.OmitKey, // we use our own caller
	FunctionKey:         zapcore.OmitKey,
	MessageKey:          "msg",
	StacktraceKey:       "stacktrace",
	LineEnding:          zapcore.DefaultLineEnding,
	EncodeLevel:         zapcore.LowercaseLevelEncoder,
	EncodeTime:          zapcore.ISO8601TimeEncoder,
	EncodeDuration:      zapcore.SecondsDurationEncoder,
	EncodeCaller:        zapcore.ShortCallerEncoder,
	NewReflectedEncoder: newSafeReflectedEncoder,
}

// ecsVersion is the Elastic Common Schema version the "ecs" log format conforms
// to. ECS requires every record to carry it, and consumers key their field
// mappings off it, so it is emitted on every line rather than inferred.
const ecsVersion = "8.11.0"

// ECSZapEncoderConfig renames DefaultZapEncoderConfig's keys to their Elastic
// Common Schema equivalents. Only the names and the timestamp layout change:
// the reflected-field encoder is kept so a panic while serializing one field
// still degrades to a placeholder instead of taking the process down, and the
// caller keys stay omitted because Temporal logs its own caller tag.
var ECSZapEncoderConfig = zapcore.EncoderConfig{
	TimeKey:             "@timestamp",
	LevelKey:            "log.level",
	NameKey:             "log.logger",
	CallerKey:           zapcore.OmitKey, // we use our own caller
	FunctionKey:         zapcore.OmitKey,
	MessageKey:          "message",
	StacktraceKey:       "error.stack_trace",
	LineEnding:          zapcore.DefaultLineEnding,
	EncodeLevel:         zapcore.LowercaseLevelEncoder,
	EncodeTime:          ecsTimeEncoder,
	EncodeDuration:      zapcore.SecondsDurationEncoder,
	EncodeCaller:        zapcore.ShortCallerEncoder,
	NewReflectedEncoder: newSafeReflectedEncoder,
}

// ecsTimeEncoder writes @timestamp as UTC with millisecond precision. ECS asks
// for a UTC RFC 3339 timestamp; zapcore.ISO8601TimeEncoder renders the local
// offset instead, which is valid RFC 3339 but not what ECS consumers expect.
func ecsTimeEncoder(t time.Time, enc zapcore.PrimitiveArrayEncoder) {
	enc.AppendString(t.UTC().Format("2006-01-02T15:04:05.000Z"))
}

// newSafeReflectedEncoder wraps the JSON encoder that zap uses to serialize reflected fields
// (tag.Any/zap.Reflect of arbitrary types) so that a panic while serializing a single log field
// degrades to an error placeholder instead of propagating. Without this, a buggy MarshalJSON or
// similar could crash the process from an otherwise-harmless log line.
//
// NOTE: recover() only catches ordinary panics. It does NOT catch Go *fatal* errors such as
// "concurrent map iteration and map write" (those call runtime.fatal and are unrecoverable), so
// avoid logging values whose maps may be mutated concurrently. Because this encoder is JSON-based
// it only serializes exported fields, which sidesteps the common case of racy unexported maps.
func newSafeReflectedEncoder(w io.Writer) zapcore.ReflectedEncoder {
	enc := json.NewEncoder(w)
	// For consistency with zap's default reflected encoder.
	enc.SetEscapeHTML(false)
	return &safeReflectedEncoder{enc: enc}
}

type safeReflectedEncoder struct {
	enc zapcore.ReflectedEncoder
}

func (e *safeReflectedEncoder) Encode(v any) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic serializing log field: %v", r)
		}
	}()
	return e.enc.Encode(v)
}

type (
	// zapLogger is logger backed up by zap.Logger.
	zapLogger struct {
		zl     *zap.Logger
		skip   int
		baseZl *zap.Logger // original, without tags, for cloning new tagged versions, because Zap doesn't dedupe :(
		tags   []tag.Tag   // my tags, for passing to clones
	}
)

var _ Logger = (*zapLogger)(nil)

// NewTestLogger returns a logger for tests
// Deprecated: Use testlogger.TestLogger instead.
func NewTestLogger() *zapLogger {
	format := os.Getenv(TestLogFormatEnvVar)
	if format == "" {
		format = "console"
	}

	logger := BuildZapLogger(Config{
		Level:       os.Getenv(TestLogLevelEnvVar),
		Format:      format,
		Development: true,
	})

	// Don't include stack traces for warnings during tests. Only include them for logs with level error and above.
	logger = logger.WithOptions(zap.AddStacktrace(zap.ErrorLevel))

	return NewZapLogger(logger)
}

// NewCLILogger returns a logger at debug level and log into STDERR for logging from within CLI tools
func NewCLILogger() *zapLogger {
	return NewZapLogger(buildCLIZapLogger())
}

// NewZapLogger returns a new zap based logger from zap.Logger
func NewZapLogger(zl *zap.Logger) *zapLogger {
	return &zapLogger{
		zl:     zl,
		skip:   skipForZapLogger,
		baseZl: zl,
	}
}

// BuildZapLogger builds and returns a new zap.Logger for this logging configuration
func BuildZapLogger(cfg Config) *zap.Logger {
	return buildZapLogger(cfg, true)
}

func caller(skip int) string {
	_, path, line, ok := runtime.Caller(skip)
	if !ok {
		return ""
	}
	return path + ":" + strconv.Itoa(line)
}

func (l *zapLogger) buildFieldsWithCallAt(tags []tag.Tag) []zap.Field {
	fields := make([]zap.Field, len(tags)+1)
	l.fillFields(tags, fields)
	fields[len(fields)-1] = zap.String(tag.LoggingCallAtKey, caller(l.skip))
	return fields
}

// fillFields fill fields parameter with fields read from tags. Optimized for performance.
func (l *zapLogger) fillFields(tags []tag.Tag, fields []zap.Field) {
	for i, t := range tags {
		if zt, ok := t.(tag.ZapTag); ok {
			fields[i] = zt.Field()
		} else {
			fields[i] = zap.Any(t.Key(), t.Value())
		}
	}
}

func setDefaultMsg(msg string) string {
	if msg == "" {
		return defaultMsgForEmpty
	}
	return msg
}

func (l *zapLogger) Debug(msg string, tags ...tag.Tag) {
	if l.zl.Core().Enabled(zap.DebugLevel) {
		msg = setDefaultMsg(msg)
		fields := l.buildFieldsWithCallAt(tags)
		l.zl.Debug(msg, fields...)
	}
}

func (l *zapLogger) Info(msg string, tags ...tag.Tag) {
	if l.zl.Core().Enabled(zap.InfoLevel) {
		msg = setDefaultMsg(msg)
		fields := l.buildFieldsWithCallAt(tags)
		l.zl.Info(msg, fields...)
	}
}

func (l *zapLogger) Warn(msg string, tags ...tag.Tag) {
	if l.zl.Core().Enabled(zap.WarnLevel) {
		msg = setDefaultMsg(msg)
		fields := l.buildFieldsWithCallAt(tags)
		l.zl.Warn(msg, fields...)
	}
}

func (l *zapLogger) Error(msg string, tags ...tag.Tag) {
	if l.zl.Core().Enabled(zap.ErrorLevel) {
		msg = setDefaultMsg(msg)
		fields := l.buildFieldsWithCallAt(tags)
		l.zl.Error(msg, fields...)
	}
}

func (l *zapLogger) DPanic(msg string, tags ...tag.Tag) {
	if l.zl.Core().Enabled(zap.DPanicLevel) {
		msg = setDefaultMsg(msg)
		fields := l.buildFieldsWithCallAt(tags)
		l.zl.DPanic(msg, fields...)
	}
}

func (l *zapLogger) Panic(msg string, tags ...tag.Tag) {
	if l.zl.Core().Enabled(zap.PanicLevel) {
		msg = setDefaultMsg(msg)
		fields := l.buildFieldsWithCallAt(tags)
		l.zl.Panic(msg, fields...)
	}
}

func (l *zapLogger) Fatal(msg string, tags ...tag.Tag) {
	if l.zl.Core().Enabled(zap.FatalLevel) {
		msg = setDefaultMsg(msg)
		fields := l.buildFieldsWithCallAt(tags)
		l.zl.Fatal(msg, fields...)
	}
}

// With() handles the provided tags as "upserts", replacing any matching keys with new values.
// Note that we distinguish between the following two seemingly identical lines:
//
//	logger.With(logger, tag.String("foo", "bar")).Info("msg")
//	logger.Info("msg", tag.String("foo", "bar")
//
// by deduping "foo" against any existing "foo" tags *only in the former*
func (l *zapLogger) With(tags ...tag.Tag) Logger {
	cloneTags := mergeTags(l.tags, tags)
	if l.baseZl == nil {
		l.baseZl = l.zl
	}
	return l.cloneWithTags(cloneTags)
}

func (l *zapLogger) cloneWithTags(tags []tag.Tag) Logger {
	fields := make([]zap.Field, len(tags))
	l.fillFields(tags, fields)
	zl := l.baseZl.With(fields...)
	return &zapLogger{
		zl:     zl,
		skip:   l.skip,
		baseZl: l.baseZl,
		tags:   tags,
	}
}

func (l *zapLogger) Skip(extraSkip int) Logger {
	return &zapLogger{
		zl:     l.zl,
		skip:   l.skip + extraSkip,
		baseZl: l.baseZl,
		tags:   l.tags,
	}
}

func mergeTags(oldTags, newTags []tag.Tag) (outTags []tag.Tag) {
	// Even if oldTags empty, we don't just return newTags because we need to de-dupe it.
	outTags = slices.Clone(oldTags)
	for _, t := range newTags {
		if i := slices.IndexFunc(outTags, func(ti tag.Tag) bool {
			return ti.Key() == t.Key()
		}); i >= 0 {
			outTags[i] = t
		} else {
			outTags = append(outTags, t)
		}
	}
	return outTags
}

func buildZapLogger(cfg Config, disableCaller bool) *zap.Logger {
	encodeConfig := DefaultZapEncoderConfig
	if disableCaller {
		encodeConfig.CallerKey = zapcore.OmitKey
		encodeConfig.EncodeCaller = nil
	}

	outputPath := "stderr"
	if len(cfg.OutputFile) > 0 {
		outputPath = cfg.OutputFile
	}
	if cfg.Stdout {
		outputPath = "stdout"
	}
	encoding := "json"
	switch cfg.Format {
	case "console":
		encoding = "console"
	case "ecs":
		// Still JSON on the wire; only the field names differ.
		encodeConfig = ecsEncoderConfig(disableCaller)
	default:
		// "json" or unset: keep the default JSON encoder config.
	}
	config := zap.Config{
		Level:            zap.NewAtomicLevelAt(ParseZapLevel(cfg.Level)),
		Development:      cfg.Development,
		Sampling:         nil,
		Encoding:         encoding,
		EncoderConfig:    encodeConfig,
		OutputPaths:      []string{outputPath},
		ErrorOutputPaths: []string{outputPath},
		DisableCaller:    disableCaller,
	}
	var opts []zap.Option
	if cfg.Format == "ecs" {
		opts = append(opts, zap.Fields(zap.String("ecs.version", ecsVersion)))
	}
	logger, _ := config.Build(opts...)
	return logger
}

// ecsEncoderConfig returns the ECS encoder config, honouring disableCaller the
// same way buildZapLogger does for the default config.
func ecsEncoderConfig(disableCaller bool) zapcore.EncoderConfig {
	cfg := ECSZapEncoderConfig
	if disableCaller {
		cfg.CallerKey = zapcore.OmitKey
		cfg.EncodeCaller = nil
	}
	return cfg
}

func buildCLIZapLogger() *zap.Logger {
	encodeConfig := zapcore.EncoderConfig{
		TimeKey:        "ts",
		LevelKey:       "level",
		NameKey:        "logger",
		CallerKey:      zapcore.OmitKey, // we use our own caller
		FunctionKey:    zapcore.OmitKey,
		MessageKey:     "msg",
		StacktraceKey:  "stacktrace",
		LineEnding:     zapcore.DefaultLineEnding,
		EncodeLevel:    zapcore.CapitalColorLevelEncoder,
		EncodeTime:     zapcore.ISO8601TimeEncoder,
		EncodeDuration: zapcore.SecondsDurationEncoder,
		EncodeCaller:   nil,
	}

	config := zap.Config{
		Level:             zap.NewAtomicLevelAt(zap.DebugLevel),
		Development:       false,
		DisableStacktrace: os.Getenv("TEMPORAL_CLI_SHOW_STACKS") == "",
		Sampling:          nil,
		Encoding:          "console",
		EncoderConfig:     encodeConfig,
		OutputPaths:       []string{"stderr"},
		ErrorOutputPaths:  []string{"stderr"},
		DisableCaller:     true,
	}
	logger, _ := config.Build()
	return logger
}

func ParseZapLevel(level string) zapcore.Level {
	switch strings.ToLower(level) {
	case "debug":
		return zap.DebugLevel
	case "info":
		return zap.InfoLevel
	case "warn":
		return zap.WarnLevel
	case "error":
		return zap.ErrorLevel
	case "dpanic":
		return zap.DPanicLevel
	case "panic":
		return zap.PanicLevel
	case "fatal":
		return zap.FatalLevel
	default:
		return zap.InfoLevel
	}
}
