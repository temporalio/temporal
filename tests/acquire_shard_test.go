package tests

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/testx/failpoint"
)

var updateShardKey = faultinjection.FailpointWrapper(config.ShardStoreName, "UpdateShard").Before()

// AcquireShardSuite tests shard acquisition while persistence is blocked.
// It starts a dedicated single-shard cluster with a custom logRecorder to
// capture the shard-acquisition log messages.
type AcquireShardSuite struct {
	parallelsuite.Suite[*AcquireShardSuite]
}

func TestAcquireShardSuite(t *testing.T) {
	parallelsuite.Run(t, &AcquireShardSuite{})
}

// logRecord represents a call to Info or Error.
type logRecord struct {
	msg  string
	tags []tag.Tag
}

// logRecorder records log messages to a channel so tests can assert on them.
type logRecorder struct {
	log.Logger
	logs chan logRecord
}

// newLogRecorder creates a new log recorder. It records all the logs to the given channel.
func newLogRecorder(logs chan logRecord) *logRecorder {
	return &logRecorder{
		Logger: log.NewTestLogger(),
		logs:   logs,
	}
}

// Info records the info message.
func (r *logRecorder) Info(msg string, tags ...tag.Tag) {
	r.Logger.Info(msg, tags...)
	r.record(msg, tags...)
}

// Error records the error message.
func (r *logRecorder) Error(msg string, tags ...tag.Tag) {
	r.Logger.Error(msg, tags...)
	r.record(msg, tags...)
}

// Fatal downgrades fatal calls so that cluster-teardown fatals from other
// components do not abort the test process.
func (r *logRecorder) Fatal(msg string, tags ...tag.Tag) {
	r.Logger.Error("FATAL: "+msg, tags...)
}

// record sends a logRecord to the logs channel. If there is no active receiver, the logRecord will be dropped.
func (r *logRecorder) record(msg string, tags ...tag.Tag) {
	select {
	case r.logs <- logRecord{
		msg:  msg,
		tags: tags,
	}:
	default:
		r.Warn("failed to deliver log message to listener: " + msg)
	}
}

// newEnv builds a logs channel + logRecorder and starts a dedicated single-shard
// cluster wired to that recorder with the given fault injection option. The
// cluster is torn down automatically via t.Cleanup inside NewEnv.
func (s *AcquireShardSuite) newEnv(faultOpt testcore.TestOption) chan logRecord {
	// Server startup happens when the cluster is created, but the test doesn't
	// listen on the log channel until afterward. So the buffer needs to be big
	// enough to hold all server-startup logs, which are currently about 190 lines.
	logs := make(chan logRecord, 2000)
	testcore.NewEnv(
		s.T(),
		testcore.WithLogger(newLogRecorder(logs)),
		testcore.WithHistoryShardCount(1),
		faultOpt,
	)
	return logs
}

// TestBlockedUpdateShard_AcquiresAfterRelease verifies that the shard is not
// acquired while UpdateShard is blocked, and that it is acquired after release.
// Shard acquisition logs "Acquired shard" only after UpdateShard returns.
func (s *AcquireShardSuite) TestBlockedUpdateShard_AcquiresAfterRelease() {
	var updateShard *failpoint.Failpoint[error]
	var waitUpdateShard func(context.Context) error

	// s.newEnv(...) appends testcore.WithHistoryShardCount(1) to force history
	// to have a single shard.
	logs := s.newEnv(testcore.WithFailpoint(updateShardKey, func(fp *failpoint.Failpoint[error]) {
		waitUpdateShard = fp.Block().WaitBlocked
		updateShard = fp
	}))

	// The cluster has one shard, so one UpdateShard call blocks.
	ctx, cancel := context.WithTimeout(s.Context(), time.Second*10)
	defer cancel()
	s.NoError(waitUpdateShard(ctx))
	s.EqualValues(1, updateShard.TotalFires())

	// Check the logs written so far, ensuring we cannot yet acquire the shard
	// while UpdateShard has not returned.
	for range len(logs) {
		record := s.Rcv(logs)
		s.NotContains(strings.ToLower(record.msg), "acquired shard",
			"shard was acquired while UpdateShard was blocked")
	}

	updateShard.Disable()

	// Now verify that the shard is successfully acquired.
	for {
		record := s.Rcv(logs)
		if strings.Contains(strings.ToLower(record.msg), "acquired shard") {
			return
		}
	}
}
