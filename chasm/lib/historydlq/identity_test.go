package historydlq

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestEntryKeyStableIdentity(t *testing.T) {
	t.Parallel()
	req := testRequest()
	id, err := EntryKey(req.Queue, req.SourceTaskIdentity)
	require.NoError(t, err)
	retryID, err := EntryKey(req.Queue, req.SourceTaskIdentity)
	require.NoError(t, err)
	require.Equal(t, id, retryID)
	changes := map[string]func(*EnqueueRequest){
		"category":         func(r *EnqueueRequest) { r.Queue.CategoryID++ },
		"source":           func(r *EnqueueRequest) { r.Queue.SourceCluster += "x" },
		"target":           func(r *EnqueueRequest) { r.Queue.TargetCluster += "x" },
		"source shard":     func(r *EnqueueRequest) { r.SourceTaskIdentity.SourceShardID++ },
		"task":             func(r *EnqueueRequest) { r.SourceTaskIdentity.TaskID++ },
		"tuple boundaries": func(r *EnqueueRequest) { r.Queue.SourceCluster = "sour"; r.Queue.TargetCluster = "cetarget" },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			changed := req
			change(&changed)
			other, err := EntryKey(changed.Queue, changed.SourceTaskIdentity)
			require.NoError(t, err)
			require.NotEqual(t, id, other)
		})
	}
}

func TestSegmentBusinessIDAndEntryKey(t *testing.T) {
	t.Parallel()
	req := testRequest()
	segmentID, err := SegmentBusinessID(req.Queue)
	require.NoError(t, err)
	require.Equal(t, "historydlq:segment:v0:977cb5a3e38019336f18d1b6112e4a3eed74fe7ce1a899201c1122c616a5aca1", segmentID)
	entryKey, err := EntryKey(req.Queue, req.SourceTaskIdentity)
	require.NoError(t, err)
	require.Equal(t, "4a76d13b0b77cdd05d1b1197dcd6dcdd560b5984e9e1b047635b1e146578e1bb", entryKey)

	changed := req
	changed.SourceTaskIdentity.TaskID++
	unchangedSegmentID, err := SegmentBusinessID(changed.Queue)
	require.NoError(t, err)
	require.Equal(t, segmentID, unchangedSegmentID)
	otherEntryKey, err := EntryKey(changed.Queue, changed.SourceTaskIdentity)
	require.NoError(t, err)
	require.NotEqual(t, entryKey, otherEntryKey)
}

func TestSegmentBusinessIDByQueue(t *testing.T) {
	t.Parallel()
	queue := testRequest().Queue
	baseID, err := SegmentBusinessID(queue)
	require.NoError(t, err)
	for name, change := range map[string]func(*QueueKey){
		"category":         func(q *QueueKey) { q.CategoryID++ },
		"source cluster":   func(q *QueueKey) { q.SourceCluster += "-other" },
		"target cluster":   func(q *QueueKey) { q.TargetCluster += "-other" },
		"tuple boundaries": func(q *QueueKey) { q.SourceCluster = "sour"; q.TargetCluster = "cetarget" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			changed := queue
			change(&changed)
			changedID, err := SegmentBusinessID(changed)
			require.NoError(t, err)
			require.NotEqual(t, baseID, changedID)
		})
	}
}

func TestMessageID(t *testing.T) {
	t.Parallel()
	epoch := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	req := testRequest()
	for _, tc := range []struct {
		name             string
		offset           time.Duration
		wantMilliseconds int64
	}{
		{"epoch", 0, 0},
		{"next millisecond", time.Millisecond, 1},
		{"sub-millisecond precision", 1234*time.Millisecond + 999999*time.Nanosecond, 1234},
		{"last timestamp", time.Duration((1<<41)-1) * time.Millisecond, (1 << 41) - 1},
		{"last nanosecond", time.Duration(1<<41)*time.Millisecond - time.Nanosecond, (1 << 41) - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			id, err := messageID(req.Queue, req.SourceTaskIdentity, epoch.Add(tc.offset))
			require.NoError(t, err)
			// The fixture's SHA-256 suffix is 0x6578e1bb; its low 20 bits are 582075.
			require.Equal(t, (tc.wantMilliseconds<<20)|int64(582075), id)
			require.GreaterOrEqual(t, id, int64(0))
			require.Less(t, id, int64(1<<61))
			require.Equal(t, tc.wantMilliseconds, (id>>20)&((1<<41)-1))
			require.Equal(t, int64(582075), id&((1<<20)-1))
		})
	}
	for _, tc := range []struct {
		name       string
		enqueuedAt time.Time
	}{
		{"before epoch", epoch.Add(-time.Nanosecond)},
		{"timestamp overflow", epoch.Add(time.Duration(1<<41) * time.Millisecond)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			id, err := messageID(req.Queue, req.SourceTaskIdentity, tc.enqueuedAt)
			require.Error(t, err)
			require.Zero(t, id)
		})
	}
}

func TestIdentityRequiresQueueAndPersistedTask(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		change       func(*EnqueueRequest)
		invalidQueue bool
	}{
		{"category", func(req *EnqueueRequest) { req.Queue.CategoryID = 0 }, true},
		{"source", func(req *EnqueueRequest) { req.Queue.SourceCluster = "" }, true},
		{"target", func(req *EnqueueRequest) { req.Queue.TargetCluster = "" }, true},
		{"source shard", func(req *EnqueueRequest) { req.SourceTaskIdentity.SourceShardID = 0 }, false},
		{"task", func(req *EnqueueRequest) { req.SourceTaskIdentity.TaskID = 0 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := testRequest()
			tc.change(&req)
			key, err := EntryKey(req.Queue, req.SourceTaskIdentity)
			require.Error(t, err)
			require.Empty(t, key)
			id, err := SegmentBusinessID(req.Queue)
			if tc.invalidQueue {
				require.Error(t, err)
				require.Empty(t, id)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
