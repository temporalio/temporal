package historydlq

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSegmentBusinessID(t *testing.T) {
	t.Parallel()
	id, err := SegmentBusinessID(testEnqueueRequest().Queue)
	require.NoError(t, err)
	require.Equal(t, "historydlq:1:source:target:0", id)
}

func TestSegmentBusinessIDByQueue(t *testing.T) {
	t.Parallel()
	queue := testEnqueueRequest().Queue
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

func TestSegmentBusinessIDEscapesClusterNames(t *testing.T) {
	t.Parallel()
	sourceWithDelimiter, err := SegmentBusinessID(QueueKey{CategoryID: 1, SourceCluster: "us:east", TargetCluster: "west"})
	require.NoError(t, err)
	require.Equal(t, "historydlq:1:us%3Aeast:west:0", sourceWithDelimiter)
	targetWithDelimiter, err := SegmentBusinessID(QueueKey{CategoryID: 1, SourceCluster: "us", TargetCluster: "east:west"})
	require.NoError(t, err)
	require.Equal(t, "historydlq:1:us:east%3Awest:0", targetWithDelimiter)

	unchanged, err := SegmentBusinessID(QueueKey{CategoryID: 1, SourceCluster: "us-east-1", TargetCluster: "us_west.2"})
	require.NoError(t, err)
	require.Equal(t, "historydlq:1:us-east-1:us_west.2:0", unchanged)
}

func TestSegmentBusinessIDRequiresQueue(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*QueueKey){
		"category": func(q *QueueKey) { q.CategoryID = 0 },
		"source":   func(q *QueueKey) { q.SourceCluster = "" },
		"target":   func(q *QueueKey) { q.TargetCluster = "" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := testEnqueueRequest().Queue
			change(&queue)
			id, err := SegmentBusinessID(queue)
			require.Error(t, err)
			require.Empty(t, id)
		})
	}
}
