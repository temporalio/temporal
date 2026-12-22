package s3store

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConstructVisibilitySearchPrefix(t *testing.T) {
	t.Parallel()
	assert.Equal(
		t,
		"path/namespaceID/visibility", constructVisibilitySearchPrefix(
			"path",
			"namespaceID",
		),
	)
}

func TestConstructIndexedVisibilitySearchPrefix(t *testing.T) {
	t.Parallel()
	assert.Equal(
		t,
		"path/namespaceID/visibility/primaryIndexKey/primaryIndexValue/secondaryIndexType", constructIndexedVisibilitySearchPrefix(
			"/path",
			"namespaceID",
			"primaryIndexKey",
			"primaryIndexValue",
			"secondaryIndexType",
		),
	)
}

func TestConstructTimeBasedSearchKey_ConvertsOffsetToUTC(t *testing.T) {
	t.Parallel()
	utc, err := time.Parse(time.RFC3339, "2026-12-22T08:44:38Z")
	require.NoError(t, err)
	sameInstant, err := time.Parse(time.RFC3339, "2026-12-22T17:44:38+09:00")
	require.NoError(t, err)
	nineHoursEarlier, err := time.Parse(time.RFC3339, "2026-12-22T08:44:38+09:00")
	require.NoError(t, err)

	key := func(ts time.Time, precision string) string {
		return constructTimeBasedSearchKey("path", "namespaceID", primaryIndexKeyWorkflowID, "wf1", secondaryIndexKeyCloseTimeout, ts, precision)
	}
	for _, precision := range []string{PrecisionDay, PrecisionHour, PrecisionMinute, PrecisionSecond} {
		require.Equal(t, key(utc, precision), key(sameInstant, precision), precision)
		if precision != PrecisionDay {
			require.NotEqual(t, key(utc, precision), key(nineHoursEarlier, precision), precision)
		}
	}
	require.Equal(t, "path/namespaceID/visibility/workflowID/wf1/closeTimeout/2026-12-22T08:44:38", key(sameInstant, PrecisionSecond))
	// A day boundary in the query's zone is a different UTC day.
	midnightTokyo, err := time.Parse(time.RFC3339, "2026-12-22T00:00:00+09:00")
	require.NoError(t, err)
	require.Equal(t, "path/namespaceID/visibility/workflowID/wf1/closeTimeout/2026-12-21T", key(midnightTokyo, PrecisionDay))
}
