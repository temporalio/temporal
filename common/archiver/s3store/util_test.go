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

func TestConstructTimeBasedSearchKey(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		time      string
		precision string
		expected  string
	}{
		{
			name:      "utc",
			time:      "2020-01-21T16:16:11Z",
			precision: PrecisionHour,
			expected:  "path/namespaceID/visibility/primaryIndexKey/primaryIndexValue/secondaryIndexType/2020-01-21T16",
		},
		{
			name:      "offset is converted to utc",
			time:      "2020-01-21T18:16:11+02:00",
			precision: PrecisionHour,
			expected:  "path/namespaceID/visibility/primaryIndexKey/primaryIndexValue/secondaryIndexType/2020-01-21T16",
		},
		{
			name:      "offset crosses a day boundary",
			time:      "2020-01-22T01:00:00+02:00",
			precision: PrecisionDay,
			expected:  "path/namespaceID/visibility/primaryIndexKey/primaryIndexValue/secondaryIndexType/2020-01-21T",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			searchTime, err := time.Parse(time.RFC3339, tc.time)
			require.NoError(t, err)
			require.Equal(
				t,
				tc.expected,
				constructTimeBasedSearchKey(
					"/path",
					"namespaceID",
					"primaryIndexKey",
					"primaryIndexValue",
					"secondaryIndexType",
					searchTime,
					tc.precision,
				),
			)
		})
	}
}
