package sql

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
)

func TestRowsWithinBytes(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		dataSizes     []int64
		pageSizeBytes int
		want          int
	}{
		{name: "no rows", pageSizeBytes: 100, want: 0},
		{name: "all rows fit", dataSizes: []int64{40, 40}, pageSizeBytes: 100, want: 2},
		{name: "rows fill the limit exactly", dataSizes: []int64{60, 40, 1}, pageSizeBytes: 100, want: 2},
		{name: "stops before the row that goes over the limit", dataSizes: []int64{60, 41, 1}, pageSizeBytes: 100, want: 1},
		{name: "first row larger than the limit is returned on its own", dataSizes: []int64{500, 10}, pageSizeBytes: 100, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rows := make([]sqlplugin.HistoryNodeRow, len(tc.dataSizes))
			for index, dataSize := range tc.dataSizes {
				rows[index].DataSize = dataSize
			}
			require.Equal(t, tc.want, rowsWithinBytes(rows, tc.pageSizeBytes))
		})
	}
}
