package sqlite

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/resolver"
)

func TestTaskQueueUserDataOrderedPages(t *testing.T) {
	t.Parallel()
	// Exercise the real schema with SQLite's default scan order reversed.
	db, err := sql.NewSQLDB(sqlplugin.DbKindMain, &config.SQL{
		PluginName: PluginName, DatabaseName: t.Name(),
		ConnectAttributes: map[string]string{"mode": "memory", "reverse_unordered_selects": "ON"},
	}, resolver.NewNoopResolver(), log.NewNoopLogger(), metrics.NoopMetricsHandler)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	ns := make([]byte, 16)
	for _, name := range []string{"b", "c", "a", "d"} {
		require.NoError(t, db.UpdateTaskQueueUserData(t.Context(), &sqlplugin.UpdateTaskQueueDataRequest{
			NamespaceID: ns, TaskQueueName: name, Data: []byte{1}, DataEncoding: "proto3",
		}))
	}

	req := &sqlplugin.ListTaskQueueUserDataEntriesRequest{NamespaceID: ns, Limit: 2, OrderByName: true}
	var names []string
	for {
		rows, err := db.ListTaskQueueUserDataEntries(t.Context(), req)
		require.NoError(t, err)
		for _, row := range rows {
			names = append(names, row.TaskQueueName)
		}
		if len(rows) < req.Limit {
			break
		}
		req.LastTaskQueueName = rows[len(rows)-1].TaskQueueName
	}
	require.Equal(t, []string{"a", "b", "c", "d"}, names)
}
