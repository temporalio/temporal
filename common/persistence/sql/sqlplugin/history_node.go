package sqlplugin

import (
	"context"
	"database/sql"

	"go.temporal.io/server/common/primitives"
)

type (
	// HistoryNodeRow represents a row in history_node table
	HistoryNodeRow struct {
		ShardID      int32
		TreeID       primitives.UUID
		BranchID     primitives.UUID
		NodeID       int64
		PrevTxnID    int64
		TxnID        int64
		Data         []byte
		DataEncoding string
		// DataSize is the length of Data in bytes. It is only set by a DataSizeOnly select, which
		// leaves Data and DataEncoding empty.
		DataSize int64
	}

	// HistoryNodeSelectFilter contains the column names within history_node table that
	// can be used to filter results through a WHERE clause
	HistoryNodeSelectFilter struct {
		ShardID      int32
		TreeID       primitives.UUID
		BranchID     primitives.UUID
		MinNodeID    int64
		MinTxnID     int64
		MaxNodeID    int64
		MaxTxnID     int64
		PageSize     int
		MetadataOnly bool
		// DataSizeOnly selects node_id, prev_txn_id, txn_id and the size of data instead of data itself,
		// in the same order as the full select, so a caller can see how many rows fit a byte budget.
		DataSizeOnly bool
		ReverseOrder bool
	}

	// HistoryNodeDeleteFilter contains the column names within history_node table that
	// can be used to filter results through a WHERE clause
	HistoryNodeDeleteFilter struct {
		ShardID   int32
		TreeID    primitives.UUID
		BranchID  primitives.UUID
		MinNodeID int64
	}

	// HistoryNode is the SQL persistence interface for history nodes
	HistoryNode interface {
		InsertIntoHistoryNode(ctx context.Context, row *HistoryNodeRow) (sql.Result, error)
		DeleteFromHistoryNode(ctx context.Context, row *HistoryNodeRow) (sql.Result, error)
		RangeSelectFromHistoryNode(ctx context.Context, filter HistoryNodeSelectFilter) ([]HistoryNodeRow, error)
		RangeDeleteFromHistoryNode(ctx context.Context, filter HistoryNodeDeleteFilter) (sql.Result, error)
	}
)
