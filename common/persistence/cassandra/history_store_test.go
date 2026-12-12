package cassandra

import (
	"context"
	"slices"
	"strconv"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
	"go.temporal.io/server/common/persistence/serialization"
)

type historyNodeKey struct {
	nodeID        int64
	transactionID int64
}

func TestReadHistoryBranch_PageSizeBytes(t *testing.T) {
	t.Parallel()

	// Node 3 has two versions. A page never splits the versions of a node.
	rows := []fakeHistoryNodeRow{
		{nodeID: 1, transactionID: 10, dataSize: 100},
		{nodeID: 2, transactionID: 20, dataSize: 100},
		{nodeID: 3, transactionID: 31, dataSize: 60},
		{nodeID: 3, transactionID: 30, dataSize: 60},
		{nodeID: 4, transactionID: 40, dataSize: 300},
		{nodeID: 5, transactionID: 50, dataSize: 50},
		{nodeID: 6, transactionID: 60, dataSize: 50},
	}

	type pageLimit struct {
		pageSize      int
		pageSizeBytes int
	}
	testCases := []struct {
		name         string
		reverseOrder bool
		// limits holds the limits of each read. Reads past its end reuse the last limits.
		limits []pageLimit
		want   [][]historyNodeKey
	}{
		{
			name:   "forward pages fill up to the byte limit",
			limits: []pageLimit{{pageSize: 100, pageSizeBytes: 250}},
			want: [][]historyNodeKey{
				{{1, 10}, {2, 20}},
				{{3, 31}, {3, 30}},
				{{4, 40}},
				{{5, 50}, {6, 60}},
			},
		},
		{
			name:         "reverse pages fill up to the byte limit",
			reverseOrder: true,
			limits:       []pageLimit{{pageSize: 100, pageSizeBytes: 250}},
			want: [][]historyNodeKey{
				{{6, 60}, {5, 50}},
				{{4, 40}},
				{{3, 30}, {3, 31}, {2, 20}},
				{{1, 10}},
			},
		},
		{
			name:   "page size caps the number of nodes",
			limits: []pageLimit{{pageSize: 2, pageSizeBytes: 10000}},
			want: [][]historyNodeKey{
				{{1, 10}, {2, 20}},
				{{3, 31}, {3, 30}, {4, 40}},
				{{5, 50}, {6, 60}},
			},
		},
		{
			name:   "read without byte limit continues a byte limited read",
			limits: []pageLimit{{pageSize: 100, pageSizeBytes: 250}, {pageSize: 3}},
			want: [][]historyNodeKey{
				{{1, 10}, {2, 20}},
				{{3, 31}, {3, 30}, {4, 40}},
				{{5, 50}, {6, 60}},
			},
		},
		{
			name:   "byte limited read continues a read without byte limit",
			limits: []pageLimit{{pageSize: 2}, {pageSize: 100, pageSizeBytes: 250}},
			want: [][]historyNodeKey{
				{{1, 10}, {2, 20}},
				{{3, 31}, {3, 30}},
				{{4, 40}},
				{{5, 50}, {6, 60}},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			session := &fakeHistoryNodeSession{rows: rows}
			store := NewHistoryStore(session, serialization.NewSerializer())
			branchID := uuid.NewString()
			branchToken, err := store.NewHistoryBranch("", "", "", uuid.NewString(), &branchID, nil, 0, 0, 0)
			require.NoError(t, err)

			var pages [][]historyNodeKey
			var token []byte
			for call := 0; call == 0 || len(token) > 0; call++ {
				limit := tc.limits[min(call, len(tc.limits)-1)]
				session.maxFetchSize = 0
				resp, err := store.ReadHistoryBranch(context.Background(), &p.InternalReadHistoryBranchRequest{
					BranchToken:   branchToken,
					BranchID:      branchID,
					MinNodeID:     1,
					MaxNodeID:     7,
					PageSize:      limit.pageSize,
					PageSizeBytes: limit.pageSizeBytes,
					NextPageToken: token,
					ReverseOrder:  tc.reverseOrder,
				})
				require.NoError(t, err)
				if limit.pageSizeBytes > 0 {
					require.LessOrEqual(t, session.maxFetchSize, byteLimitedFetchSize)
				}
				var page []historyNodeKey
				for _, node := range resp.Nodes {
					page = append(page, historyNodeKey{nodeID: node.NodeID, transactionID: node.TransactionID})
				}
				pages = append(pages, page)
				token = resp.NextPageToken
			}
			require.Equal(t, tc.want, pages)
		})
	}
}

func TestHistoryPageToken(t *testing.T) {
	t.Parallel()

	pageState := []byte("page-state")
	testCases := []struct {
		name  string
		token historyPageToken
	}{
		{name: "empty", token: historyPageToken{}},
		{name: "resume node", token: historyPageToken{ResumeNodeID: 7}},
		{name: "resume node and page state", token: historyPageToken{ResumeNodeID: 7, PageState: pageState}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			data, err := encodeHistoryPageToken(tc.token)
			require.NoError(t, err)
			token, err := decodeHistoryPageToken(data)
			require.NoError(t, err)
			require.Equal(t, tc.token, token)
		})
	}

	t.Run("page state only is stored as is", func(t *testing.T) {
		t.Parallel()
		data, err := encodeHistoryPageToken(historyPageToken{PageState: pageState})
		require.NoError(t, err)
		require.Equal(t, pageState, data)
		token, err := decodeHistoryPageToken(pageState)
		require.NoError(t, err)
		require.Equal(t, historyPageToken{PageState: pageState}, token)
	})
}

// fakeHistoryNodeRow is a history_node row. Its data is dataSize bytes long.
type fakeHistoryNodeRow struct {
	nodeID        int64
	transactionID int64
	dataSize      int
}

// fakeHistoryNodeSession serves the history node read queries from rows, which are in the clustering order of
// the history_node table. The methods it does not implement panic.
type fakeHistoryNodeSession struct {
	gocql.Session
	rows []fakeHistoryNodeRow
	// maxFetchSize is the largest page size of the queries the session executed.
	maxFetchSize int
}

func (s *fakeHistoryNodeSession) Query(stmt string, values ...any) gocql.Query {
	return &fakeHistoryNodeQuery{
		session:   s,
		reverse:   stmt == v2templateReadHistoryNodeReverse,
		minNodeID: values[2].(int64),
		maxNodeID: values[3].(int64),
	}
}

// fakeHistoryNodeQuery pages like the driver. Each Iter returns one fetch of at most pageSize rows, with a
// page state that resumes after the last row of the fetch.
type fakeHistoryNodeQuery struct {
	gocql.Query
	session   *fakeHistoryNodeSession
	reverse   bool
	minNodeID int64
	maxNodeID int64
	pageSize  int
	pageState []byte
}

func (q *fakeHistoryNodeQuery) WithContext(context.Context) gocql.Query {
	return q
}

func (q *fakeHistoryNodeQuery) PageSize(pageSize int) gocql.Query {
	query := *q
	query.pageSize = pageSize
	return &query
}

func (q *fakeHistoryNodeQuery) PageState(pageState []byte) gocql.Query {
	query := *q
	query.pageState = pageState
	return &query
}

func (q *fakeHistoryNodeQuery) Iter() gocql.Iter {
	q.session.maxFetchSize = max(q.session.maxFetchSize, q.pageSize)

	var rows []fakeHistoryNodeRow
	for _, row := range q.session.rows {
		if row.nodeID >= q.minNodeID && row.nodeID < q.maxNodeID {
			rows = append(rows, row)
		}
	}
	if q.reverse {
		slices.Reverse(rows)
	}
	offset := 0
	if len(q.pageState) > 0 {
		offset, _ = strconv.Atoi(string(q.pageState))
	}
	end := min(offset+q.pageSize, len(rows))
	iter := &fakeHistoryNodeIter{rows: rows[offset:end]}
	if end < len(rows) {
		iter.pageState = []byte(strconv.Itoa(end))
	}
	return iter
}

type fakeHistoryNodeIter struct {
	gocql.Iter
	rows      []fakeHistoryNodeRow
	pageState []byte
}

func (i *fakeHistoryNodeIter) MapScan(message map[string]any) bool {
	if len(i.rows) == 0 {
		return false
	}
	row := i.rows[0]
	i.rows = i.rows[1:]
	message["node_id"] = row.nodeID
	message["prev_txn_id"] = int64(0)
	message["txn_id"] = row.transactionID
	message["data"] = make([]byte, row.dataSize)
	message["data_encoding"] = enumspb.ENCODING_TYPE_PROTO3.String()
	return true
}

func (i *fakeHistoryNodeIter) PageState() []byte {
	return i.pageState
}

func (i *fakeHistoryNodeIter) Close() error {
	return nil
}
