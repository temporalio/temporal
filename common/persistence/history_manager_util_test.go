package persistence_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/common/log"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.uber.org/mock/gomock"
)

// TestValidateBatchEmpty covers the empty-batch case. readHistoryBranch and
// readHistoryBranchReverse already guard it with errEmptyEvents before their own first/last
// event assignments; ValidateBatch must do the same rather than panicking on batch[0].
func TestValidateBatchEmpty(t *testing.T) {
	logger := log.NewNoopLogger()
	branchToken := []byte("branch-token")

	t.Run("nil batch returns data loss, does not panic", func(t *testing.T) {
		var err error
		require.NotPanics(t, func() {
			err = p.ValidateBatch(nil, branchToken, 0, logger)
		})
		var dataLossErr *serviceerror.DataLoss
		require.ErrorAs(t, err, &dataLossErr)
		require.Contains(t, err.Error(), "empty events")
	})

	t.Run("a valid contiguous batch is still accepted", func(t *testing.T) {
		// Guards against the empty-batch check over-triggering.
		batch := []*historyspb.StrippedHistoryEvent{
			{EventId: 1, Version: 100},
			{EventId: 2, Version: 100},
		}
		require.NoError(t, p.ValidateBatch(batch, branchToken, 0, logger))
	})

	t.Run("zero-length blob deserializes silently, then must not panic", func(t *testing.T) {
		// A zero-length blob is a *valid* proto encoding of "no events", and
		// DeserializeStrippedEvents returns (nil, nil) for it — no error. So an empty batch
		// reaches ValidateBatch with nothing upstream having flagged a problem.
		events, err := serialization.NewSerializer().DeserializeStrippedEvents(&commonpb.DataBlob{
			Data:         []byte{},
			EncodingType: enumspb.ENCODING_TYPE_PROTO3,
		})
		require.NoError(t, err, "zero-length blob must deserialize without error")
		require.Empty(t, events, "and must yield zero events")

		var verr error
		require.NotPanics(t, func() {
			verr = p.ValidateBatch(events, branchToken, 0, logger)
		})
		var dataLossErr *serviceerror.DataLoss
		require.ErrorAs(t, verr, &dataLossErr)
	})
}

func TestReadFullPageEvents_PageSizeBytes(t *testing.T) {
	// Each response holds one event of 10 bytes, except where a case says otherwise.
	page := func(eventID int64, nextPageToken string) *p.ReadHistoryBranchResponse {
		return &p.ReadHistoryBranchResponse{
			HistoryEvents: []*historypb.HistoryEvent{{EventId: eventID}},
			NextPageToken: []byte(nextPageToken),
			Size:          10,
		}
	}

	for _, tc := range []struct {
		name          string
		pageSize      int
		pageSizeBytes int
		responses     []*p.ReadHistoryBranchResponse
		wantEventIDs  []int64
		wantToken     string
	}{
		{
			name:          "byte limit ends the page at the first response with history",
			pageSize:      3,
			pageSizeBytes: 100,
			responses:     []*p.ReadHistoryBranchResponse{page(1, "token-1")},
			wantEventIDs:  []int64{1},
			wantToken:     "token-1",
		},
		{
			name:          "byte limit reads past a response without history",
			pageSize:      3,
			pageSizeBytes: 100,
			responses:     []*p.ReadHistoryBranchResponse{{NextPageToken: []byte("token-1")}, page(1, "token-2")},
			wantEventIDs:  []int64{1},
			wantToken:     "token-2",
		},
		{
			name:          "byte limit without page size",
			pageSize:      0,
			pageSizeBytes: 100,
			responses:     []*p.ReadHistoryBranchResponse{page(1, "token-1")},
			wantEventIDs:  []int64{1},
			wantToken:     "token-1",
		},
		{
			name:         "no byte limit reads until the page size is reached",
			pageSize:     3,
			responses:    []*p.ReadHistoryBranchResponse{page(1, "token-1"), page(2, "token-2"), page(3, "token-3")},
			wantEventIDs: []int64{1, 2, 3},
			wantToken:    "token-3",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executionManager := p.NewMockExecutionManager(gomock.NewController(t))
			for _, response := range tc.responses {
				executionManager.EXPECT().ReadHistoryBranch(gomock.Any(), gomock.Any()).Return(response, nil)
			}

			events, size, token, err := p.ReadFullPageEvents(context.Background(), executionManager, &p.ReadHistoryBranchRequest{
				PageSize:      tc.pageSize,
				PageSizeBytes: tc.pageSizeBytes,
			})
			require.NoError(t, err)
			var eventIDs []int64
			for _, event := range events {
				eventIDs = append(eventIDs, event.GetEventId())
			}
			require.Equal(t, tc.wantEventIDs, eventIDs)
			require.Equal(t, 10*len(tc.wantEventIDs), size)
			require.Equal(t, tc.wantToken, string(token))
		})
	}
}
