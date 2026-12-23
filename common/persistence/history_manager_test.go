package persistence_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/mock"
	"go.temporal.io/server/common/persistence/serialization"
	"go.uber.org/mock/gomock"
)

func TestHistoryManager_InvalidBranchToken_ReturnsInvalidArgument(t *testing.T) {
	// Invalid protobuf bytes that will fail to parse
	invalidBranchToken := []byte{0xFF, 0xFF, 0xFF, 0xFF}

	tests := []struct {
		name     string
		testFunc func(t *testing.T, em p.ExecutionManager, invalidToken []byte)
	}{
		{
			name: "ReadHistoryBranch",
			testFunc: func(t *testing.T, em p.ExecutionManager, invalidToken []byte) {
				_, err := em.ReadHistoryBranch(context.Background(), &p.ReadHistoryBranchRequest{
					ShardID:     1,
					BranchToken: invalidToken,
					MinEventID:  1,
					MaxEventID:  100,
					PageSize:    100,
				})
				requireInvalidArgumentError(t, err, "ReadHistoryBranch")
			},
		},
		{
			name: "ReadHistoryBranchByBatch",
			testFunc: func(t *testing.T, em p.ExecutionManager, invalidToken []byte) {
				_, err := em.ReadHistoryBranchByBatch(context.Background(), &p.ReadHistoryBranchRequest{
					ShardID:     1,
					BranchToken: invalidToken,
					MinEventID:  1,
					MaxEventID:  100,
					PageSize:    100,
				})
				requireInvalidArgumentError(t, err, "ReadHistoryBranchByBatch")
			},
		},
		{
			name: "ReadHistoryBranchReverse",
			testFunc: func(t *testing.T, em p.ExecutionManager, invalidToken []byte) {
				_, err := em.ReadHistoryBranchReverse(context.Background(), &p.ReadHistoryBranchReverseRequest{
					ShardID:     1,
					BranchToken: invalidToken,
					MaxEventID:  100,
					PageSize:    100,
				})
				requireInvalidArgumentError(t, err, "ReadHistoryBranchReverse")
			},
		},
		{
			name: "ReadRawHistoryBranch",
			testFunc: func(t *testing.T, em p.ExecutionManager, invalidToken []byte) {
				_, err := em.ReadRawHistoryBranch(context.Background(), &p.ReadHistoryBranchRequest{
					ShardID:     1,
					BranchToken: invalidToken,
					MinEventID:  1,
					MaxEventID:  100,
					PageSize:    100,
				})
				requireInvalidArgumentError(t, err, "ReadRawHistoryBranch")
			},
		},
		{
			name: "ForkHistoryBranch",
			testFunc: func(t *testing.T, em p.ExecutionManager, invalidToken []byte) {
				_, err := em.ForkHistoryBranch(context.Background(), &p.ForkHistoryBranchRequest{
					ForkBranchToken: invalidToken,
					ForkNodeID:      2,
					Info:            "test",
					ShardID:         1,
					NamespaceID:     "test-namespace",
					NewRunID:        "test-run-id",
				})
				requireInvalidArgumentError(t, err, "ForkHistoryBranch")
			},
		},
		{
			name: "DeleteHistoryBranch",
			testFunc: func(t *testing.T, em p.ExecutionManager, invalidToken []byte) {
				err := em.DeleteHistoryBranch(context.Background(), &p.DeleteHistoryBranchRequest{
					ShardID:     1,
					BranchToken: invalidToken,
				})
				requireInvalidArgumentError(t, err, "DeleteHistoryBranch")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			store := mock.NewMockExecutionStore(ctrl)
			// Return a real HistoryBranchUtil that will parse the branch token
			store.EXPECT().GetHistoryBranchUtil().AnyTimes().Return(p.NewHistoryBranchUtil(serialization.NewSerializer()))

			em := p.NewExecutionManager(
				store,
				serialization.NewSerializer(),
				nil,
				log.NewNoopLogger(),
				dynamicconfig.GetIntPropertyFn(1024*1024),
				dynamicconfig.GetBoolPropertyFn(false),
			)

			tc.testFunc(t, em, invalidBranchToken)
		})
	}
}

func requireInvalidArgumentError(t *testing.T, err error, operation string) {
	t.Helper()
	require.Error(t, err, "%s should return an error for invalid branch token", operation)

	var invalidArgErr *serviceerror.InvalidArgument
	require.ErrorAs(t, err, &invalidArgErr,
		"%s should return InvalidArgument error for invalid branch token, got: %T - %v",
		operation, err, err)

	require.Contains(t, err.Error(), "unable to parse branch token",
		"%s error message should contain 'unable to parse branch token'", operation)
}

func TestHistoryManager_ReadHistoryBranch_PageSizeBytes(t *testing.T) {
	serializer := serialization.NewSerializer()
	branchUtil := p.NewHistoryBranchUtil(serializer)
	branchID := "22222222-2222-2222-2222-222222222222"
	branchToken, err := branchUtil.NewHistoryBranch("", "", "", "11111111-1111-1111-1111-111111111111", &branchID, nil, 0, 0, 0)
	require.NoError(t, err)
	events, err := serializer.SerializeEvents([]*historypb.HistoryEvent{{EventId: 1}})
	require.NoError(t, err)

	for _, tc := range []struct {
		name              string
		pageSize          int
		pageSizeBytes     int
		wantStorePageSize int
	}{
		{name: "byte limit with page size", pageSize: 5, pageSizeBytes: 4096, wantStorePageSize: 5},
		{name: "byte limit with zero page size", pageSize: 0, pageSizeBytes: 4096, wantStorePageSize: 1000},
		{name: "byte limit with negative page size", pageSize: -1, pageSizeBytes: 4096, wantStorePageSize: 1000},
		{name: "no byte limit", pageSize: 5, pageSizeBytes: 0, wantStorePageSize: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			store := mock.NewMockExecutionStore(ctrl)
			store.EXPECT().GetHistoryBranchUtil().AnyTimes().Return(branchUtil)
			store.EXPECT().ReadHistoryBranch(gomock.Any(), &p.InternalReadHistoryBranchRequest{
				BranchToken:   branchToken,
				BranchID:      branchID,
				MinNodeID:     1,
				MaxNodeID:     100,
				PageSize:      tc.wantStorePageSize,
				PageSizeBytes: tc.pageSizeBytes,
				ShardID:       1,
			}).Return(&p.InternalReadHistoryBranchResponse{
				Nodes: []p.InternalHistoryNode{{NodeID: 1, TransactionID: 1, Events: events}},
			}, nil)

			em := p.NewExecutionManager(
				store,
				serializer,
				nil,
				log.NewNoopLogger(),
				dynamicconfig.GetIntPropertyFn(1024*1024),
				dynamicconfig.GetBoolPropertyFn(false),
			)
			resp, err := em.ReadRawHistoryBranch(context.Background(), &p.ReadHistoryBranchRequest{
				ShardID:       1,
				BranchToken:   branchToken,
				MinEventID:    1,
				MaxEventID:    100,
				PageSize:      tc.pageSize,
				PageSizeBytes: tc.pageSizeBytes,
			})
			require.NoError(t, err)
			require.Equal(t, []int64{1}, resp.NodeIDs)
		})
	}
}
