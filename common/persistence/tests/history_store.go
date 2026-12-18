package tests

import (
	"context"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/debug"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TODO add UT for the following
//  * DeleteHistoryBranch
//  * GetHistoryTreeContainingBranch
//  * GetAllHistoryTreeBranches

type (
	HistoryEventsPacket struct {
		nodeID            int64
		transactionID     int64
		prevTransactionID int64
		events            []*historypb.HistoryEvent
	}

	HistoryEventsSuite struct {
		suite.Suite
		*require.Assertions
		protorequire.ProtoAssertions

		ShardID int32

		store      p.ExecutionManager
		rawStore   p.ExecutionStore
		serializer serialization.Serializer
		logger     log.Logger

		Ctx    context.Context
		Cancel context.CancelFunc
	}
)

func NewHistoryEventsSuite(
	t *testing.T,
	store p.ExecutionStore,
	logger log.Logger,
) *HistoryEventsSuite {
	serializer := serialization.NewSerializer()
	return &HistoryEventsSuite{
		Assertions:      require.New(t),
		ProtoAssertions: protorequire.New(t),
		store: p.NewExecutionManager(
			store,
			serializer,
			nil,
			logger,
			dynamicconfig.GetIntPropertyFn(4*1024*1024),
			dynamicconfig.GetBoolPropertyFn(false),
		),
		rawStore:   store,
		serializer: serializer,
		logger:     logger,
	}
}

func (s *HistoryEventsSuite) SetupSuite() {

}

func (s *HistoryEventsSuite) TearDownSuite() {

}

func (s *HistoryEventsSuite) SetupTest() {
	s.Assertions = require.New(s.T())
	s.ProtoAssertions = protorequire.New(s.T())
	s.Ctx, s.Cancel = context.WithTimeout(context.Background(), 30*time.Second*debug.TimeoutMultiplier)

	s.ShardID++
}

func (s *HistoryEventsSuite) TearDownTest() {
	s.Cancel()
}

func (s *HistoryEventsSuite) TestAppendSelect_First() {
	treeID := uuid.NewString()
	branchID := uuid.NewString()
	branchToken, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		treeID,
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)

	eventsPacket := s.newHistoryEvents(
		[]int64{1, 2, 3},
		rand.Int63(),
		0,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket)

	protorequire.ProtoSliceEqual(s.T(), eventsPacket.events, s.listHistoryEvents(s.ShardID, branchToken, common.FirstEventID, 4))
	protorequire.ProtoSliceEqual(s.T(), eventsPacket.events, s.listAllHistoryEvents(s.ShardID, branchToken))
}

func (s *HistoryEventsSuite) TestAppendSelect_NonShadowing() {
	treeID := uuid.NewString()
	branchID := uuid.NewString()
	branchToken, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		treeID,
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)
	var events []*historypb.HistoryEvent

	eventsPacket0 := s.newHistoryEvents(
		[]int64{1, 2, 3},
		rand.Int63(),
		0,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket0)
	events = append(events, eventsPacket0.events...)

	eventsPacket1 := s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+1,
		eventsPacket0.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket1)
	events = append(events, eventsPacket1.events...)

	protorequire.ProtoSliceEqual(s.T(), eventsPacket0.events, s.listHistoryEvents(s.ShardID, branchToken, common.FirstEventID, 4))
	protorequire.ProtoSliceEqual(s.T(), eventsPacket1.events, s.listHistoryEvents(s.ShardID, branchToken, 4, 6))
	protorequire.ProtoSliceEqual(s.T(), events, s.listAllHistoryEvents(s.ShardID, branchToken))
}

func (s *HistoryEventsSuite) TestAppendSelect_Shadowing() {
	treeID := uuid.NewString()
	branchID := uuid.NewString()
	branchToken, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		treeID,
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)
	var events0 []*historypb.HistoryEvent
	var events1 []*historypb.HistoryEvent

	eventsPacket0 := s.newHistoryEvents(
		[]int64{1, 2, 3},
		rand.Int63(),
		0,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket0)
	events0 = append(events0, eventsPacket0.events...)
	events1 = append(events1, eventsPacket0.events...)

	eventsPacket10 := s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+1,
		eventsPacket0.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket10)
	events0 = append(events0, eventsPacket10.events...)

	protorequire.ProtoSliceEqual(s.T(), events0, s.listAllHistoryEvents(s.ShardID, branchToken))

	eventsPacket11 := s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+2,
		eventsPacket0.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket11)
	events1 = append(events1, eventsPacket11.events...)

	protorequire.ProtoSliceEqual(s.T(), eventsPacket0.events, s.listHistoryEvents(s.ShardID, branchToken, common.FirstEventID, 4))
	protorequire.ProtoSliceEqual(s.T(), eventsPacket11.events, s.listHistoryEvents(s.ShardID, branchToken, 4, 6))
	protorequire.ProtoSliceEqual(s.T(), events1, s.listAllHistoryEvents(s.ShardID, branchToken))
}

func (s *HistoryEventsSuite) TestReadReverse_PagesWithinNodeWithMultipleTransactions() {
	treeID := uuid.NewString()
	branchID := uuid.NewString()
	branchToken, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		treeID,
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)

	type nodeAndTransaction struct{ nodeID, transactionID int64 }
	firstTransactionID := rand.Int63n(1 << 40)
	s.appendHistoryEvents(s.ShardID, branchToken, s.newHistoryEvents([]int64{1, 2, 3}, firstTransactionID, 0))
	// Shadowed writes: several transactions land on the same node ID.
	var expected []nodeAndTransaction
	transactionID := firstTransactionID
	for _, nodeID := range []int64{4, 6, 8} {
		for range 3 {
			transactionID++
			s.appendHistoryEvents(s.ShardID, branchToken, s.newHistoryEvents([]int64{nodeID}, transactionID, firstTransactionID))
			expected = append(expected, nodeAndTransaction{nodeID, transactionID})
		}
	}
	// Reverse order reads the largest node ID first, and within a node the oldest transaction first.
	slices.Reverse(expected)
	for i := 0; i+2 < len(expected); i += 3 {
		slices.Reverse(expected[i : i+3])
	}

	var actual []nodeAndTransaction
	var token []byte
	for doContinue := true; doContinue; doContinue = len(token) > 0 {
		resp, err := s.rawStore.ReadHistoryBranch(s.Ctx, &p.InternalReadHistoryBranchRequest{
			BranchToken:   branchToken,
			BranchID:      branchID,
			MinNodeID:     4, // skip the first node, which is outside this test's concern
			MaxNodeID:     common.LastEventID,
			PageSize:      2, // does not divide the number of transactions per node
			NextPageToken: token,
			ShardID:       s.ShardID,
			ReverseOrder:  true,
		})
		s.NoError(err)
		for _, node := range resp.Nodes {
			actual = append(actual, nodeAndTransaction{node.NodeID, node.TransactionID})
		}
		token = resp.NextPageToken
	}
	s.Equal(expected, actual)
}

func (s *HistoryEventsSuite) TestAppendForkSelect_NoShadowing() {
	treeID := uuid.NewString()
	branchID := uuid.NewString()
	branchToken, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		treeID,
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)
	var events0 []*historypb.HistoryEvent
	var events1 []*historypb.HistoryEvent

	eventsPacket0 := s.newHistoryEvents(
		[]int64{1, 2, 3},
		rand.Int63(),
		0,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket0)
	events0 = append(events0, eventsPacket0.events...)
	events1 = append(events1, eventsPacket0.events...)

	eventsPacket10 := s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+1,
		eventsPacket0.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket10)
	events0 = append(events0, eventsPacket10.events...)

	newBranchToken := s.forkHistoryBranch(s.ShardID, branchToken, 4)
	eventsPacket11 := s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+2,
		eventsPacket0.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, newBranchToken, eventsPacket11)
	events1 = append(events1, eventsPacket11.events...)

	protorequire.ProtoSliceEqual(s.T(), eventsPacket0.events, s.listHistoryEvents(s.ShardID, branchToken, common.FirstEventID, 4))
	protorequire.ProtoSliceEqual(s.T(), eventsPacket0.events, s.listHistoryEvents(s.ShardID, newBranchToken, common.FirstEventID, 4))
	protorequire.ProtoSliceEqual(s.T(), eventsPacket10.events, s.listHistoryEvents(s.ShardID, branchToken, 4, 6))
	protorequire.ProtoSliceEqual(s.T(), eventsPacket11.events, s.listHistoryEvents(s.ShardID, newBranchToken, 4, 6))
	protorequire.ProtoSliceEqual(s.T(), events0, s.listAllHistoryEvents(s.ShardID, branchToken))
	protorequire.ProtoSliceEqual(s.T(), events1, s.listAllHistoryEvents(s.ShardID, newBranchToken))
}

func (s *HistoryEventsSuite) TestAppendForkSelect_Shadowing_NonLastBranch() {
	treeID := uuid.NewString()
	branchID := uuid.NewString()
	branchToken, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		treeID,
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)
	var events0 []*historypb.HistoryEvent
	var events1 []*historypb.HistoryEvent

	eventsPacket0 := s.newHistoryEvents(
		[]int64{1, 2, 3},
		rand.Int63(),
		0,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket0)
	events0 = append(events0, eventsPacket0.events...)
	events1 = append(events1, eventsPacket0.events...)

	s.appendHistoryEvents(s.ShardID, branchToken, s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+1,
		eventsPacket0.transactionID,
	))

	eventsPacket1 := s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+2,
		eventsPacket0.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket1)
	events0 = append(events0, eventsPacket1.events...)
	events1 = append(events1, eventsPacket1.events...)

	eventsPacket20 := s.newHistoryEvents(
		[]int64{6},
		eventsPacket1.transactionID+1,
		eventsPacket1.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket20)
	events0 = append(events0, eventsPacket20.events...)

	newBranchToken := s.forkHistoryBranch(s.ShardID, branchToken, 6)
	eventsPacket21 := s.newHistoryEvents(
		[]int64{6},
		eventsPacket1.transactionID+2,
		eventsPacket1.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, newBranchToken, eventsPacket21)
	events1 = append(events1, eventsPacket21.events...)

	protorequire.ProtoSliceEqual(s.T(), eventsPacket0.events, s.listHistoryEvents(s.ShardID, branchToken, common.FirstEventID, 4))
	protorequire.ProtoSliceEqual(s.T(), eventsPacket0.events, s.listHistoryEvents(s.ShardID, newBranchToken, common.FirstEventID, 4))
	protorequire.ProtoSliceEqual(s.T(), eventsPacket1.events, s.listHistoryEvents(s.ShardID, branchToken, 4, 6))
	protorequire.ProtoSliceEqual(s.T(), eventsPacket1.events, s.listHistoryEvents(s.ShardID, newBranchToken, 4, 6))
	protorequire.ProtoSliceEqual(s.T(), eventsPacket20.events, s.listHistoryEvents(s.ShardID, branchToken, 6, 7))
	protorequire.ProtoSliceEqual(s.T(), eventsPacket21.events, s.listHistoryEvents(s.ShardID, newBranchToken, 6, 7))
	protorequire.ProtoSliceEqual(s.T(), events0, s.listAllHistoryEvents(s.ShardID, branchToken))
	protorequire.ProtoSliceEqual(s.T(), events1, s.listAllHistoryEvents(s.ShardID, newBranchToken))
}

func (s *HistoryEventsSuite) TestAppendForkSelect_Shadowing_LastBranch() {
	treeID := uuid.NewString()
	branchID := uuid.NewString()
	branchToken, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		treeID,
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)
	var events0 []*historypb.HistoryEvent
	var events1 []*historypb.HistoryEvent

	eventsPacket0 := s.newHistoryEvents(
		[]int64{1, 2, 3},
		rand.Int63(),
		0,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket0)
	events0 = append(events0, eventsPacket0.events...)
	events1 = append(events1, eventsPacket0.events...)

	s.appendHistoryEvents(s.ShardID, branchToken, s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+1,
		eventsPacket0.transactionID,
	))

	newBranchToken := s.forkHistoryBranch(s.ShardID, branchToken, 4)
	eventsPacket20 := s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+2,
		eventsPacket0.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, newBranchToken, eventsPacket20)
	events0 = append(events0, eventsPacket20.events...)

	protorequire.ProtoSliceEqual(s.T(), eventsPacket0.events, s.listHistoryEvents(s.ShardID, newBranchToken, common.FirstEventID, 4))
	protorequire.ProtoSliceEqual(s.T(), eventsPacket20.events, s.listHistoryEvents(s.ShardID, newBranchToken, 4, 6))
	protorequire.ProtoSliceEqual(s.T(), events0, s.listAllHistoryEvents(s.ShardID, newBranchToken))

	eventsPacket21 := s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+3,
		eventsPacket0.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, newBranchToken, eventsPacket21)
	events1 = append(events1, eventsPacket21.events...)

	protorequire.ProtoSliceEqual(s.T(), eventsPacket0.events, s.listHistoryEvents(s.ShardID, newBranchToken, common.FirstEventID, 4))
	protorequire.ProtoSliceEqual(s.T(), eventsPacket21.events, s.listHistoryEvents(s.ShardID, newBranchToken, 4, 6))
	protorequire.ProtoSliceEqual(s.T(), events1, s.listAllHistoryEvents(s.ShardID, newBranchToken))
}

func (s *HistoryEventsSuite) TestAppendSelectTrim() {
	treeID := uuid.NewString()
	branchID := uuid.NewString()
	branchToken, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		treeID,
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)
	var events []*historypb.HistoryEvent

	eventsPacket0 := s.newHistoryEvents(
		[]int64{1, 2, 3},
		rand.Int63(),
		0,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket0)
	events = append(events, eventsPacket0.events...)

	eventsPacket1 := s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+1,
		eventsPacket0.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket1)
	events = append(events, eventsPacket1.events...)

	s.appendHistoryEvents(s.ShardID, branchToken, s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+2,
		eventsPacket0.transactionID,
	))

	s.trimHistoryBranch(s.ShardID, branchToken, eventsPacket1.nodeID, eventsPacket1.transactionID)

	protorequire.ProtoSliceEqual(s.T(), events, s.listAllHistoryEvents(s.ShardID, branchToken))
}

func (s *HistoryEventsSuite) TestAppendForkSelectTrim_NonLastBranch() {
	treeID := uuid.NewString()
	branchID := uuid.NewString()
	branchToken, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		treeID,
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)
	var events0 []*historypb.HistoryEvent
	var events1 []*historypb.HistoryEvent

	eventsPacket0 := s.newHistoryEvents(
		[]int64{1, 2, 3},
		rand.Int63(),
		0,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket0)
	events0 = append(events0, eventsPacket0.events...)
	events1 = append(events1, eventsPacket0.events...)

	eventsPacket1 := s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+1,
		eventsPacket0.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket1)
	events0 = append(events0, eventsPacket1.events...)
	events1 = append(events1, eventsPacket1.events...)

	s.appendHistoryEvents(s.ShardID, branchToken, s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+2,
		eventsPacket0.transactionID,
	))

	eventsPacket20 := s.newHistoryEvents(
		[]int64{6},
		eventsPacket1.transactionID+2,
		eventsPacket1.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket20)
	events0 = append(events0, eventsPacket20.events...)

	newBranchToken := s.forkHistoryBranch(s.ShardID, branchToken, 6)
	eventsPacket21 := s.newHistoryEvents(
		[]int64{6},
		eventsPacket1.transactionID+3,
		eventsPacket1.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, newBranchToken, eventsPacket21)
	events1 = append(events1, eventsPacket21.events...)

	if rand.Intn(2)%2 == 0 {
		s.trimHistoryBranch(s.ShardID, branchToken, eventsPacket20.nodeID, eventsPacket20.transactionID)
	} else {
		s.trimHistoryBranch(s.ShardID, newBranchToken, eventsPacket21.nodeID, eventsPacket21.transactionID)
	}

	protorequire.ProtoSliceEqual(s.T(), events0, s.listAllHistoryEvents(s.ShardID, branchToken))
	protorequire.ProtoSliceEqual(s.T(), events1, s.listAllHistoryEvents(s.ShardID, newBranchToken))
}

func (s *HistoryEventsSuite) TestAppendForkSelectTrim_LastBranch() {
	treeID := uuid.NewString()
	branchID := uuid.NewString()
	branchToken, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		treeID,
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)
	var events []*historypb.HistoryEvent

	eventsPacket0 := s.newHistoryEvents(
		[]int64{1, 2, 3},
		rand.Int63(),
		0,
	)
	s.appendHistoryEvents(s.ShardID, branchToken, eventsPacket0)
	events = append(events, eventsPacket0.events...)

	s.appendHistoryEvents(s.ShardID, branchToken, s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+1,
		eventsPacket0.transactionID,
	))

	newBranchToken := s.forkHistoryBranch(s.ShardID, branchToken, 4)
	eventsPacket1 := s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+2,
		eventsPacket0.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, newBranchToken, eventsPacket1)
	events = append(events, eventsPacket1.events...)

	s.appendHistoryEvents(s.ShardID, newBranchToken, s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+3,
		eventsPacket0.transactionID,
	))

	s.trimHistoryBranch(s.ShardID, newBranchToken, eventsPacket1.nodeID, eventsPacket1.transactionID)

	protorequire.ProtoSliceEqual(s.T(), events, s.listAllHistoryEvents(s.ShardID, newBranchToken))
}

func (s *HistoryEventsSuite) TestAppendBatches() {
	treeID := uuid.NewString()
	branchID := uuid.NewString()
	branchToken, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		treeID,
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)

	eventsPacket1 := s.newHistoryEvents(
		[]int64{1, 2, 3},
		rand.Int63(),
		0,
	)
	eventsPacket2 := s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket1.transactionID+100,
		eventsPacket1.transactionID,
	)
	eventsPacket3 := s.newHistoryEvents(
		[]int64{6},
		eventsPacket2.transactionID+100,
		eventsPacket2.transactionID,
	)

	s.appendRawHistoryBatches(s.ShardID, branchToken, eventsPacket1)
	s.appendRawHistoryBatches(s.ShardID, branchToken, eventsPacket2)
	s.appendRawHistoryBatches(s.ShardID, branchToken, eventsPacket3)
	protorequire.ProtoSliceEqual(s.T(), eventsPacket1.events, s.listHistoryEvents(s.ShardID, branchToken, common.FirstEventID, 4))
	expectedEvents := append(eventsPacket1.events, append(eventsPacket2.events, eventsPacket3.events...)...)
	events := s.listAllHistoryEvents(s.ShardID, branchToken)
	protorequire.ProtoSliceEqual(s.T(), expectedEvents, events)
}

func (s *HistoryEventsSuite) TestForkDeleteBranch_DeleteBaseBranchFirst() {
	treeID := uuid.NewString()
	branchID := uuid.NewString()
	br1Token, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		treeID,
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)

	eventsPacket0 := s.newHistoryEvents(
		[]int64{1, 2, 3},
		rand.Int63(),
		0,
	)
	s.appendHistoryEvents(s.ShardID, br1Token, eventsPacket0)

	s.appendHistoryEvents(s.ShardID, br1Token, s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+1,
		eventsPacket0.transactionID,
	))

	br2Token := s.forkHistoryBranch(s.ShardID, br1Token, 4)
	eventsPacket1 := s.newHistoryEvents(
		[]int64{4, 5},
		eventsPacket0.transactionID+2,
		eventsPacket0.transactionID,
	)
	s.appendHistoryEvents(s.ShardID, br2Token, eventsPacket1)

	// delete branch1, should only delete branch1:[4,5], keep branch1:[1,2,3] as it is used as ancestor by branch2
	s.deleteHistoryBranch(s.ShardID, br1Token)
	// verify branch1:[1,2,3] still remains
	protorequire.ProtoSliceEqual(s.T(), eventsPacket0.events, s.listAllHistoryEvents(s.ShardID, br1Token))
	// verify branch2 is not affected
	protorequire.ProtoSliceEqual(s.T(), append(eventsPacket0.events, eventsPacket1.events...), s.listAllHistoryEvents(s.ShardID, br2Token))

	// delete branch2, should delete branch2:[4,5], and also should delete ancestor branch1:[1,2,3] as it is no longer
	// used by anyone
	s.deleteHistoryBranch(s.ShardID, br2Token)

	// at this point, both branch1 and branch2 are deleted.
	_, err = s.store.ReadHistoryBranch(s.Ctx, &p.ReadHistoryBranchRequest{
		ShardID:     s.ShardID,
		BranchToken: br1Token,
		MinEventID:  common.FirstEventID,
		MaxEventID:  common.LastEventID,
		PageSize:    1,
	})
	s.Error(err, "Workflow execution history not found.")

	_, err = s.store.ReadHistoryBranch(s.Ctx, &p.ReadHistoryBranchRequest{
		ShardID:     s.ShardID,
		BranchToken: br2Token,
		MinEventID:  common.FirstEventID,
		MaxEventID:  common.LastEventID,
		PageSize:    1,
	})
	s.Error(err, "Workflow execution history not found.")
}

func (s *HistoryEventsSuite) TestForkDeleteBranch_DeleteForkedBranchFirst() {
	treeID := uuid.NewString()
	branchID := uuid.NewString()
	br1Token, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		treeID,
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)

	transactionID := rand.Int63()
	eventsPacket0 := s.newHistoryEvents(
		[]int64{1, 2, 3},
		transactionID,
		0,
	)
	s.appendHistoryEvents(s.ShardID, br1Token, eventsPacket0)
	eventsPacket1 := s.newHistoryEvents(
		[]int64{4, 5},
		transactionID+1,
		transactionID,
	)
	s.appendHistoryEvents(s.ShardID, br1Token, eventsPacket1)

	br2Token := s.forkHistoryBranch(s.ShardID, br1Token, 4)
	s.appendHistoryEvents(s.ShardID, br2Token, s.newHistoryEvents(
		[]int64{4, 5},
		transactionID+2,
		transactionID,
	))

	// delete branch2, should only delete branch2:[4,5], keep branch1:[1,2,3] [4,5] as it is by branch1
	s.deleteHistoryBranch(s.ShardID, br2Token)
	// verify branch1 is not affected
	protorequire.ProtoSliceEqual(s.T(), append(eventsPacket0.events, eventsPacket1.events...), s.listAllHistoryEvents(s.ShardID, br1Token))

	// branch2:[4,5] should be deleted
	_, err = s.store.ReadHistoryBranch(s.Ctx, &p.ReadHistoryBranchRequest{
		ShardID:     s.ShardID,
		BranchToken: br2Token,
		MinEventID:  4,
		MaxEventID:  common.LastEventID,
		PageSize:    1,
	})
	s.Error(err, "Workflow execution history not found.")

	// delete branch1, should delete branch1:[1,2,3] [4,5]
	s.deleteHistoryBranch(s.ShardID, br1Token)

	// branch1 should be deleted
	_, err = s.store.ReadHistoryBranch(s.Ctx, &p.ReadHistoryBranchRequest{
		ShardID:     s.ShardID,
		BranchToken: br1Token,
		MinEventID:  common.FirstEventID,
		MaxEventID:  common.LastEventID,
		PageSize:    1,
	})
	s.Error(err, "Workflow execution history not found.")
}

func (s *HistoryEventsSuite) appendHistoryEvents(
	shardID int32,
	branchToken []byte,
	packet HistoryEventsPacket,
) {
	_, err := s.store.AppendHistoryNodes(s.Ctx, &p.AppendHistoryNodesRequest{
		ShardID:           shardID,
		BranchToken:       branchToken,
		Events:            packet.events,
		TransactionID:     packet.transactionID,
		PrevTransactionID: packet.prevTransactionID,
		IsNewBranch:       packet.nodeID == common.FirstEventID,
		Info:              "",
	})
	s.NoError(err)
}

func (s *HistoryEventsSuite) appendRawHistoryBatches(
	shardID int32,
	branchToken []byte,
	packet HistoryEventsPacket,
) {
	blob, err := s.serializer.SerializeEvents(packet.events)
	s.NoError(err)
	_, err = s.store.AppendRawHistoryNodes(s.Ctx, &p.AppendRawHistoryNodesRequest{
		ShardID:           shardID,
		BranchToken:       branchToken,
		NodeID:            packet.nodeID,
		TransactionID:     packet.transactionID,
		PrevTransactionID: packet.prevTransactionID,
		IsNewBranch:       packet.nodeID == common.FirstEventID,
		Info:              "",
		History:           blob,
	})
	s.NoError(err)
}

func (s *HistoryEventsSuite) forkHistoryBranch(
	shardID int32,
	branchToken []byte,
	newNodeID int64,
) []byte {
	resp, err := s.store.ForkHistoryBranch(s.Ctx, &p.ForkHistoryBranchRequest{
		ShardID:         shardID,
		NamespaceID:     uuid.NewString(),
		ForkBranchToken: branchToken,
		ForkNodeID:      newNodeID,
		Info:            "",
		NewRunID:        uuid.NewString(),
	})
	s.NoError(err)
	return resp.NewBranchToken
}

func (s *HistoryEventsSuite) deleteHistoryBranch(
	shardID int32,
	branchToken []byte,
) {
	err := s.store.DeleteHistoryBranch(s.Ctx, &p.DeleteHistoryBranchRequest{
		ShardID:     shardID,
		BranchToken: branchToken,
	})
	s.NoError(err)
}

func (s *HistoryEventsSuite) trimHistoryBranch(
	shardID int32,
	branchToken []byte,
	nodeID int64,
	transactionID int64,
) {
	_, err := s.store.TrimHistoryBranch(s.Ctx, &p.TrimHistoryBranchRequest{
		ShardID:       shardID,
		BranchToken:   branchToken,
		NodeID:        nodeID,
		TransactionID: transactionID,
	})
	s.NoError(err)
}

func (s *HistoryEventsSuite) listHistoryEvents(
	shardID int32,
	branchToken []byte,
	startEventID int64,
	endEventID int64,
) []*historypb.HistoryEvent {
	var token []byte
	var events []*historypb.HistoryEvent
	for doContinue := true; doContinue; doContinue = len(token) > 0 {
		resp, err := s.store.ReadHistoryBranch(s.Ctx, &p.ReadHistoryBranchRequest{
			ShardID:       shardID,
			BranchToken:   branchToken,
			MinEventID:    startEventID,
			MaxEventID:    endEventID,
			PageSize:      1, // use 1 here for better testing exp
			NextPageToken: token,
		})
		s.NoError(err)
		token = resp.NextPageToken
		events = append(events, resp.HistoryEvents...)
	}
	return events
}

func (s *HistoryEventsSuite) listAllHistoryEvents(
	shardID int32,
	branchToken []byte,
) []*historypb.HistoryEvent {
	var token []byte
	var events []*historypb.HistoryEvent
	for doContinue := true; doContinue; doContinue = len(token) > 0 {
		resp, err := s.store.ReadHistoryBranch(s.Ctx, &p.ReadHistoryBranchRequest{
			ShardID:       shardID,
			BranchToken:   branchToken,
			MinEventID:    common.FirstEventID,
			MaxEventID:    common.LastEventID,
			PageSize:      1, // use 1 here for better testing exp
			NextPageToken: token,
		})
		s.NoError(err)
		token = resp.NextPageToken
		events = append(events, resp.HistoryEvents...)
	}
	return events
}

func (s *HistoryEventsSuite) newHistoryEvents(
	eventIDs []int64,
	transactionID int64,
	prevTransactionID int64,
) HistoryEventsPacket {

	events := make([]*historypb.HistoryEvent, len(eventIDs))
	for index, eventID := range eventIDs {
		events[index] = &historypb.HistoryEvent{
			EventId:   eventID,
			EventTime: timestamppb.New(time.Unix(0, rand.Int63()).UTC()),
		}
	}

	return HistoryEventsPacket{
		nodeID:            eventIDs[0],
		transactionID:     transactionID,
		prevTransactionID: prevTransactionID,
		events:            events,
	}
}

func (s *HistoryEventsSuite) TestReadHistoryBranch_PageSizeBytes() {
	testCases := []struct {
		name string
		// payloadSizes holds the payload size of the single event in each batch.
		payloadSizes []int
		pageSize     int
		// pageSizeBytes holds the byte limit of each read. Reads past its end start over from the first limit.
		pageSizeBytes []int
	}{
		{
			name:          "pages fill up to the byte limit",
			payloadSizes:  []int{400, 300, 200, 1500, 900, 100, 700, 700, 700, 150, 2000, 300, 1200, 1100, 500, 50},
			pageSize:      100,
			pageSizeBytes: []int{2600},
		},
		{
			name:          "oversized batch is returned on its own",
			payloadSizes:  []int{6000, 300, 400, 5000, 200, 3000, 4000, 500, 600, 7000},
			pageSize:      100,
			pageSizeBytes: []int{2600},
		},
		{
			name:          "page size caps the number of batches",
			payloadSizes:  []int{60, 60, 60, 60, 60, 60, 60, 60, 60, 60},
			pageSize:      3,
			pageSizeBytes: []int{1 << 20},
		},
		{
			name:          "byte limit without page size",
			payloadSizes:  []int{400, 300, 200, 1500, 900, 100, 700, 700, 700, 150, 2000, 300, 1200, 1100, 500, 50},
			pageSize:      0,
			pageSizeBytes: []int{2600},
		},
		{
			name:          "byte limit changes between pages",
			payloadSizes:  []int{400, 300, 200, 1500, 900, 100, 700, 700, 700, 150, 2000, 300, 1200, 1100, 500, 50},
			pageSize:      100,
			pageSizeBytes: []int{1300, 6000, 650, 3100, 2600},
		},
		{
			name:          "no byte limit",
			payloadSizes:  []int{6000, 300, 400, 5000, 200, 3000, 4000},
			pageSize:      2,
			pageSizeBytes: []int{0},
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			s.ShardID++
			branchToken := s.newHistoryBranch()
			batches := s.appendHistoryBatchesWithPayload(s.ShardID, branchToken, common.FirstEventID, 0, tc.payloadSizes)
			for _, read := range s.historyPageReads() {
				s.Run(read.name, func() {
					pages := s.readHistoryPages(read, s.ShardID, branchToken, batches, tc.pageSize, tc.pageSizeBytes)
					s.Equal(packHistoryBatches(batches, read.reverse, tc.pageSize, tc.pageSizeBytes), pages)
				})
			}
		})
	}
}

func (s *HistoryEventsSuite) TestReadHistoryBranch_PageSizeBytes_ForkedBranch() {
	const pageSizeBytes = 2600

	baseBranchToken := s.newHistoryBranch()
	baseBatches := s.appendHistoryBatchesWithPayload(
		s.ShardID, baseBranchToken, common.FirstEventID, 0, []int{900, 600, 1800, 700, 1500, 400, 2000},
	)
	// The fork inherits the first four batches. The base branch keeps three batches the fork does not read.
	inherited := baseBatches[:4]
	forkNodeID := baseBatches[4].nodeID
	forkBranchToken := s.forkHistoryBranch(s.ShardID, baseBranchToken, forkNodeID)
	batches := append(slices.Clone(inherited), s.appendHistoryBatchesWithPayload(
		s.ShardID, forkBranchToken, forkNodeID, inherited[3].transactionID, []int{1200, 800, 2200, 300, 1000, 900},
	)...)

	for _, read := range s.historyPageReads() {
		s.Run(read.name, func() {
			pages := s.readHistoryPages(read, s.ShardID, forkBranchToken, batches, 100, []int{pageSizeBytes})
			s.requireWholeHistoryWithinByteLimit(batches, read.reverse, pageSizeBytes, pages)
		})
	}
}

func (s *HistoryEventsSuite) TestReadHistoryBranch_PageSizeBytes_Shadowing() {
	const pageSizeBytes = 1500

	branchToken := s.newHistoryBranch()
	// Each inner slice holds the writes to one node. The last write shadows the earlier ones.
	writesPerNode := [][]int{{500}, {9000, 400}, {1500}, {300, 8000, 700}, {200}, {2500, 1100}, {900}}
	var batches []HistoryEventsPacket
	transactionID := rand.Int63n(1 << 40)
	prevTransactionID := int64(0)
	for index, payloadSizes := range writesPerNode {
		var packet HistoryEventsPacket
		for _, payloadSize := range payloadSizes {
			transactionID++
			packet = s.newHistoryEventsWithPayload(common.FirstEventID+int64(index), payloadSize, transactionID, prevTransactionID)
			s.appendHistoryEvents(s.ShardID, branchToken, packet)
		}
		batches = append(batches, packet)
		prevTransactionID = packet.transactionID
	}

	for _, read := range s.historyPageReads() {
		s.Run(read.name, func() {
			pages := s.readHistoryPages(read, s.ShardID, branchToken, batches, 100, []int{pageSizeBytes})
			s.requireWholeHistoryWithinByteLimit(batches, read.reverse, pageSizeBytes, pages)
		})
	}
}

func (s *HistoryEventsSuite) TestReadFullPage_PageSizeBytes() {
	const pageSizeBytes = 2600

	branchToken := s.newHistoryBranch()
	batches := s.appendHistoryBatchesWithPayload(
		s.ShardID, branchToken, common.FirstEventID, 0,
		[]int{400, 300, 200, 1500, 900, 100, 700, 700, 700, 150, 2000, 300, 1200, 1100, 500, 50},
	)

	for _, read := range s.historyFullPageReads() {
		s.Run(read.name, func() {
			pages := s.readHistoryPages(read, s.ShardID, branchToken, batches, 100, []int{pageSizeBytes})
			s.Equal(packHistoryBatches(batches, read.reverse, 100, []int{pageSizeBytes}), pages)
		})
	}
}

// TestReadHistoryBranch_PageSizeBytes_ReadsOnlyReturnedNodes checks that the store hands back only the nodes
// that fit the byte limit. The history holds many small batches and a few batches larger than the limit.
func (s *HistoryEventsSuite) TestReadHistoryBranch_PageSizeBytes_ReadsOnlyReturnedNodes() {
	payloadSizes := make([]int, 120)
	for index := range payloadSizes {
		payloadSizes[index] = 40 + 20*(index%3)
		if index%50 == 23 {
			payloadSizes[index] = 20000
		}
	}
	branchToken := s.newHistoryBranch()
	batches := s.appendHistoryBatchesWithPayload(s.ShardID, branchToken, common.FirstEventID, 0, payloadSizes)
	historySize := 0
	for _, batch := range batches {
		historySize += s.historyBatchSize(batch)
	}

	countingStore := &historyReadCountingStore{ExecutionStore: s.rawStore}
	executionManager := s.store
	s.store = p.NewExecutionManager(
		countingStore,
		s.serializer,
		nil,
		s.logger,
		dynamicconfig.GetIntPropertyFn(4*1024*1024),
		dynamicconfig.GetBoolPropertyFn(false),
	)
	defer func() { s.store = executionManager }()

	for _, read := range s.historyPageReads() {
		s.Run(read.name, func() {
			countingStore.dataSize = 0
			pages := s.readHistoryPages(read, s.ShardID, branchToken, batches, 100, []int{3000})
			s.requireWholeHistoryWithinByteLimit(batches, read.reverse, 3000, pages)
			s.Equal(historySize, countingStore.dataSize)
		})
	}
}

// historyReadCountingStore adds up the event data of the history nodes the wrapped store returns.
type historyReadCountingStore struct {
	p.ExecutionStore
	dataSize int
}

func (s *historyReadCountingStore) ReadHistoryBranch(
	ctx context.Context,
	request *p.InternalReadHistoryBranchRequest,
) (*p.InternalReadHistoryBranchResponse, error) {
	resp, err := s.ExecutionStore.ReadHistoryBranch(ctx, request)
	if err != nil {
		return nil, err
	}
	for _, node := range resp.Nodes {
		s.dataSize += len(node.Events.GetData())
	}
	return resp, nil
}

// historyPageRead reads one page of a branch and returns the IDs of the events in the page.
type historyPageRead struct {
	name    string
	reverse bool
	read    func(request *p.ReadHistoryBranchRequest, lastBatch HistoryEventsPacket) ([]int64, []byte)
}

// historyPageReads returns the ExecutionManager reads that page through history.
func (s *HistoryEventsSuite) historyPageReads() []historyPageRead {
	return []historyPageRead{
		{
			name: "ReadHistoryBranch",
			read: func(request *p.ReadHistoryBranchRequest, _ HistoryEventsPacket) ([]int64, []byte) {
				resp, err := s.store.ReadHistoryBranch(s.Ctx, request)
				s.NoError(err)
				return historyEventIDs(resp.HistoryEvents), resp.NextPageToken
			},
		},
		{
			name: "ReadHistoryBranchByBatch",
			read: func(request *p.ReadHistoryBranchRequest, _ HistoryEventsPacket) ([]int64, []byte) {
				resp, err := s.store.ReadHistoryBranchByBatch(s.Ctx, request)
				s.NoError(err)
				return historyBatchEventIDs(resp.History), resp.NextPageToken
			},
		},
		{
			name: "ReadRawHistoryBranch",
			read: func(request *p.ReadHistoryBranchRequest, _ HistoryEventsPacket) ([]int64, []byte) {
				resp, err := s.store.ReadRawHistoryBranch(s.Ctx, request)
				s.NoError(err)
				return s.historyBlobEventIDs(resp.HistoryEventBlobs), resp.NextPageToken
			},
		},
		{
			name:    "ReadHistoryBranchReverse",
			reverse: true,
			read: func(request *p.ReadHistoryBranchRequest, lastBatch HistoryEventsPacket) ([]int64, []byte) {
				resp, err := s.store.ReadHistoryBranchReverse(s.Ctx, newReadHistoryBranchReverseRequest(request, lastBatch))
				s.NoError(err)
				return historyEventIDs(resp.HistoryEvents), resp.NextPageToken
			},
		},
	}
}

// historyFullPageReads returns the ReadFullPage helpers that page through history.
func (s *HistoryEventsSuite) historyFullPageReads() []historyPageRead {
	return []historyPageRead{
		{
			name: "ReadFullPageEvents",
			read: func(request *p.ReadHistoryBranchRequest, _ HistoryEventsPacket) ([]int64, []byte) {
				events, _, token, err := p.ReadFullPageEvents(s.Ctx, s.store, request)
				s.NoError(err)
				return historyEventIDs(events), token
			},
		},
		{
			name: "ReadFullPageEventsByBatch",
			read: func(request *p.ReadHistoryBranchRequest, _ HistoryEventsPacket) ([]int64, []byte) {
				batches, _, token, err := p.ReadFullPageEventsByBatch(s.Ctx, s.store, request)
				s.NoError(err)
				return historyBatchEventIDs(batches), token
			},
		},
		{
			name: "ReadFullPageRawEvents",
			read: func(request *p.ReadHistoryBranchRequest, _ HistoryEventsPacket) ([]int64, []byte) {
				blobs, _, token, err := p.ReadFullPageRawEvents(s.Ctx, s.store, request)
				s.NoError(err)
				return s.historyBlobEventIDs(blobs), token
			},
		},
		{
			name:    "ReadFullPageEventsReverse",
			reverse: true,
			read: func(request *p.ReadHistoryBranchRequest, lastBatch HistoryEventsPacket) ([]int64, []byte) {
				events, _, token, err := p.ReadFullPageEventsReverse(s.Ctx, s.store, newReadHistoryBranchReverseRequest(request, lastBatch))
				s.NoError(err)
				return historyEventIDs(events), token
			},
		},
	}
}

func newReadHistoryBranchReverseRequest(
	request *p.ReadHistoryBranchRequest,
	lastBatch HistoryEventsPacket,
) *p.ReadHistoryBranchReverseRequest {
	return &p.ReadHistoryBranchReverseRequest{
		ShardID:                request.ShardID,
		BranchToken:            request.BranchToken,
		MaxEventID:             lastBatch.events[len(lastBatch.events)-1].GetEventId() + 1,
		PageSize:               request.PageSize,
		PageSizeBytes:          request.PageSizeBytes,
		LastFirstTransactionID: lastBatch.transactionID,
		NextPageToken:          request.NextPageToken,
	}
}

// readHistoryPages pages through the branch and returns the event IDs of each page that holds events.
func (s *HistoryEventsSuite) readHistoryPages(
	read historyPageRead,
	shardID int32,
	branchToken []byte,
	batches []HistoryEventsPacket,
	pageSize int,
	pageSizeBytes []int,
) [][]int64 {
	var pages [][]int64
	var token []byte
	for call := 0; call == 0 || len(token) > 0; call++ {
		var eventIDs []int64
		eventIDs, token = read.read(&p.ReadHistoryBranchRequest{
			ShardID:       shardID,
			BranchToken:   branchToken,
			MinEventID:    common.FirstEventID,
			MaxEventID:    common.LastEventID,
			PageSize:      pageSize,
			PageSizeBytes: pageSizeBytes[call%len(pageSizeBytes)],
			NextPageToken: token,
		}, batches[len(batches)-1])
		if len(eventIDs) > 0 {
			pages = append(pages, eventIDs)
		}
	}
	return pages
}

// packHistoryBatches returns the event IDs of the pages a reader gets for the given limits. A page takes
// batches in read order until the next batch would go over the byte limit or the page holds pageSize batches.
// A page always takes at least one batch.
func packHistoryBatches(
	batches []HistoryEventsPacket,
	reverse bool,
	pageSize int,
	pageSizeBytes []int,
) [][]int64 {
	serializer := serialization.NewSerializer()
	batches = slices.Clone(batches)
	if reverse {
		slices.Reverse(batches)
	}
	var pages [][]int64
	for len(batches) > 0 {
		byteLimit := pageSizeBytes[len(pages)%len(pageSizeBytes)]
		var page []int64
		count, size := 0, 0
		for _, batch := range batches {
			blob, _ := serializer.SerializeEvents(batch.events)
			full := (pageSize > 0 && count >= pageSize) || (byteLimit > 0 && size+len(blob.Data) > byteLimit)
			if count > 0 && full {
				break
			}
			eventIDs := historyEventIDs(batch.events)
			if reverse {
				slices.Reverse(eventIDs)
			}
			page = append(page, eventIDs...)
			size += len(blob.Data)
			count++
		}
		pages = append(pages, page)
		batches = batches[count:]
	}
	return pages
}

// requireWholeHistoryWithinByteLimit checks that the pages hold every batch once, in read order, that no page
// splits a batch, and that a page with more than one batch is within the byte limit.
func (s *HistoryEventsSuite) requireWholeHistoryWithinByteLimit(
	batches []HistoryEventsPacket,
	reverse bool,
	pageSizeBytes int,
	pages [][]int64,
) {
	batches = slices.Clone(batches)
	if reverse {
		slices.Reverse(batches)
	}
	for _, page := range pages {
		count, size := 0, 0
		for len(page) > 0 {
			s.NotEmpty(batches)
			eventIDs := historyEventIDs(batches[0].events)
			if reverse {
				slices.Reverse(eventIDs)
			}
			s.GreaterOrEqual(len(page), len(eventIDs))
			s.Equal(eventIDs, page[:len(eventIDs)])
			size += s.historyBatchSize(batches[0])
			count++
			page = page[len(eventIDs):]
			batches = batches[1:]
		}
		if count > 1 {
			s.LessOrEqual(size, pageSizeBytes)
		}
	}
	s.Empty(batches)
}

func (s *HistoryEventsSuite) newHistoryBranch() []byte {
	branchID := uuid.NewString()
	branchToken, err := s.store.GetHistoryBranchUtil().NewHistoryBranch(
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
		&branchID,
		[]*persistencespb.HistoryBranchRange{},
		time.Duration(0),
		time.Duration(0),
		time.Duration(0),
	)
	s.NoError(err)
	return branchToken
}

// appendHistoryBatchesWithPayload appends one single-event batch per payload size, starting at firstEventID.
// The transaction IDs of the batches are larger than prevTransactionID.
func (s *HistoryEventsSuite) appendHistoryBatchesWithPayload(
	shardID int32,
	branchToken []byte,
	firstEventID int64,
	prevTransactionID int64,
	payloadSizes []int,
) []HistoryEventsPacket {
	batches := make([]HistoryEventsPacket, len(payloadSizes))
	transactionID := prevTransactionID + 1 + rand.Int63n(1<<40)
	for index, payloadSize := range payloadSizes {
		transactionID++
		batches[index] = s.newHistoryEventsWithPayload(firstEventID+int64(index), payloadSize, transactionID, prevTransactionID)
		s.appendHistoryEvents(shardID, branchToken, batches[index])
		prevTransactionID = transactionID
	}
	return batches
}

func (s *HistoryEventsSuite) newHistoryEventsWithPayload(
	eventID int64,
	payloadSize int,
	transactionID int64,
	prevTransactionID int64,
) HistoryEventsPacket {
	packet := s.newHistoryEvents([]int64{eventID}, transactionID, prevTransactionID)
	packet.events[0].EventType = enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED
	packet.events[0].Attributes = &historypb.HistoryEvent_WorkflowExecutionSignaledEventAttributes{
		WorkflowExecutionSignaledEventAttributes: &historypb.WorkflowExecutionSignaledEventAttributes{
			Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: make([]byte, payloadSize)}}},
		},
	}
	return packet
}

// historyBatchSize returns the size of the batch's event data as stored.
func (s *HistoryEventsSuite) historyBatchSize(batch HistoryEventsPacket) int {
	blob, err := s.serializer.SerializeEvents(batch.events)
	s.NoError(err)
	return len(blob.Data)
}

func (s *HistoryEventsSuite) historyBlobEventIDs(blobs []*commonpb.DataBlob) []int64 {
	var eventIDs []int64
	for _, blob := range blobs {
		events, err := s.serializer.DeserializeEvents(blob)
		s.NoError(err)
		eventIDs = append(eventIDs, historyEventIDs(events)...)
	}
	return eventIDs
}

func historyBatchEventIDs(batches []*historypb.History) []int64 {
	var eventIDs []int64
	for _, batch := range batches {
		eventIDs = append(eventIDs, historyEventIDs(batch.GetEvents())...)
	}
	return eventIDs
}

func historyEventIDs(events []*historypb.HistoryEvent) []int64 {
	var eventIDs []int64
	for _, event := range events {
		eventIDs = append(eventIDs, event.GetEventId())
	}
	return eventIDs
}
