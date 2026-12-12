package tests

import (
	"context"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/server/common/debug"
	"go.temporal.io/server/common/log"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/testing/protorequire"
)

type (
	ShardSuite struct {
		suite.Suite
		*require.Assertions
		protorequire.ProtoAssertions

		ShardID int32

		ShardManager p.ShardManager
		Logger       log.Logger

		Ctx    context.Context
		Cancel context.CancelFunc
	}
)

func NewShardSuite(
	t *testing.T,
	shardStore p.ShardStore,
	serializer serialization.Serializer,
	logger log.Logger,
) *ShardSuite {
	return &ShardSuite{
		Assertions:      require.New(t),
		ProtoAssertions: protorequire.New(t),
		ShardManager: p.NewShardManager(
			shardStore,
			serializer,
		),
		Logger: logger,
	}
}

func (s *ShardSuite) SetupSuite() {
}

func (s *ShardSuite) TearDownSuite() {
}

func (s *ShardSuite) SetupTest() {
	s.Assertions = require.New(s.T())
	s.ProtoAssertions = protorequire.New(s.T())
	s.Ctx, s.Cancel = context.WithTimeout(context.Background(), 30*time.Second*debug.TimeoutMultiplier)

	s.ShardID++
}

func (s *ShardSuite) TearDownTest() {
	s.Cancel()
}

func (s *ShardSuite) TestGetOrCreateShard_Create() {
	rangeID := rand.Int63()
	shardInfo := RandomShardInfo(s.ShardID, rangeID)

	resp, err := s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{
		ShardID:          s.ShardID,
		InitialShardInfo: shardInfo,
	})
	s.NoError(err)
	s.ProtoEqual(shardInfo, resp.ShardInfo)

}

func (s *ShardSuite) TestGetOrCreateShard_Get() {
	rangeID := rand.Int63()
	shardInfo := RandomShardInfo(s.ShardID, rangeID)

	resp, err := s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{
		ShardID:          s.ShardID,
		InitialShardInfo: shardInfo,
	})
	s.NoError(err)
	s.ProtoEqual(shardInfo, resp.ShardInfo)

	resp, err = s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{
		ShardID:          s.ShardID,
		InitialShardInfo: RandomShardInfo(s.ShardID, rand.Int63()),
	})
	s.NoError(err)
	s.ProtoEqual(shardInfo, resp.ShardInfo)
}

func (s *ShardSuite) TestUpdateShard_OwnershipLost() {
	rangeID := rand.Int63()
	shardInfo := RandomShardInfo(s.ShardID, rangeID)

	resp, err := s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{
		ShardID:          s.ShardID,
		InitialShardInfo: shardInfo,
	})
	s.NoError(err)
	s.ProtoEqual(shardInfo, resp.ShardInfo)

	updateRangeID := rand.Int63()
	updateShardInfo := RandomShardInfo(s.ShardID, rand.Int63())
	err = s.ShardManager.UpdateShard(s.Ctx, &p.UpdateShardRequest{
		ShardInfo:       updateShardInfo,
		PreviousRangeID: updateRangeID,
	})
	s.IsType(&p.ShardOwnershipLostError{}, err)

	resp, err = s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{
		ShardID:          s.ShardID,
		InitialShardInfo: shardInfo,
	})
	s.NoError(err)
	s.ProtoEqual(shardInfo, resp.ShardInfo)
}

func (s *ShardSuite) TestUpdateShard_Success() {
	rangeID := rand.Int63()
	shardInfo := RandomShardInfo(s.ShardID, rangeID)

	resp, err := s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{
		ShardID:          s.ShardID,
		InitialShardInfo: shardInfo,
	})
	s.NoError(err)
	s.ProtoEqual(shardInfo, resp.ShardInfo)

	updateShardInfo := RandomShardInfo(s.ShardID, rangeID+1)
	err = s.ShardManager.UpdateShard(s.Ctx, &p.UpdateShardRequest{
		ShardInfo:       updateShardInfo,
		PreviousRangeID: rangeID,
	})
	s.NoError(err)

	resp, err = s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{
		ShardID:          s.ShardID,
		InitialShardInfo: shardInfo,
	})
	s.NoError(err)
	s.ProtoEqual(updateShardInfo, resp.ShardInfo)
}

func (s *ShardSuite) TestUpdateShard_PreviousShardInfoUnchanged() {
	rangeID := rand.Int63()
	resp, err := s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{
		ShardID:          s.ShardID,
		InitialShardInfo: RandomShardInfo(s.ShardID, rangeID),
	})
	s.NoError(err)

	updateShardInfo := RandomShardInfo(s.ShardID, rangeID+1)
	err = s.ShardManager.UpdateShard(s.Ctx, &p.UpdateShardRequest{
		ShardInfo:         updateShardInfo,
		PreviousRangeID:   rangeID,
		PreviousShardInfo: resp.ShardInfoBlob,
	})
	s.NoError(err)

	resp, err = s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{ShardID: s.ShardID})
	s.NoError(err)
	s.ProtoEqual(updateShardInfo, resp.ShardInfo)
}

func (s *ShardSuite) TestUpdateShard_PreviousShardInfoChanged() {
	rangeID := rand.Int63()
	resp, err := s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{
		ShardID:          s.ShardID,
		InitialShardInfo: RandomShardInfo(s.ShardID, rangeID),
	})
	s.NoError(err)

	changedShardInfo := RandomShardInfo(s.ShardID, rangeID)
	err = s.ShardManager.UpdateShard(s.Ctx, &p.UpdateShardRequest{
		ShardInfo:       changedShardInfo,
		PreviousRangeID: rangeID,
	})
	s.NoError(err)

	err = s.ShardManager.UpdateShard(s.Ctx, &p.UpdateShardRequest{
		ShardInfo:         RandomShardInfo(s.ShardID, rangeID+1),
		PreviousRangeID:   rangeID,
		PreviousShardInfo: resp.ShardInfoBlob,
	})
	var conditionFailedErr *p.ConditionFailedError
	s.ErrorAs(err, &conditionFailedErr)

	resp, err = s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{ShardID: s.ShardID})
	s.NoError(err)
	s.ProtoEqual(changedShardInfo, resp.ShardInfo)
}

func (s *ShardSuite) TestUpdateShard_PreviousShardInfoOwnershipLost() {
	rangeID := rand.Int63()
	shardInfo := RandomShardInfo(s.ShardID, rangeID)
	resp, err := s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{
		ShardID:          s.ShardID,
		InitialShardInfo: shardInfo,
	})
	s.NoError(err)

	err = s.ShardManager.UpdateShard(s.Ctx, &p.UpdateShardRequest{
		ShardInfo:         RandomShardInfo(s.ShardID, rangeID+2),
		PreviousRangeID:   rangeID + 1,
		PreviousShardInfo: resp.ShardInfoBlob,
	})
	var ownershipLostErr *p.ShardOwnershipLostError
	s.ErrorAs(err, &ownershipLostErr)

	resp, err = s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{ShardID: s.ShardID})
	s.NoError(err)
	s.ProtoEqual(shardInfo, resp.ShardInfo)
}

func (s *ShardSuite) TestAssertShardOwnership() {
	shardInfo := RandomShardInfo(s.ShardID, 41)
	_, err := s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{
		ShardID: s.ShardID, InitialShardInfo: shardInfo,
	})
	s.NoError(err)
	s.NoError(s.ShardManager.AssertShardOwnership(s.Ctx, &p.AssertShardOwnershipRequest{ShardID: s.ShardID, RangeID: 41}))

	updated := RandomShardInfo(s.ShardID, 42)
	s.NoError(s.ShardManager.UpdateShard(s.Ctx, &p.UpdateShardRequest{ShardInfo: updated, PreviousRangeID: 41}))

	var ownershipLost *p.ShardOwnershipLostError
	err = s.ShardManager.AssertShardOwnership(s.Ctx, &p.AssertShardOwnershipRequest{ShardID: s.ShardID, RangeID: 41})
	s.ErrorAs(err, &ownershipLost)
	s.Equal(s.ShardID, ownershipLost.ShardID)
	err = s.ShardManager.AssertShardOwnership(s.Ctx, &p.AssertShardOwnershipRequest{ShardID: s.ShardID, RangeID: 43})
	s.ErrorAs(err, &ownershipLost)
	s.Equal(s.ShardID, ownershipLost.ShardID)
	s.NoError(s.ShardManager.AssertShardOwnership(s.Ctx, &p.AssertShardOwnershipRequest{ShardID: s.ShardID, RangeID: 42}))

	response, err := s.ShardManager.GetOrCreateShard(s.Ctx, &p.GetOrCreateShardRequest{ShardID: s.ShardID})
	s.NoError(err)
	s.ProtoEqual(updated, response.ShardInfo)
}
