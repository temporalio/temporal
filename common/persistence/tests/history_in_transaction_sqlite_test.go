package tests

import (
	"math/rand"
	"testing"

	"github.com/stretchr/testify/suite"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/resolver"
)

// historyInTransactionSuite runs every mutable-state case, plus the cases where a failed update
// must not leave its history node behind.
type historyInTransactionSuite struct {
	*ExecutionMutableStateSuite
	appendInTransaction bool
}

func TestSQLiteHistoryInTransactionExecutionMutableStateSuite(t *testing.T) {
	runHistoryInTransactionSuite(t, true)
}

func TestSQLiteHistoryBeforeTransactionExecutionMutableStateSuite(t *testing.T) {
	runHistoryInTransactionSuite(t, false)
}

func runHistoryInTransactionSuite(t *testing.T, appendInTransaction bool) {
	cfg := NewSQLiteMemoryConfig()
	cfg.AppendHistoryInTransaction = appendInTransaction
	logger := log.NewNoopLogger()
	factory := sql.NewFactory(*cfg, resolver.NewNoopResolver(), testSQLiteClusterName, logger, metrics.NoopMetricsHandler, serialization.NewSerializer())
	defer factory.Close()
	shardStore, err := factory.NewShardStore()
	if err != nil {
		t.Fatalf("unable to create SQLite DB: %v", err)
	}
	executionStore, err := factory.NewExecutionStore()
	if err != nil {
		t.Fatalf("unable to create SQLite DB: %v", err)
	}
	suite.Run(t, &historyInTransactionSuite{
		ExecutionMutableStateSuite: NewExecutionMutableStateSuite(
			t,
			shardStore,
			executionStore,
			serialization.NewSerializer(),
			logger,
		),
		appendInTransaction: appendInTransaction,
	})
}

func (s *historyInTransactionSuite) TestUpdate_ConditionFailed_History() {
	branchToken, snapshot, events := s.CreateWorkflow(
		rand.Int63(),
		enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		rand.Int63(),
	)
	err := s.updateWithEvents(branchToken, snapshot, rand.Int63(), s.RangeID)
	s.IsType(&p.WorkflowConditionFailedError{}, err)

	s.AssertMSEqualWithDB(chasm.WorkflowArchetypeID, snapshot)
	s.assertHistoryAfterFailedUpdate(branchToken, events)
}

func (s *historyInTransactionSuite) TestUpdate_ShardOwnershipLost_History() {
	branchToken, snapshot, events := s.CreateWorkflow(
		rand.Int63(),
		enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		rand.Int63(),
	)
	err := s.updateWithEvents(branchToken, snapshot, snapshot.DBRecordVersion+1, s.RangeID-1)
	s.IsType(&p.ShardOwnershipLostError{}, err)

	s.AssertMSEqualWithDB(chasm.WorkflowArchetypeID, snapshot)
	s.assertHistoryAfterFailedUpdate(branchToken, events)
}

func (s *historyInTransactionSuite) updateWithEvents(
	branchToken []byte,
	snapshot *p.WorkflowSnapshot,
	dbRecordVersion int64,
	rangeID int64,
) error {
	mutation, events := RandomMutation(
		s.T(),
		s.NamespaceID,
		s.WorkflowID,
		s.RunID,
		snapshot.NextEventID,
		rand.Int63(),
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		dbRecordVersion,
		branchToken,
	)
	_, err := s.ExecutionManager.UpdateWorkflowExecution(s.Ctx, &p.UpdateWorkflowExecutionRequest{
		ShardID:                s.ShardID,
		RangeID:                rangeID,
		Mode:                   p.UpdateWorkflowModeUpdateCurrent,
		ArchetypeID:            chasm.WorkflowArchetypeID,
		UpdateWorkflowMutation: *mutation,
		UpdateWorkflowEvents:   events,
	})
	return err
}

func (s *historyInTransactionSuite) assertHistoryAfterFailedUpdate(branchToken []byte, events []*p.WorkflowEvents) {
	if s.appendInTransaction {
		// The rolled-back transaction also removed the appended node.
		s.AssertHEEqualWithDB(branchToken, events)
		return
	}
	// By default the node commits before the mutable state, so the node stays as an orphan.
	s.AssertHEPrefixWithDB(branchToken, events)
	resp, err := s.ExecutionManager.ReadHistoryBranch(s.Ctx, &p.ReadHistoryBranchRequest{
		ShardID:     s.ShardID,
		BranchToken: branchToken,
		MinEventID:  1,
		MaxEventID:  1 << 62,
		PageSize:    1000,
	})
	s.Require().NoError(err)
	var created int
	for _, batch := range events {
		created += len(batch.Events)
	}
	s.Greater(len(resp.HistoryEvents), created)
}
