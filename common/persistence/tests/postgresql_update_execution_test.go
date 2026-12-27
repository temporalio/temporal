package tests

import (
	"context"
	stdsql "database/sql"
	"maps"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/client"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// updateExecutionTest updates one workflow through a store whose only connection goes
	// through proxy, so an update that does not give the connection back blocks the next one.
	updateExecutionTest struct {
		*ExecutionMutableStateSuite
		proxy              *roundTripProxy
		db                 sqlplugin.DB // does not use the proxy
		takesTwoRoundTrips bool

		branchToken []byte
		snapshot    *p.WorkflowSnapshot
		events      []*p.WorkflowEvents
		mutations   []*p.WorkflowMutation // the ones that were saved
	}

	// roundTripProxy forwards connections to target and counts the requests that follow a response.
	roundTripProxy struct {
		net.Listener
		target string

		mu           sync.Mutex
		conns        []net.Conn
		roundTrips   int
		responded    bool
		dropResponse int // the round trip whose response is not forwarded

		disconnectAt int           // the round trip that disconnects the client
		delayed      chan struct{} // closed when the request of that round trip can be forwarded
	}
)

func newRoundTripProxy(t *testing.T, target string) *roundTripProxy {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	proxy := &roundTripProxy{Listener: listener, target: target}
	go func() {
		for {
			clientConn, err := listener.Accept()
			if err != nil {
				return
			}
			serverConn, err := net.Dial("tcp", target)
			if err != nil {
				_ = clientConn.Close()
				continue
			}
			proxy.mu.Lock()
			proxy.conns = append(proxy.conns, clientConn, serverConn)
			proxy.mu.Unlock()
			go proxy.forward(serverConn, clientConn, proxy.request)
			go proxy.forward(clientConn, serverConn, proxy.response)
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		proxy.closeConnections()
	})
	return proxy
}

func (x *roundTripProxy) forward(dst, src net.Conn, observe func(src net.Conn) (forward bool)) {
	defer func() { _ = dst.Close() }()
	buf := make([]byte, 1<<20)
	for {
		n, err := src.Read(buf)
		if n > 0 && observe(src) {
			if _, err := dst.Write(buf[:n]); err != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (x *roundTripProxy) request(clientConn net.Conn) bool {
	x.mu.Lock()
	if x.responded {
		x.roundTrips++
		x.responded = false
	}
	disconnect := x.disconnectAt != 0 && x.roundTrips == x.disconnectAt
	if disconnect {
		x.disconnectAt = 0
	}
	forward := x.delayed
	x.mu.Unlock()

	if disconnect {
		_ = clientConn.Close()
		<-forward
	}
	return true
}

func (x *roundTripProxy) response(net.Conn) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.responded = true
	return x.dropResponse == 0 || x.roundTrips < x.dropResponse
}

// reset starts counting at zero, and drops the responses from the given round trip on if it is not zero.
func (x *roundTripProxy) reset(dropResponse int) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.roundTrips, x.responded, x.dropResponse = 0, true, dropResponse
}

// disconnect loses the connection at the start of the given round trip. PostgreSQL only gets the
// request of that round trip when the returned function is called.
func (x *roundTripProxy) disconnect(roundTrip int) (forwardRequest func()) {
	x.reset(0)
	x.mu.Lock()
	defer x.mu.Unlock()
	delayed := make(chan struct{})
	x.disconnectAt, x.delayed = roundTrip, delayed
	return func() { close(delayed) }
}

func (x *roundTripProxy) count() int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.roundTrips
}

func (x *roundTripProxy) closeConnections() {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, conn := range x.conns {
		_ = conn.Close()
	}
	x.conns = nil
}

// takesTwoRoundTrips is whether the plugin sends an update in two round trips.
func (ps *PostgreSQLSuite) takesTwoRoundTrips() bool {
	return ps.pluginName == "postgres12_pgx"
}

func (ps *PostgreSQLSuite) newUpdateExecutionTest(connectAttrs map[string]string) *updateExecutionTest {
	t := ps.T()
	testData, tearDown := setUpPostgreSQLTest(t, ps.pluginName, connectAttrs)
	t.Cleanup(tearDown)
	db, err := sql.NewSQLDB(sqlplugin.DbKindMain, testData.Cfg, resolver.NewNoopResolver(), testData.Logger, metrics.NoopMetricsHandler)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	proxy := newRoundTripProxy(t, testData.Cfg.ConnectAddr)
	cfg := *testData.Cfg
	cfg.ConnectAddr = proxy.Addr().String()
	cfg.MaxConns = 1
	factory := sql.NewFactory(cfg, resolver.NewNoopResolver(), testPostgreSQLClusterName, log.NewTestLogger(), metrics.NoopMetricsHandler, serialization.NewSerializer())
	t.Cleanup(factory.Close)
	shardStore, err := factory.NewShardStore()
	require.NoError(t, err)
	executionStore, err := factory.NewExecutionStore()
	require.NoError(t, err)

	s := &updateExecutionTest{
		ExecutionMutableStateSuite: NewExecutionMutableStateSuite(t, shardStore, executionStore, serialization.NewSerializer(), testData.Logger),
		proxy:                      proxy,
		db:                         db,
		takesTwoRoundTrips:         ps.takesTwoRoundTrips(),
	}
	s.newWorkflow(t)
	return s
}

// newWorkflow replaces the workflow and its shard by new ones for the test t.
func (s *updateExecutionTest) newWorkflow(t *testing.T) {
	s.SetT(t)
	s.SetupTest()
	s.ProtoAssertions = protorequire.New(t)
	s.T().Cleanup(s.Cancel)
	s.branchToken, s.snapshot, s.events = s.CreateWorkflow(
		10,
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		1,
	)
	s.mutations = nil
}

// newRequest returns a valid update of the workflow with a history event and a transfer task.
func (s *updateExecutionTest) newRequest() *p.UpdateWorkflowExecutionRequest {
	eventID, version := s.snapshot.NextEventID, s.snapshot.DBRecordVersion
	if len(s.mutations) > 0 {
		last := s.mutations[len(s.mutations)-1]
		eventID, version = last.NextEventID, last.DBRecordVersion
	}
	mutation, events := RandomMutation(
		s.T(),
		s.NamespaceID,
		s.WorkflowID,
		s.RunID,
		eventID,
		10,
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		version+1,
		s.branchToken,
	)
	mutation.ClearBufferedEvents, mutation.NewBufferedEvents = false, nil // always send the same statements
	// More than one entry would make the encoding, and so the current execution row, vary.
	requestID := mutation.ExecutionState.CreateRequestId
	mutation.ExecutionState.RequestIds = map[string]*persistencespb.RequestIDInfo{requestID: {}}
	// PostgreSQL stores microseconds, and lib/pq leaves it to round the rest.
	mutation.ExecutionState.StartTime = timestamppb.New(RandomTime().AsTime().Truncate(time.Microsecond))
	mutation.Tasks[tasks.CategoryTransfer] = []tasks.Task{&tasks.CloseExecutionTask{
		WorkflowKey: definition.NewWorkflowKey(s.NamespaceID, s.WorkflowID, s.RunID),
		TaskID:      eventID,
	}}
	return &p.UpdateWorkflowExecutionRequest{
		ShardID:                s.ShardID,
		RangeID:                s.RangeID,
		Mode:                   p.UpdateWorkflowModeUpdateCurrent,
		ArchetypeID:            chasm.WorkflowArchetypeID,
		UpdateWorkflowMutation: *mutation,
		UpdateWorkflowEvents:   events,
	}
}

func (s *updateExecutionTest) update(ctx context.Context, request *p.UpdateWorkflowExecutionRequest) error {
	_, err := s.ExecutionManager.UpdateWorkflowExecution(ctx, request)
	return err
}

func (s *updateExecutionTest) requireUpdate(request *p.UpdateWorkflowExecutionRequest) {
	s.T().Helper()
	s.Require().NoError(s.update(s.Ctx, request))
	s.saved(request)
}

func (s *updateExecutionTest) saved(request *p.UpdateWorkflowExecutionRequest) {
	s.mutations = append(s.mutations, &request.UpdateWorkflowMutation)
	s.events = append(s.events, request.UpdateWorkflowEvents...)
}

// requireSavedState requires that exactly the updates passed to saved are in the database.
func (s *updateExecutionTest) requireSavedState() {
	s.T().Helper()
	s.AssertMSEqualWithDB(chasm.WorkflowArchetypeID, s.cloneSnapshot(), s.mutations...)
	if s.takesTwoRoundTrips {
		s.AssertHEEqualWithDB(s.branchToken, s.events)
	} else { // has saved the events before anything is checked
		s.AssertHEPrefixWithDB(s.branchToken, s.events)
	}
	s.requireCount(len(s.mutations), `SELECT count(*) FROM transfer_tasks WHERE shard_id = $1`, s.ShardID)
}

// cloneSnapshot copies what AssertMSEqualWithDB changes.
func (s *updateExecutionTest) cloneSnapshot() *p.WorkflowSnapshot {
	snapshot := *s.snapshot
	snapshot.ActivityInfos = maps.Clone(snapshot.ActivityInfos)
	snapshot.TimerInfos = maps.Clone(snapshot.TimerInfos)
	snapshot.ChildExecutionInfos = maps.Clone(snapshot.ChildExecutionInfos)
	snapshot.RequestCancelInfos = maps.Clone(snapshot.RequestCancelInfos)
	snapshot.SignalInfos = maps.Clone(snapshot.SignalInfos)
	snapshot.SignalRequestedIDs = maps.Clone(snapshot.SignalRequestedIDs)
	snapshot.ChasmNodes = maps.Clone(snapshot.ChasmNodes)
	return &snapshot
}

func (s *updateExecutionTest) requireCount(want int, query string, args ...any) {
	s.T().Helper()
	var got int
	s.Require().NoError(s.db.(sqlplugin.Conn).GetContext(s.Ctx, &got, query, args...))
	s.Require().Equal(want, got)
}

func (s *updateExecutionTest) exec(query string, args ...any) {
	s.T().Helper()
	_, err := s.db.(sqlplugin.Conn).ExecContext(s.Ctx, query, args...)
	s.Require().NoError(err)
}

func (ps *PostgreSQLSuite) TestPostgreSQLUpdateExecutionRoundTrips() {
	modes := []string{ps.connectAttrs["default_query_exec_mode"]}
	if ps.takesTwoRoundTrips() && modes[0] == "" {
		modes = append(modes, "cache_describe", "describe_exec", "exec")
	}
	for _, mode := range modes {
		ps.Run(mode, func() {
			t := ps.T()
			attrs := maps.Clone(ps.connectAttrs)
			if mode != "" {
				attrs = map[string]string{"default_query_exec_mode": mode}
			}
			s := ps.newUpdateExecutionTest(attrs)

			// The first update prepares the statements.
			s.requireUpdate(s.newRequest())
			s.requireUpdate(s.newRequest())
			for _, currentRow := range []struct {
				changes      bool
				transactions int // that wrote the executions row and the current_executions row
			}{{true, 1}, {false, 2}} {
				request := s.newRequest()
				if !currentRow.changes {
					request.UpdateWorkflowMutation.ExecutionState = proto.CloneOf(s.mutations[len(s.mutations)-1].ExecutionState)
				}
				s.proxy.reset(0)
				s.requireUpdate(request)
				roundTrips := s.proxy.count()

				switch {
				case mode == "describe_exec":
					require.Equal(t, 4, roundTrips) // describes the statements of each batch first
				case ps.takesTwoRoundTrips():
					require.Equal(t, 2, roundTrips)
				default:
					require.Greater(t, roundTrips, 2)
				}
				s.requireCount(currentRow.transactions, `SELECT count(DISTINCT x) FROM (
					SELECT xmin::text AS x FROM executions WHERE shard_id = $1
					UNION ALL SELECT xmin::text FROM current_executions WHERE shard_id = $1
				) AS rows`, s.ShardID)
			}
			s.requireSavedState()

			transactions := 2
			if ps.takesTwoRoundTrips() {
				transactions = 1
			}
			last := s.mutations[len(s.mutations)-1]
			s.requireCount(transactions, `SELECT count(DISTINCT x) FROM (
				SELECT xmin::text AS x FROM executions WHERE shard_id = $1
				UNION ALL SELECT xmin::text FROM history_node WHERE shard_id = $1 AND node_id = $2
			) AS rows`, s.ShardID, last.NextEventID-1)
		})
	}
}

func (ps *PostgreSQLSuite) TestPostgreSQLUpdateExecutionModes() {
	s := ps.newUpdateExecutionTest(ps.connectAttrs)
	for name, tc := range map[string]struct {
		state   enumsspb.WorkflowExecutionState
		status  enumspb.WorkflowExecutionStatus
		prepare func(request *p.UpdateWorkflowExecutionRequest)
		newRun  bool
	}{
		"ignore current": {
			state:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			prepare: func(request *p.UpdateWorkflowExecutionRequest) {
				request.Mode = p.UpdateWorkflowModeIgnoreCurrent
			},
		},
		"bypass current": {
			state:  enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			prepare: func(request *p.UpdateWorkflowExecutionRequest) {
				request.Mode = p.UpdateWorkflowModeBypassCurrent
				s.exec(`DELETE FROM current_executions WHERE shard_id = $1`, s.ShardID)
			},
		},
		"new run": {
			state:   enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			status:  enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW,
			prepare: s.addNewRun,
			newRun:  true,
		},
	} {
		ps.Run(name, func() {
			for range 2 { // the first update prepares the statements
				s.newWorkflow(ps.T())
				request := s.newRequest()
				request.UpdateWorkflowMutation.ExecutionState.State = tc.state
				request.UpdateWorkflowMutation.ExecutionState.Status = tc.status
				tc.prepare(request)
				s.proxy.reset(0)
				s.requireUpdate(request)
			}
			roundTrips := s.proxy.count()
			if ps.takesTwoRoundTrips() && !tc.newRun {
				ps.Equal(2, roundTrips)
			} else {
				ps.Greater(roundTrips, 2)
			}
			s.requireSavedState()
		})
	}
}

// addNewRun makes request also start another run of the workflow.
func (s *updateExecutionTest) addNewRun(request *p.UpdateWorkflowExecutionRequest) {
	runID := uuid.NewString()
	branchToken := RandomBranchToken(s.NamespaceID, s.WorkflowID, runID, s.HistoryBranchUtil)
	request.NewWorkflowSnapshot, request.NewWorkflowEvents = RandomSnapshot(
		s.T(),
		s.NamespaceID,
		s.WorkflowID,
		runID,
		1,
		10,
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		1,
		branchToken,
	)
}

func (ps *PostgreSQLSuite) TestPostgreSQLUpdateExecutionFailedChecks() {
	s := ps.newUpdateExecutionTest(ps.connectAttrs)
	for name, tc := range updateExecutionFailures(s) {
		ps.Run(name, func() {
			t := ps.T()
			s.newWorkflow(t)
			s.requireUpdate(s.newRequest())
			request := s.newRequest()
			tc.prepare(request)

			tc.check(t, s.update(s.Ctx, request))

			if !tc.executionIsMissing {
				s.requireSavedState()
			}
			s.requireNoOpenTransaction()
		})
	}
}

// requireNoOpenTransaction requires that no statement or transaction of a client is still running.
func (s *updateExecutionTest) requireNoOpenTransaction() {
	s.T().Helper()
	s.requireCount(0, openTransactionsQuery)
}

const openTransactionsQuery = `SELECT count(*) FROM pg_stat_activity
	WHERE datname = current_database() AND backend_type = 'client backend' AND pid <> pg_backend_pid() AND state <> 'idle'`

type updateExecutionFailure struct {
	prepare            func(request *p.UpdateWorkflowExecutionRequest)
	check              func(t *testing.T, err error)
	executionIsMissing bool
}

func updateExecutionFailures(s *updateExecutionTest) map[string]updateExecutionFailure {
	unavailable := func(message string) func(*testing.T, error) {
		return func(t *testing.T, err error) {
			var unavailable *serviceerror.Unavailable
			require.ErrorAs(t, err, &unavailable)
			require.ErrorContains(t, err, message)
		}
	}
	currentRunConflict := func(runID func() string) func(*testing.T, error) {
		return func(t *testing.T, err error) {
			var conflict *p.CurrentWorkflowConditionFailedError
			require.ErrorAs(t, err, &conflict)
			current := s.mutations[0].ExecutionState
			require.Equal(t, runID(), conflict.RunID)
			require.Equal(t, current.State, conflict.State)
			require.Equal(t, current.Status, conflict.Status)
			require.Contains(t, conflict.RequestIDs, current.CreateRequestId)
			require.EqualValues(t, 10, conflict.LastWriteVersion)
		}
	}
	staleVersion := func(t *testing.T, err error) {
		var conflict *p.WorkflowConditionFailedError
		require.ErrorAs(t, err, &conflict)
		require.Equal(t, s.mutations[0].DBRecordVersion, conflict.DBRecordVersion)
		require.Equal(t, s.mutations[0].NextEventID, conflict.NextEventID)
	}
	repeatTask := func(request *p.UpdateWorkflowExecutionRequest) {
		request.UpdateWorkflowMutation.Tasks = s.mutations[0].Tasks
	}
	otherRunID := uuid.NewString()

	return map[string]updateExecutionFailure{
		"stale range ID": {
			prepare: func(request *p.UpdateWorkflowExecutionRequest) { request.RangeID-- },
			check: func(t *testing.T, err error) {
				var lost *p.ShardOwnershipLostError
				require.ErrorAs(t, err, &lost)
				require.Equal(t, s.ShardID, lost.ShardID)
			},
		},
		"missing shard": {
			prepare: func(*p.UpdateWorkflowExecutionRequest) {
				s.exec(`DELETE FROM shards WHERE shard_id = $1`, s.ShardID)
			},
			check: unavailable("does not exist"),
		},
		"other run is current": {
			prepare: func(*p.UpdateWorkflowExecutionRequest) {
				s.exec(`UPDATE current_executions SET run_id = $1 WHERE shard_id = $2`, primitives.MustParseUUID(otherRunID), s.ShardID)
			},
			check: currentRunConflict(func() string { return otherRunID }),
		},
		"no run is current": {
			prepare: func(*p.UpdateWorkflowExecutionRequest) {
				s.exec(`DELETE FROM current_executions WHERE shard_id = $1`, s.ShardID)
			},
			check: unavailable("Unable to load current record"),
		},
		"bypassed run is current": {
			prepare: func(request *p.UpdateWorkflowExecutionRequest) {
				request.Mode = p.UpdateWorkflowModeBypassCurrent
				request.UpdateWorkflowMutation.ExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE
			},
			check: currentRunConflict(func() string { return s.RunID }),
		},
		"stale record version": {
			prepare: func(request *p.UpdateWorkflowExecutionRequest) { request.UpdateWorkflowMutation.DBRecordVersion-- },
			check:   staleVersion,
		},
		"missing execution": {
			prepare: func(*p.UpdateWorkflowExecutionRequest) {
				s.exec(`DELETE FROM executions WHERE shard_id = $1`, s.ShardID)
			},
			check: func(t *testing.T, err error) {
				var failed *p.ConditionFailedError
				require.ErrorAs(t, err, &failed)
			},
			executionIsMissing: true,
		},
		"duplicate task": {
			prepare: repeatTask,
			check:   unavailable("createTransferTasks failed"),
		},
		"stale record version and duplicate task": {
			prepare: func(request *p.UpdateWorkflowExecutionRequest) {
				repeatTask(request)
				request.UpdateWorkflowMutation.DBRecordVersion--
			},
			check: staleVersion,
		},
	}
}

// lockShard blocks updates until the returned function is called.
func (s *updateExecutionTest) lockShard() (unlock func()) {
	tx, err := s.db.BeginTx(s.Ctx)
	s.Require().NoError(err)
	_, err = tx.WriteLockShards(s.Ctx, sqlplugin.ShardsFilter{ShardID: s.ShardID})
	s.Require().NoError(err)
	return func() { s.Require().NoError(tx.Rollback()) }
}

// updateBlocked starts an update and returns once it waits for the lock of lockShard.
func (s *updateExecutionTest) updateBlocked(ctx context.Context, request *p.UpdateWorkflowExecutionRequest) <-chan error {
	return s.blocked(func() error { return s.update(ctx, request) })
}

// blocked starts write and returns once it waits for a lock.
func (s *updateExecutionTest) blocked(write func() error) <-chan error {
	result := make(chan error, 1)
	go func() { result <- write() }()
	await.Require(s.Ctx, s.T(), func(t *await.T) {
		var waiting int
		require.NoError(t, s.db.(sqlplugin.Conn).GetContext(s.Ctx, &waiting,
			`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`))
		require.Equal(t, 1, waiting)
	})
	return result
}

func (s *updateExecutionTest) awaitNoOpenTransaction() {
	await.Require(s.Ctx, s.T(), func(t *await.T) {
		var open int
		require.NoError(t, s.db.(sqlplugin.Conn).GetContext(s.Ctx, &open, openTransactionsQuery))
		require.Zero(t, open)
	})
}

// Writes to a run lock its execution row before its other rows. Two of them could deadlock otherwise.
func (ps *PostgreSQLSuite) TestPostgreSQLExecutionLockOrder() {
	s := ps.newUpdateExecutionTest(ps.connectAttrs)
	update := func(request *p.UpdateWorkflowExecutionRequest) error { return s.update(s.Ctx, request) }
	for name, tc := range map[string]struct {
		staleBy int64
		write   func(request *p.UpdateWorkflowExecutionRequest) error
		want    any // target for errors.As, or nil
	}{
		"update":       {write: update},
		"stale update": {staleBy: 1, write: update, want: new(*p.WorkflowConditionFailedError)},
		"deletion": {write: func(*p.UpdateWorkflowExecutionRequest) error {
			return s.ExecutionManager.DeleteWorkflowExecution(s.Ctx, &p.DeleteWorkflowExecutionRequest{
				ShardID:     s.ShardID,
				NamespaceID: s.NamespaceID,
				WorkflowID:  s.WorkflowID,
				RunID:       s.RunID,
				ArchetypeID: chasm.WorkflowArchetypeID,
			})
		}},
	} {
		ps.Run(name, func() {
			t := ps.T()
			s.newWorkflow(t)
			request := s.newRequest()
			request.UpdateWorkflowMutation.UpsertActivityInfos = maps.Clone(s.snapshot.ActivityInfos)
			request.UpdateWorkflowMutation.DBRecordVersion -= tc.staleBy
			tx, err := s.db.BeginTx(s.Ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			_, _, err = tx.WriteLockExecutions(s.Ctx, sqlplugin.ExecutionsFilter{
				ShardID:     s.ShardID,
				NamespaceID: primitives.MustParseUUID(s.NamespaceID),
				WorkflowID:  s.WorkflowID,
				RunID:       primitives.MustParseUUID(s.RunID),
			})
			require.NoError(t, err)

			result := s.blocked(func() error { return tc.write(request) })
			_, err = tx.(sqlplugin.Conn).ExecContext(s.Ctx,
				`SELECT 1 FROM activity_info_maps WHERE shard_id = $1 FOR UPDATE NOWAIT`, s.ShardID)
			require.NoError(t, err)

			require.NoError(t, tx.Rollback())
			if tc.want == nil {
				require.NoError(t, <-result)
			} else {
				require.ErrorAs(t, <-result, tc.want)
			}
		})
	}
}

// The history tree row of a new branch is only written by the update that does not queue its statements.
func (ps *PostgreSQLSuite) TestPostgreSQLUpdateExecutionNewBranch() {
	s := ps.newUpdateExecutionTest(ps.connectAttrs)
	request := s.newRequest()
	newBranch := *request.UpdateWorkflowEvents[0]
	newBranch.BranchToken = RandomBranchToken(s.NamespaceID, s.WorkflowID, s.RunID, s.HistoryBranchUtil)
	newBranch.Events = []*historypb.HistoryEvent{proto.CloneOf(newBranch.Events[0])}
	newBranch.Events[0].EventId = common.FirstEventID
	request.UpdateWorkflowEvents = append(request.UpdateWorkflowEvents, &newBranch)

	s.Require().NoError(s.update(s.Ctx, request))
	s.requireCount(2, `SELECT count(*) FROM history_tree WHERE shard_id = $1`, s.ShardID)
}

func (ps *PostgreSQLSuite) TestPostgreSQLUpdateExecutionInterrupted() {
	if !ps.takesTwoRoundTrips() {
		ps.T().Skip("requires an update in two round trips")
	}
	s := ps.newUpdateExecutionTest(ps.connectAttrs)

	ps.Run("timeout before the commit", func() {
		t := ps.T()
		s.newWorkflow(t)
		unlock := s.lockShard()
		ctx, cancel := context.WithCancel(s.Ctx)
		defer cancel()
		blocked := s.updateBlocked(ctx, s.newRequest())

		waitingCtx, cancelWaiting := context.WithTimeout(s.Ctx, 10*time.Millisecond)
		defer cancelWaiting()
		err := s.update(waitingCtx, s.newRequest())
		requireUnknownOutcome(t, err, context.DeadlineExceeded) // while waiting for the connection

		cancel()
		requireUnknownOutcome(t, <-blocked, context.Canceled)

		unlock()
		s.awaitNoOpenTransaction()
		s.requireSavedState()
		s.requireUpdate(s.newRequest())
	})

	for name, tc := range map[string]struct{ table, statement string }{
		"statement without a check fails":      {table: "timer_info_maps", statement: "INSERT INTO timer_info_maps"},
		"statement sent with the commit fails": {table: "current_executions", statement: "updateCurrentExecution"},
	} {
		ps.Run(name, func() {
			t := ps.T()
			s.newWorkflow(t)
			s.requireUpdate(s.newRequest())
			s.exec(`CREATE FUNCTION fail_write() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'failed by test'; END $$`)
			s.exec(`CREATE TRIGGER fail_write BEFORE INSERT OR UPDATE ON ` + tc.table + ` FOR EACH ROW EXECUTE FUNCTION fail_write()`)

			err := s.update(s.Ctx, s.newRequest())
			s.exec(`DROP FUNCTION fail_write CASCADE`)

			var unavailable *serviceerror.Unavailable
			require.ErrorAs(t, err, &unavailable)
			require.ErrorContains(t, err, "failed by test")
			require.ErrorContains(t, err, tc.statement)
			s.requireNoOpenTransaction()
			s.requireSavedState()
			s.requireUpdate(s.newRequest())
		})
	}

	ps.Run("transaction has ended", func() {
		t := ps.T()
		s.newWorkflow(t)
		tx, err := s.db.(sqlplugin.TxQueuer).BeginQueuedTx(s.Ctx)
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
		require.NoError(t, tx.Rollback())
		require.ErrorIs(t, tx.Send(), stdsql.ErrTxDone)
		require.ErrorIs(t, tx.Commit(), stdsql.ErrTxDone)
	})

	ps.Run("statement cannot be prepared", func() {
		t := ps.T()
		s.newWorkflow(t)
		s.exec(`ALTER TABLE timer_info_maps RENAME COLUMN data TO renamed_by_test`)
		request := s.newRequest()
		for range 2 { // the connection has only prepared the insert of one row
			maps.Copy(request.UpdateWorkflowMutation.UpsertTimerInfos, RandomStringTimerInfoMap())
		}
		err := s.update(s.Ctx, request)
		s.exec(`ALTER TABLE timer_info_maps RENAME COLUMN renamed_by_test TO data`)

		var unavailable *serviceerror.Unavailable
		require.ErrorAs(t, err, &unavailable)
		require.ErrorContains(t, err, "INSERT INTO timer_info_maps")
		s.requireNoOpenTransaction()
		s.requireSavedState()
		s.requireUpdate(s.newRequest())
	})

	ps.Run("no response to the commit", func() {
		t := ps.T()
		s.newWorkflow(t)
		s.requireUpdate(s.newRequest())
		request := s.newRequest()
		ctx, cancel := context.WithTimeout(s.Ctx, 500*time.Millisecond)
		defer cancel()

		s.proxy.reset(2)
		err := s.update(ctx, request)
		s.proxy.reset(0)

		requireUnknownOutcome(t, err, context.DeadlineExceeded)
		s.requireSavedVersion(1, request)
		s.saved(request)
		s.requireUpdate(s.newRequest())
	})

	// The commit of the first attempt has not run yet, so the error of the retry must leave the outcome open.
	ps.Run("retry before the outcome of the commit is known", func() {
		t := ps.T()
		s.newWorkflow(t)
		time.Sleep(1100 * time.Millisecond) //nolint:forbidigo // the pool is only opened again a second after it was opened last
		s.requireUpdate(s.newRequest())     // pgx checks connections that were idle for a second
		manager := p.NewExecutionPersistenceRetryableClient(
			s.ExecutionManager, common.CreatePersistenceClientRetryPolicy(), client.IsPersistenceTransientError)
		request := s.newRequest()
		ctx, cancel := context.WithTimeout(s.Ctx, time.Second)
		defer cancel()

		forwardCommit := s.proxy.disconnect(2)
		_, err := manager.UpdateWorkflowExecution(ctx, request)

		requireUnknownOutcome(t, err, context.DeadlineExceeded)
		s.requireSavedVersion(0, request)
		forwardCommit()
		s.awaitNoOpenTransaction()
		s.requireSavedVersion(1, request)
		s.saved(request)
		s.requireUpdate(s.newRequest())
	})

	ps.Run("connection lost before the commit", func() {
		t := ps.T()
		s.newWorkflow(t)
		unlock := s.lockShard()
		blocked := s.updateBlocked(s.Ctx, s.newRequest())
		s.proxy.closeConnections()
		var unavailable *serviceerror.Unavailable
		require.ErrorAs(t, <-blocked, &unavailable)

		unlock()
		s.awaitNoOpenTransaction()
		request := s.newRequest()
		// The pool is only opened again a second after it was opened last.
		await.Require(s.Ctx, t, func(t *await.T) { require.NoError(t, s.update(s.Ctx, request)) })
		s.saved(request)
		s.requireSavedState()
	})

	ps.Run("pooled connection lost", func() {
		s.newWorkflow(ps.T())
		s.requireUpdate(s.newRequest())
		s.proxy.closeConnections()
		time.Sleep(1100 * time.Millisecond) //nolint:forbidigo // pgx checks connections that were idle for a second
		s.requireUpdate(s.newRequest())
		s.requireSavedState()
	})
}

// requireSavedVersion requires the number of executions rows with the version that request writes.
func (s *updateExecutionTest) requireSavedVersion(want int, request *p.UpdateWorkflowExecutionRequest) {
	s.T().Helper()
	s.requireCount(want, `SELECT count(*) FROM executions WHERE shard_id = $1 AND db_record_version = $2`,
		s.ShardID, request.UpdateWorkflowMutation.DBRecordVersion)
}

// requireUnknownOutcome requires an error that makes the shard reacquire.
func requireUnknownOutcome(t *testing.T, err error, cause error) {
	t.Helper()
	require.ErrorIs(t, err, cause)
	require.True(t, p.OperationPossiblySucceeded(err))
}
