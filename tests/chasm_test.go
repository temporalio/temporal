package tests

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/tests"
	testspb "go.temporal.io/server/chasm/lib/tests/gen/testspb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/debug"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testvars"
	historytasks "go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	chasmTestTimeout = 10 * time.Second * debug.TimeoutMultiplier
)

// ChasmSuite runs CHASM functional tests using a pooled dedicated cluster.
type ChasmSuite struct {
	parallelsuite.Suite[*ChasmSuite]
}

func TestChasmSuite(t *testing.T) {
	parallelsuite.Run(t, &ChasmSuite{})
}

// chasmTestEnv bundles a TestEnv with the CHASM engine context derived from it.
type chasmTestEnv struct {
	*testcore.TestEnv
	chasmCtx context.Context
}

// newChasmTestEnv creates a chasmTestEnv backed by a dedicated cluster with
// EnableChasm overridden for the test. Additional options are applied after the defaults.
func newChasmTestEnv(suiteContext context.Context, t *testing.T, opts ...testcore.TestOption) chasmTestEnv {
	t.Helper()

	// WithDedicatedCluster acquires an exclusive pooled slot — no fresh cluster
	// creation per test, unlike passing startup dynamic config.
	env := testcore.NewEnv(
		t,
		append([]testcore.TestOption{
			testcore.WithDedicatedCluster(),
			testcore.WithWorkerService("delete namespace workflow"),
			testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
			testcore.WithDynamicConfig(dynamicconfig.DeleteNamespaceUseChasmDeleteExecution, true),
		}, opts...)...,
	)

	chasmCtx, err := env.GetTestCluster().Host().ChasmContext(suiteContext)
	require.NoError(t, err)

	return chasmTestEnv{TestEnv: env, chasmCtx: chasmCtx}
}

func (s *ChasmSuite) TestNewPayloadStore() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	_, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID:      cenv.NamespaceID(),
			StoreID:          tv.Any().String(),
			IDReusePolicy:    chasm.BusinessIDReusePolicyRejectDuplicate,
			IDConflictPolicy: chasm.BusinessIDConflictPolicyFail,
		},
	)
	s.NoError(err)
}

func (s *ChasmSuite) TestPollComponentWaitForExecution() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()
	key := chasm.ExecutionKey{NamespaceID: cenv.NamespaceID().String(), BusinessID: testvars.New(s.T()).WorkflowID()}
	ref := chasm.NewComponentRef[*tests.PayloadStore](key)

	// Ensure the poll has looked up the missing execution before creating it.
	lookup := cenv.InjectFailpoint(faultinjection.FailpointWrapper(config.ExecutionStoreName, "GetCurrentExecution").After())
	waitBlocked := lookup.Block()
	emptyStore := make(chan struct{}, 1)
	type result struct {
		runID string
		err   error
	}
	done := make(chan result, 1)
	go func() {
		runID, _, err := chasm.PollComponent(ctx, ref,
			func(store *tests.PayloadStore, ctx chasm.Context, _ chasm.NoValue) (string, bool, error) {
				if store.State.GetTotalCount() == 0 {
					select {
					case emptyStore <- struct{}{}:
					default:
					}
					return "", false, nil
				}
				return ctx.ExecutionKey().RunID, true, nil
			}, nil, chasm.WithWaitForExecution())
		done <- result{runID, err}
	}()
	s.NoError(waitBlocked(ctx))
	lookup.Disable()
	started, err := tests.NewPayloadStoreHandler(ctx, tests.NewPayloadStoreRequest{
		NamespaceID: cenv.NamespaceID(),
		StoreID:     key.BusinessID,
	})
	s.NoError(err)
	select {
	case <-emptyStore:
	case got := <-done:
		s.FailNow("poll returned before the first payload", "result: %+v", got)
	case <-ctx.Done():
		s.FailNow("poll did not observe execution creation", "error: %v", ctx.Err())
	}

	_, err = tests.AddPayloadHandler(ctx, tests.AddPayloadRequest{
		NamespaceID: cenv.NamespaceID(),
		StoreID:     key.BusinessID,
		PayloadKey:  "first",
		Payload:     payload.EncodeString("value"),
	})
	s.NoError(err)
	got := s.Rcv(done)
	s.NoError(got.err)
	s.Equal(started.RunID, got.runID)
}

func (s *ChasmSuite) TestPayloadStoreSpeculativeAutoPersist() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())
	storeID := tv.WorkflowID()
	startResp, err := tests.NewPayloadStoreHandler(cenv.chasmCtx, tests.NewPayloadStoreRequest{
		NamespaceID: cenv.NamespaceID(),
		StoreID:     storeID,
	})
	s.NoError(err)

	wantPayload := payload.EncodeString("speculative-value")
	updateStartedAt := time.Now()
	_, _, err = chasm.UpdateComponent(
		cenv.chasmCtx,
		chasm.NewComponentRef[*tests.PayloadStore](chasm.ExecutionKey{
			NamespaceID: cenv.NamespaceID().String(),
			BusinessID:  storeID,
			RunID:       startResp.RunID,
		}),
		(*tests.PayloadStore).AddPayload,
		tests.AddPayloadRequest{PayloadKey: "speculative", Payload: wantPayload},
		chasm.WithSpeculative(),
	)
	s.NoError(err)

	// Poll persistence directly so no foreground operation can flush the cached transition.
	shardID := common.WorkflowIDToHistoryShard(
		cenv.NamespaceID().String(), storeID, cenv.GetTestClusterConfig().HistoryConfig.NumHistoryShards,
	)
	s.Await(func(s *ChasmSuite) {
		persisted, err := cenv.GetTestCluster().ExecutionManager().GetWorkflowExecution(s.Context(), &persistence.GetWorkflowExecutionRequest{
			ShardID:     shardID,
			NamespaceID: cenv.NamespaceID().String(),
			WorkflowID:  storeID,
			RunID:       startResp.RunID,
			ArchetypeID: tests.ArchetypeID,
		})
		s.NoError(err)
		payloadNode := persisted.State.ChasmNodes["Payloads#speculative"]
		s.NotNil(payloadNode)
		persistedPayload := &commonpb.Payload{}
		s.NoError(serialization.Decode(payloadNode.GetData(), persistedPayload))
		protorequire.ProtoEqual(s.T(), wantPayload, persistedPayload)
	}, await.Timeout(chasmTestTimeout), await.PollFixed(50*time.Millisecond))

	elapsed := time.Since(updateStartedAt)
	s.Greater(elapsed, time.Second)
	s.T().Logf("Speculative state persisted after %s", elapsed)

	cenv.CloseShard(cenv.NamespaceID().String(), storeID)
	got, err := tests.GetPayloadHandler(cenv.chasmCtx, tests.GetPayloadRequest{
		NamespaceID: cenv.NamespaceID(),
		StoreID:     storeID,
		PayloadKey:  "speculative",
	})
	s.NoError(err)
	protorequire.ProtoEqual(s.T(), wantPayload, got.Payload)
	desc, err := tests.DescribePayloadStoreHandler(cenv.chasmCtx, tests.DescribePayloadStoreRequest{
		NamespaceID: cenv.NamespaceID(),
		StoreID:     storeID,
	})
	s.NoError(err)
	s.Equal(int64(1), desc.State.TotalCount)
	s.Equal(int64(len(wantPayload.Data)), desc.State.TotalSize)
}

func (s *ChasmSuite) TestNewPayloadStore_ConflictPolicy_UseExisting() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()

	resp, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID:      cenv.NamespaceID(),
			StoreID:          storeID,
			IDReusePolicy:    chasm.BusinessIDReusePolicyRejectDuplicate,
			IDConflictPolicy: chasm.BusinessIDConflictPolicyFail,
		},
	)
	s.NoError(err)

	currentRunID := resp.RunID

	resp, err = tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID:      cenv.NamespaceID(),
			StoreID:          storeID,
			IDReusePolicy:    chasm.BusinessIDReusePolicyRejectDuplicate,
			IDConflictPolicy: chasm.BusinessIDConflictPolicyFail,
		},
	)
	s.ErrorAs(err, new(*chasm.ExecutionAlreadyStartedError))

	resp, err = tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID:      cenv.NamespaceID(),
			StoreID:          storeID,
			IDReusePolicy:    chasm.BusinessIDReusePolicyRejectDuplicate,
			IDConflictPolicy: chasm.BusinessIDConflictPolicyUseExisting,
		},
	)
	s.NoError(err)
	s.Equal(currentRunID, resp.RunID)
}

func (s *ChasmSuite) TestPayloadStore_UpdateComponent() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()
	_, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)

	_, err = tests.AddPayloadHandler(
		ctx,
		tests.AddPayloadRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
			PayloadKey:  "key1",
			Payload:     payload.EncodeString("value1"),
		},
	)
	s.NoError(err)

	descResp, err := tests.DescribePayloadStoreHandler(
		ctx,
		tests.DescribePayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)
	s.Equal(int64(1), descResp.State.TotalCount)
	s.Positive(descResp.State.TotalSize)
}

// TestPayloadStore_UpdateComponent_RequestIDDedup verifies UpdateComponent request ID dedup end to end:
// update request IDs are recorded in the CHASM request IDs data node and start request IDs in the execution
// state, and the two are deduplicated independently.
func (s *ChasmSuite) TestPayloadStore_UpdateComponent_RequestIDDedup() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()
	startRequestID := tv.Any().String()
	_, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
			RequestID:   startRequestID,
		},
	)
	s.NoError(err)

	addPayload := func(key, requestID string) error {
		_, err := tests.AddPayloadHandler(
			ctx,
			tests.AddPayloadRequest{
				NamespaceID: cenv.NamespaceID(),
				StoreID:     storeID,
				PayloadKey:  key,
				Payload:     payload.EncodeString(key),
				RequestID:   requestID,
			},
		)
		return err
	}

	requestID1 := tv.Any().String()
	requestID2 := tv.Any().String()
	s.NoError(addPayload("key1", requestID1))

	// Reusing a request ID is rejected without applying the update.
	err = addPayload("key2", requestID1)
	var failedPrecondition *serviceerror.FailedPrecondition
	s.ErrorAs(err, &failedPrecondition)

	// A different request ID is applied.
	s.NoError(addPayload("key3", requestID2))

	// The start request ID isn't an update request ID, so an update reusing it is applied.
	s.NoError(addPayload("key4", startRequestID))

	descResp, err := tests.DescribePayloadStoreHandler(
		ctx,
		tests.DescribePayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)
	s.Equal(int64(3), descResp.State.TotalCount, "the rejected update must not have been applied")

	// Check where the request IDs were persisted.
	adminDescResp, err := cenv.AdminClient().DescribeMutableState(s.Context(), &adminservice.DescribeMutableStateRequest{
		Namespace: cenv.Namespace().String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: storeID,
		},
		ArchetypeId: tests.ArchetypeID,
	})
	s.NoError(err)
	dbState := adminDescResp.GetDatabaseMutableState()
	requestIDsNode, ok := dbState.GetChasmNodes()["__chasm_requestIDs"]
	s.True(ok)
	requestIDs := &persistencespb.ChasmRequestIDs{}
	s.NoError(serialization.Decode(requestIDsNode.GetData(), requestIDs))
	s.ElementsMatch([]string{requestID1, requestID2, startRequestID}, slices.Collect(maps.Keys(requestIDs.GetRequestIds())))
	executionRequestIDs := slices.Collect(maps.Keys(dbState.GetExecutionState().GetRequestIds()))
	s.ElementsMatch([]string{startRequestID}, executionRequestIDs)
}

func (s *ChasmSuite) TestPayloadStoreRequestIDDedupAcrossFlagChanges() {
	for _, enabledOnRecord := range []bool{false, true} {
		s.Run(fmt.Sprintf("EnabledOnRecord=%t", enabledOnRecord), func(s *ChasmSuite) {
			cenv := newChasmTestEnv(s.Context(), s.T())
			tv := testvars.New(s.T())
			cenv.OverrideDynamicConfig(dynamicconfig.EnableChasmRequestIDDataNode, enabledOnRecord)

			storeID := tv.WorkflowID()
			requestID := tv.RequestID()
			_, err := tests.NewPayloadStoreHandler(cenv.chasmCtx, tests.NewPayloadStoreRequest{
				NamespaceID: cenv.NamespaceID(),
				StoreID:     storeID,
			})
			s.NoError(err)

			addPayload := func(key string) error {
				_, err := tests.AddPayloadHandler(cenv.chasmCtx, tests.AddPayloadRequest{
					NamespaceID: cenv.NamespaceID(),
					StoreID:     storeID,
					PayloadKey:  key,
					Payload:     payload.EncodeString(key),
					RequestID:   requestID,
				})
				return err
			}
			s.NoError(addPayload("first"))

			cenv.OverrideDynamicConfig(dynamicconfig.EnableChasmRequestIDDataNode, !enabledOnRecord)
			cenv.CloseShard(cenv.NamespaceID().String(), storeID)

			err = addPayload("retry")
			var failedPrecondition *serviceerror.FailedPrecondition
			s.ErrorAs(err, &failedPrecondition)

			descResp, err := tests.DescribePayloadStoreHandler(cenv.chasmCtx, tests.DescribePayloadStoreRequest{
				NamespaceID: cenv.NamespaceID(),
				StoreID:     storeID,
			})
			s.NoError(err)
			s.Equal(int64(1), descResp.State.TotalCount)
		})
	}
}

func (s *ChasmSuite) TestPayloadStore_PureTask() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()
	_, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)

	_, err = tests.AddPayloadHandler(
		ctx,
		tests.AddPayloadRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
			PayloadKey:  "key1",
			Payload:     payload.EncodeString("value1"),
			TTL:         1 * time.Second,
		},
	)
	s.NoError(err)

	s.AwaitTrue(func() bool {
		descResp, err := tests.DescribePayloadStoreHandler(
			ctx,
			tests.DescribePayloadStoreRequest{
				NamespaceID: cenv.NamespaceID(),
				StoreID:     storeID,
			},
		)
		s.NoError(err)
		return descResp.State.TotalCount == 0
	})
}

func (s *ChasmSuite) TestListExecutions() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()
	createResp, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)

	visQuery := fmt.Sprintf("TemporalNamespaceDivision = '%d' AND PayloadStoreId = '%s'", tests.ArchetypeID, storeID)

	var visRecord *chasm.VisibilityExecutionInfo[*testspb.TestPayloadStore]
	s.AwaitTrue(
		func() bool {
			resp, err := chasm.ListExecutions[*tests.PayloadStore, *testspb.TestPayloadStore](ctx, &chasm.ListExecutionsRequest{
				NamespaceName: string(cenv.Namespace()),
				PageSize:      10,
				Query:         visQuery,
			})
			s.NoError(err)
			if len(resp.Executions) != 1 {
				return false
			}

			visRecord = resp.Executions[0]
			return true
		},
		testcore.AwaitESToSettle,
	)
	s.Equal(storeID, visRecord.BusinessID)
	s.Equal(createResp.RunID, visRecord.RunID)
	s.NotEmpty(visRecord.StartTime)
	s.Empty(visRecord.StateTransitionCount)

	totalCount := visRecord.ChasmMemo.TotalCount
	s.Equal(0, int(totalCount))
	totalSize := visRecord.ChasmMemo.TotalSize
	s.Equal(0, int(totalSize))
	totalCountSA, ok := chasm.SearchAttributeValue(visRecord.ChasmSearchAttributes, tests.PayloadTotalCountSearchAttribute)
	s.True(ok)
	s.Equal(0, int(totalCountSA))
	totalSizeSA, ok := chasm.SearchAttributeValue(visRecord.ChasmSearchAttributes, tests.PayloadTotalSizeSearchAttribute)
	s.True(ok)
	s.Equal(0, int(totalSizeSA))
	var scheduledByID string
	s.NoError(payload.Decode(visRecord.CustomSearchAttributes[sadefs.TemporalScheduledById], &scheduledByID))
	s.Equal(tests.TestScheduleID, scheduledByID)
	var archetypeIDStr string
	s.NoError(payload.Decode(visRecord.CustomSearchAttributes[sadefs.TemporalNamespaceDivision], &archetypeIDStr))
	parsedArchetypeID, err := strconv.ParseUint(archetypeIDStr, 10, 32)
	s.NoError(err)
	s.Equal(tests.ArchetypeID, chasm.ArchetypeID(parsedArchetypeID))

	addPayloadResp, err := tests.AddPayloadHandler(
		ctx,
		tests.AddPayloadRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
			PayloadKey:  "key1",
			Payload:     payload.EncodeString("value1"),
		},
	)
	s.NoError(err)

	s.AwaitTrue(
		func() bool {
			resp, err := chasm.ListExecutions[*tests.PayloadStore, *testspb.TestPayloadStore](ctx, &chasm.ListExecutionsRequest{
				NamespaceName: string(cenv.Namespace()),
				PageSize:      10,
				Query:         visQuery + " AND PayloadTotalCount > 0",
			})
			s.NoError(err)
			if len(resp.Executions) != 1 {
				return false
			}

			visRecord = resp.Executions[0]
			return visRecord.ChasmMemo.TotalCount == addPayloadResp.State.TotalCount
		},
		testcore.AwaitESToSettle,
	)
	// We validated Count memo field above, just checking for size here.
	s.Equal(addPayloadResp.State.TotalSize, visRecord.ChasmMemo.TotalSize)

	_, err = tests.ClosePayloadStoreHandler(
		ctx,
		tests.ClosePayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)

	s.AwaitTrue(
		func() bool {
			resp, err := chasm.ListExecutions[*tests.PayloadStore, *testspb.TestPayloadStore](ctx, &chasm.ListExecutionsRequest{
				NamespaceName: cenv.Namespace().String(),
				PageSize:      10,
				Query:         visQuery + " AND ExecutionStatus = 'Completed' AND PayloadTotalCount > 0",
			})
			s.NoError(err)
			if len(resp.Executions) != 1 {
				return false
			}

			visRecord = resp.Executions[0]
			return true
		},
		testcore.AwaitESToSettle,
	)
	s.Equal(int64(3), visRecord.StateTransitionCount)
	s.NotEmpty(visRecord.CloseTime)
	s.Empty(visRecord.HistoryLength)
}

func (s *ChasmSuite) TestCountExecutions_GroupBy() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	for range 3 {
		storeID := tv.Any().String()

		_, err := tests.NewPayloadStoreHandler(
			cenv.chasmCtx,
			tests.NewPayloadStoreRequest{
				NamespaceID: cenv.NamespaceID(),
				StoreID:     storeID,
			},
		)
		s.NoError(err)
	}

	for range 2 {
		storeID := tv.Any().String()

		resp, err := tests.NewPayloadStoreHandler(
			cenv.chasmCtx,
			tests.NewPayloadStoreRequest{
				NamespaceID: cenv.NamespaceID(),
				StoreID:     storeID,
			},
		)
		s.NoError(err)

		_, err = tests.AddPayloadHandler(
			cenv.chasmCtx,
			tests.AddPayloadRequest{
				NamespaceID: cenv.NamespaceID(),
				StoreID:     storeID,
				PayloadKey:  "key1",
				Payload:     payload.EncodeString("value1"),
			},
		)
		s.NoError(err)

		_, err = tests.CancelPayloadStoreHandler(
			cenv.chasmCtx,
			tests.CancelPayloadStoreRequest{
				NamespaceID: cenv.NamespaceID(),
				StoreID:     storeID,
			},
		)
		s.NoError(err)
		s.NotEmpty(resp.RunID)
	}

	var countResp *chasm.CountExecutionsResponse
	var err error
	s.AwaitTrue(
		func() bool {
			countResp, err = chasm.CountExecutions[*tests.PayloadStore](
				ctx,
				&chasm.CountExecutionsRequest{
					NamespaceName: cenv.Namespace().String(),
					Query:         "GROUP BY `ExecutionStatus`",
				},
			)
			return err == nil && countResp != nil && countResp.Count >= 5
		},
		testcore.AwaitESToSettle,
	)

	s.NoError(err)
	s.NotNil(countResp)
	s.Equal(int64(5), countResp.Count)
	s.Len(countResp.Groups, 2)

	var totalCount int64
	for _, group := range countResp.Groups {
		s.Len(group.Values, 1)
		totalCount += group.Count
		var groupValue string
		s.NoError(payload.Decode(group.Values[0], &groupValue))
		s.Contains([]string{"Running", "Canceled"}, groupValue)
	}
	s.Equal(int64(5), totalCount)

	// Test that GROUP BY on unsupported field returns error
	_, err = chasm.CountExecutions[*tests.PayloadStore](
		ctx,
		&chasm.CountExecutionsRequest{
			NamespaceName: cenv.Namespace().String(),
			Query:         "GROUP BY `PayloadTotalCount`",
		},
	)
	var invalidArgument *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgument)
	s.Contains(err.Error(), "GROUP BY")
}

func (s *ChasmSuite) TestListWorkflowExecutions() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())
	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()
	createResp, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)

	_, err = tests.AddPayloadHandler(
		ctx,
		tests.AddPayloadRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
			PayloadKey:  "test-key",
			Payload:     payload.EncodeString("test-value"),
		},
	)
	s.NoError(err)

	visQuery := sadefs.QueryWithAnyNamespaceDivision(
		fmt.Sprintf("WorkflowId = '%s'", storeID),
	)

	var execInfo *workflowpb.WorkflowExecutionInfo
	s.AwaitTrue(
		func() bool {
			listResp, err := cenv.FrontendClient().ListWorkflowExecutions(s.Context(), &workflowservice.ListWorkflowExecutionsRequest{
				Namespace: cenv.Namespace().String(),
				PageSize:  10,
				Query:     visQuery,
			})
			s.NoError(err)
			if len(listResp.Executions) != 1 {
				return false
			}
			execInfo = listResp.Executions[0]
			return true
		},
		testcore.AwaitESToSettle,
	)

	s.Equal(storeID, execInfo.Execution.WorkflowId)
	s.Equal(createResp.RunID, execInfo.Execution.RunId)

	s.NotNil(execInfo.SearchAttributes)
	_, hasScheduledByID := execInfo.SearchAttributes.IndexedFields[sadefs.TemporalScheduledById]
	s.True(hasScheduledByID)

	_, hasTotalCount := execInfo.SearchAttributes.IndexedFields["TemporalInt01"]
	s.False(hasTotalCount, "CHASM search attribute TemporalInt01 should not be exposed")
	_, hasTotalSize := execInfo.SearchAttributes.IndexedFields["TemporalInt02"]
	s.False(hasTotalSize, "CHASM search attribute TemporalInt02 should not be exposed")
}

func (s *ChasmSuite) TestPayloadStoreForceDelete() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())
	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()
	createResp, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID:      cenv.NamespaceID(),
			StoreID:          storeID,
			IDReusePolicy:    chasm.BusinessIDReusePolicyRejectDuplicate,
			IDConflictPolicy: chasm.BusinessIDConflictPolicyFail,
		},
	)
	s.NoError(err)

	// Make sure visibility record is created, so that we can test its deletion later.
	visQuery := fmt.Sprintf("TemporalNamespaceDivision = '%d' AND WorkflowId = '%s'", tests.ArchetypeID, storeID)
	var executionInfo *workflowpb.WorkflowExecutionInfo
	s.AwaitTrue(
		func() bool {
			resp, err := cenv.FrontendClient().ListWorkflowExecutions(s.Context(), &workflowservice.ListWorkflowExecutionsRequest{
				Namespace: cenv.Namespace().String(),
				PageSize:  10,
				Query:     visQuery,
			})
			s.NoError(err)
			if len(resp.Executions) > 0 {
				executionInfo = resp.Executions[0]
			}
			return len(resp.Executions) == 1
		},
		testcore.AwaitESToSettle,
	)
	archetypePayload, ok := executionInfo.SearchAttributes.GetIndexedFields()[sadefs.TemporalNamespaceDivision]
	s.True(ok)
	var archetypeIDStr string
	s.NoError(payload.Decode(archetypePayload, &archetypeIDStr))
	parsedArchetypeID, err := strconv.ParseUint(archetypeIDStr, 10, 32)
	s.NoError(err)
	s.Equal(tests.ArchetypeID, chasm.ArchetypeID(parsedArchetypeID))

	_, err = cenv.AdminClient().DeleteWorkflowExecution(s.Context(), &adminservice.DeleteWorkflowExecutionRequest{
		Namespace: cenv.Namespace().String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: storeID,
			RunId:      createResp.RunID,
		},
		Archetype: tests.Archetype,
	})
	s.NoError(err)

	// Validate mutable state is deleted.
	_, err = cenv.AdminClient().DescribeMutableState(s.Context(), &adminservice.DescribeMutableStateRequest{
		Namespace: cenv.Namespace().String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: storeID,
			RunId:      createResp.RunID,
		},
		Archetype: tests.Archetype,
	})
	var notFoundErr *serviceerror.NotFound
	s.ErrorAs(err, &notFoundErr)

	// Validate visibility record is deleted.
	s.AwaitTrue(
		func() bool {
			resp, err := chasm.ListExecutions[*tests.PayloadStore, *testspb.TestPayloadStore](ctx, &chasm.ListExecutionsRequest{
				NamespaceName: cenv.Namespace().String(),
				PageSize:      10,
				Query:         visQuery,
			})
			s.NoError(err)
			return len(resp.Executions) == 0
		},
		testcore.AwaitESToSettle,
	)
}

func (s *ChasmSuite) TestDeletePayloadStore_RunningExecution() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())
	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()
	_, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID:      cenv.NamespaceID(),
			StoreID:          storeID,
			IDReusePolicy:    chasm.BusinessIDReusePolicyRejectDuplicate,
			IDConflictPolicy: chasm.BusinessIDConflictPolicyFail,
		},
	)
	s.NoError(err)

	visQuery := fmt.Sprintf("WorkflowId = '%s'", storeID)

	// Wait for visibility record to appear.
	s.Await(
		func(s *ChasmSuite) {
			resp, err := chasm.ListExecutions[*tests.PayloadStore, *testspb.TestPayloadStore](ctx, &chasm.ListExecutionsRequest{
				NamespaceName: cenv.Namespace().String(),
				PageSize:      10,
				Query:         visQuery,
			})
			s.NoError(err)
			s.Len(resp.Executions, 1)
		},
		testcore.AwaitESToSettle,
	)

	err = tests.DeletePayloadStoreHandler(
		ctx,
		tests.DeletePayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
			Reason:      "test deletion",
			Identity:    "test-identity",
		},
	)
	s.NoError(err)

	// Validate execution is fully deleted (both mutable state and visibility record).
	s.Await(
		func(s *ChasmSuite) {
			resp, err := chasm.ListExecutions[*tests.PayloadStore, *testspb.TestPayloadStore](ctx, &chasm.ListExecutionsRequest{
				NamespaceName: cenv.Namespace().String(),
				PageSize:      10,
				Query:         visQuery,
			})
			s.NoError(err)
			s.Empty(resp.Executions)
		},
		testcore.AwaitESToSettle,
	)
}

func (s *ChasmSuite) TestListExecutions_ExecutionStatusAsAlias() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())
	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()
	_, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)

	// Query using "ExecutionStatus" as a CHASM alias (which maps to TemporalKeyword03).
	// This tests that CHASM components can use "ExecutionStatus" as an alias for their own search attribute.
	visQuery := fmt.Sprintf("TemporalNamespaceDivision = '%d' AND ExecutionStatus = 'Running' AND PayloadStoreId = '%s'", tests.ArchetypeID, storeID)

	var visRecord *chasm.VisibilityExecutionInfo[*testspb.TestPayloadStore]
	s.AwaitTrue(
		func() bool {
			resp, err := chasm.ListExecutions[*tests.PayloadStore, *testspb.TestPayloadStore](ctx, &chasm.ListExecutionsRequest{
				NamespaceName: string(cenv.Namespace()),
				PageSize:      10,
				Query:         visQuery,
			})
			s.NoError(err)
			if len(resp.Executions) != 1 {
				return false
			}

			visRecord = resp.Executions[0]
			return true
		},
		testcore.AwaitESToSettle,
	)
	s.Equal(storeID, visRecord.BusinessID)

	// Verify the ExecutionStatus CHASM search attribute is correctly returned.
	executionStatus, ok := chasm.SearchAttributeValue(visRecord.ChasmSearchAttributes, tests.ExecutionStatusSearchAttribute)
	s.True(ok)
	s.Equal("Running", executionStatus)

	_, err = tests.CancelPayloadStoreHandler(
		ctx,
		tests.CancelPayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)

	visQueryCanceled := fmt.Sprintf("TemporalNamespaceDivision = '%d' AND ExecutionStatus = 'Canceled' AND PayloadStoreId = '%s'", tests.ArchetypeID, storeID)
	s.AwaitTrue(
		func() bool {
			resp, err := chasm.ListExecutions[*tests.PayloadStore, *testspb.TestPayloadStore](ctx, &chasm.ListExecutionsRequest{
				NamespaceName: string(cenv.Namespace()),
				PageSize:      10,
				Query:         visQueryCanceled,
			})
			s.NoError(err)
			return len(resp.Executions) == 1
		},
		testcore.AwaitESToSettle,
	)
}

func (s *ChasmSuite) TestTaskQueuePreallocatedSearchAttribute() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()

	_, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)

	// Query using TaskQueue as a CHASM preallocated search attribute.
	visQuery := fmt.Sprintf("TemporalNamespaceDivision = '%d' AND TaskQueue = '%s' AND PayloadStoreId = '%s'", tests.ArchetypeID, tests.DefaultPayloadStoreTaskQueue, storeID)

	var visRecord *chasm.VisibilityExecutionInfo[*testspb.TestPayloadStore]
	s.AwaitTrue(
		func() bool {
			resp, err := chasm.ListExecutions[*tests.PayloadStore, *testspb.TestPayloadStore](ctx, &chasm.ListExecutionsRequest{
				NamespaceName: string(cenv.Namespace()),
				PageSize:      10,
				Query:         visQuery,
			})
			s.NoError(err)
			if len(resp.Executions) != 1 {
				return false
			}

			visRecord = resp.Executions[0]
			return true
		},
		testcore.AwaitESToSettle,
	)
	s.Equal(storeID, visRecord.BusinessID)

	// Verify TaskQueue is returned as a CHASM search attribute.
	taskQueueVal, ok := chasm.SearchAttributeValue(visRecord.ChasmSearchAttributes, chasm.SearchAttributeTaskQueue)
	s.True(ok)
	s.Equal(tests.DefaultPayloadStoreTaskQueue, taskQueueVal)
}

func (s *ChasmSuite) TestMutableStateRebuilder() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())
	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()
	_, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID:      cenv.NamespaceID(),
			StoreID:          storeID,
			IDReusePolicy:    chasm.BusinessIDReusePolicyRejectDuplicate,
			IDConflictPolicy: chasm.BusinessIDConflictPolicyFail,
		},
	)
	s.NoError(err)

	// Wait for the payload store to be visible.
	visQuery := fmt.Sprintf("TemporalNamespaceDivision = '%d' AND WorkflowId = '%s'", tests.ArchetypeID, storeID)
	var visRecord *chasm.VisibilityExecutionInfo[*testspb.TestPayloadStore]
	var runID string
	s.AwaitTrue(
		func() bool {
			resp, err := chasm.ListExecutions[*tests.PayloadStore, *testspb.TestPayloadStore](ctx, &chasm.ListExecutionsRequest{
				NamespaceName: string(cenv.Namespace()),
				PageSize:      10,
				Query:         visQuery,
			})
			s.NoError(err)
			if len(resp.Executions) != 1 {
				return false
			}

			visRecord = resp.Executions[0]
			runID = visRecord.RunID
			return true
		},
		testcore.AwaitESToSettle,
	)
	s.Equal(storeID, visRecord.BusinessID)

	// payloadStore archetype is not the workflow archetype, should fail the rebuild.
	s.NotEqual(tests.Archetype, chasm.WorkflowArchetype, "Archetype should not be the workflow archetype")

	_, err = cenv.AdminClient().RebuildMutableState(s.Context(), &adminservice.RebuildMutableStateRequest{
		Namespace: cenv.Namespace().String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: storeID,
			RunId:      runID,
		},
	})
	s.ErrorAs(err, new(*serviceerror.InvalidArgument))
}

func (s *ChasmSuite) TestUpdateWithStartExecution_UpdateExisting() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()

	// Create initial PayloadStore.
	createResp, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID:      cenv.NamespaceID(),
			StoreID:          storeID,
			IDReusePolicy:    chasm.BusinessIDReusePolicyAllowDuplicate,
			IDConflictPolicy: chasm.BusinessIDConflictPolicyFail,
		},
	)
	s.NoError(err)
	originalRunID := createResp.RunID

	// Add a payload to the original store.
	_, err = tests.AddPayloadHandler(
		ctx,
		tests.AddPayloadRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
			PayloadKey:  "original-key",
			Payload:     payload.EncodeString("original-value"),
		},
	)
	s.NoError(err)

	// Call UpdateWithStartExecution - should update existing running execution.
	newFnCalled := false
	updateFnCalled := false
	result, err := chasm.UpdateWithStartExecution(
		ctx,
		chasm.ExecutionKey{
			NamespaceID: cenv.NamespaceID().String(),
			BusinessID:  storeID,
		},
		func(mutableContext chasm.MutableContext, _ any) (*tests.PayloadStore, error) {
			newFnCalled = true
			s.Fail("newFn should not be called when execution exists and is running")
			return nil, nil
		},
		func(store *tests.PayloadStore, mutableContext chasm.MutableContext, _ any) (any, error) {
			updateFnCalled = true
			// Update the store by closing it (marks for close but doesn't actually close yet).
			store.State.Closed = true
			return nil, nil
		},
		nil,
		chasm.WithBusinessIDPolicy(chasm.BusinessIDReusePolicyAllowDuplicate, chasm.BusinessIDConflictPolicyUseExisting),
	)
	s.NoError(err)
	s.False(newFnCalled, "newFn should not be called")
	s.True(updateFnCalled, "updateFn should be called")
	s.Equal(originalRunID, result.ExecutionKey.RunID, "RunID should be the same as original")
	s.NotNil(result.ExecutionRef)

	// Verify the store was updated (closed flag set).
	descResp, err := tests.DescribePayloadStoreHandler(
		ctx,
		tests.DescribePayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)
	s.True(descResp.State.Closed, "Store should be marked as closed")
	s.Equal(int64(1), descResp.State.TotalCount) // Original payload still there.
}

func (s *ChasmSuite) TestUpdateWithStartExecution_CreateNew() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()

	// Call UpdateWithStartExecution without creating execution first - should create new.
	newFnCalled := false
	updateFnCalled := false
	result, err := chasm.UpdateWithStartExecution(
		ctx,
		chasm.ExecutionKey{
			NamespaceID: cenv.NamespaceID().String(),
			BusinessID:  storeID,
		},
		func(mutableContext chasm.MutableContext, _ any) (*tests.PayloadStore, error) {
			newFnCalled = true
			store, err := tests.NewPayloadStore(mutableContext)
			return store, err
		},
		func(store *tests.PayloadStore, mutableContext chasm.MutableContext, _ any) (any, error) {
			updateFnCalled = true
			// Apply update to the newly created store (like adding a signal during SignalWithStart).
			store.State.TotalCount = 42
			return nil, nil
		},
		nil,
	)
	s.NoError(err)
	s.True(newFnCalled, "newFn should be called")
	s.True(updateFnCalled, "updateFn should be called after newFn")
	s.NotEmpty(result.ExecutionKey.RunID)
	s.NotNil(result.ExecutionRef)

	// Verify the store was created with the update applied.
	descResp, err := tests.DescribePayloadStoreHandler(
		ctx,
		tests.DescribePayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)
	s.False(descResp.State.Closed, "Store should not be closed")
	s.Equal(int64(42), descResp.State.TotalCount) // Update was applied during creation.
}

// TestUpdateWithStartExecution_CreateNew_PersistsUpdateNodesAndTasks verifies that sub-components and
// tasks added by updateFn on a brand new execution are persisted in the same write as the start.
func (s *ChasmSuite) TestUpdateWithStartExecution_CreateNew_PersistsUpdateNodesAndTasks() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()
	keptPayload := payload.EncodeString("kept-value")

	result, err := chasm.UpdateWithStartExecution(
		ctx,
		chasm.ExecutionKey{
			NamespaceID: cenv.NamespaceID().String(),
			BusinessID:  storeID,
		},
		func(mutableContext chasm.MutableContext, _ any) (*tests.PayloadStore, error) {
			return tests.NewPayloadStore(mutableContext)
		},
		func(store *tests.PayloadStore, mutableContext chasm.MutableContext, _ any) (any, error) {
			// Adds a data node under the Payloads map.
			_, err := store.AddPayload(mutableContext, tests.AddPayloadRequest{
				PayloadKey: "kept",
				Payload:    keptPayload,
			})
			if err != nil {
				return nil, err
			}
			// Adds a data node and a pure TTL task that removes it.
			_, err = store.AddPayload(mutableContext, tests.AddPayloadRequest{
				PayloadKey: "expiring",
				Payload:    payload.EncodeString("expiring-value"),
				TTL:        1 * time.Second,
			})
			return nil, err
		},
		nil,
	)
	s.NoError(err)
	s.True(result.Created)

	// Read the persisted mutable state, not the cached one, to prove the update was written together
	// with the start.
	adminDescResp, err := cenv.AdminClient().DescribeMutableState(s.Context(), &adminservice.DescribeMutableStateRequest{
		Namespace: cenv.Namespace().String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: storeID,
			RunId:      result.ExecutionKey.RunID,
		},
		ArchetypeId: tests.ArchetypeID,
	})
	s.NoError(err)
	persistedNodes := adminDescResp.GetDatabaseMutableState().GetChasmNodes()
	keptNode, ok := persistedNodes["Payloads#kept"]
	s.True(ok, "payload node added by updateFn must be persisted, found nodes: %v", slices.Collect(maps.Keys(persistedNodes)))
	persistedPayload := &commonpb.Payload{}
	s.NoError(serialization.Decode(keptNode.GetData(), persistedPayload))
	s.Equal(keptPayload.GetData(), persistedPayload.GetData())

	// The TTL task added by updateFn must be persisted too: once it fires, only the kept payload remains.
	s.AwaitTrue(func() bool {
		descResp, err := tests.DescribePayloadStoreHandler(
			ctx,
			tests.DescribePayloadStoreRequest{
				NamespaceID: cenv.NamespaceID(),
				StoreID:     storeID,
			},
		)
		s.NoError(err)
		return descResp.State.TotalCount == 1
	})
}

// TestUpdateWithStartExecution_ExistingClosed verifies that UpdateWithStart on a closed execution
// starts a new run with the update applied, through the reuse policy path.
func (s *ChasmSuite) TestUpdateWithStartExecution_ExistingClosed() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()

	createResp, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID:      cenv.NamespaceID(),
			StoreID:          storeID,
			IDReusePolicy:    chasm.BusinessIDReusePolicyAllowDuplicate,
			IDConflictPolicy: chasm.BusinessIDConflictPolicyFail,
		},
	)
	s.NoError(err)
	originalRunID := createResp.RunID

	_, err = tests.ClosePayloadStoreHandler(
		ctx,
		tests.ClosePayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)

	newFnCalled := false
	newPayload := payload.EncodeString("new-run-value")
	result, err := chasm.UpdateWithStartExecution(
		ctx,
		chasm.ExecutionKey{
			NamespaceID: cenv.NamespaceID().String(),
			BusinessID:  storeID,
		},
		func(mutableContext chasm.MutableContext, _ any) (*tests.PayloadStore, error) {
			newFnCalled = true
			return tests.NewPayloadStore(mutableContext)
		},
		func(store *tests.PayloadStore, mutableContext chasm.MutableContext, _ any) (any, error) {
			_, err := store.AddPayload(mutableContext, tests.AddPayloadRequest{
				PayloadKey: "new-run-key",
				Payload:    newPayload,
			})
			return nil, err
		},
		nil,
		chasm.WithBusinessIDPolicy(chasm.BusinessIDReusePolicyAllowDuplicate, chasm.BusinessIDConflictPolicyFail),
	)
	s.NoError(err)
	s.True(newFnCalled, "newFn should be called when the existing execution is closed")
	s.True(result.Created)
	s.NotEqual(originalRunID, result.ExecutionKey.RunID, "a new run should be started")

	// The new run is current and has the update applied.
	descResp, err := tests.DescribePayloadStoreHandler(
		ctx,
		tests.DescribePayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)
	s.False(descResp.State.Closed)
	s.Equal(int64(1), descResp.State.TotalCount)

	adminDescResp, err := cenv.AdminClient().DescribeMutableState(s.Context(), &adminservice.DescribeMutableStateRequest{
		Namespace: cenv.Namespace().String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: storeID,
			RunId:      result.ExecutionKey.RunID,
		},
		ArchetypeId: tests.ArchetypeID,
	})
	s.NoError(err)
	persistedNodes := adminDescResp.GetDatabaseMutableState().GetChasmNodes()
	node, ok := persistedNodes["Payloads#new-run-key"]
	s.True(ok, "payload node added by updateFn must be persisted on the new run, found nodes: %v", slices.Collect(maps.Keys(persistedNodes)))
	persistedPayload := &commonpb.Payload{}
	s.NoError(serialization.Decode(node.GetData(), persistedPayload))
	s.Equal(newPayload.GetData(), persistedPayload.GetData())

	// The original run is untouched.
	originalDescResp, err := cenv.AdminClient().DescribeMutableState(s.Context(), &adminservice.DescribeMutableStateRequest{
		Namespace: cenv.Namespace().String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: storeID,
			RunId:      originalRunID,
		},
		ArchetypeId: tests.ArchetypeID,
	})
	s.NoError(err)
	_, ok = originalDescResp.GetDatabaseMutableState().GetChasmNodes()["Payloads#new-run-key"]
	s.False(ok, "update must not be applied to the closed run")
}

func (s *ChasmSuite) TestPayloadStore_ApproximateExecutionSize() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	ctx, cancel := context.WithTimeout(cenv.chasmCtx, chasmTestTimeout)
	defer cancel()

	storeID := tv.Any().String()
	_, err := tests.NewPayloadStoreHandler(
		ctx,
		tests.NewPayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)

	descResp, err := tests.DescribePayloadStoreHandler(
		ctx,
		tests.DescribePayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)
	initialApproxSize := descResp.ApproximateStateSize

	payloadSize := 100 * 1024 // 100KB
	payloadData := make([]byte, payloadSize)
	_, err = rand.Read(payloadData)
	s.NoError(err)

	_, err = tests.AddPayloadHandler(
		ctx,
		tests.AddPayloadRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
			PayloadKey:  "key1",
			Payload:     payload.EncodeBytes(payloadData),
		},
	)
	s.NoError(err)

	descResp, err = tests.DescribePayloadStoreHandler(
		ctx,
		tests.DescribePayloadStoreRequest{
			NamespaceID: cenv.NamespaceID(),
			StoreID:     storeID,
		},
	)
	s.NoError(err)
	currentApproxSize := descResp.ApproximateStateSize
	sizeDelta := float64(100) // Allow 100 bytes of variance due to overhead, encoding, etc.
	s.InDelta(payloadSize, currentApproxSize-initialApproxSize, sizeDelta)

	adminDescResp, err := cenv.AdminClient().DescribeMutableState(s.Context(), &adminservice.DescribeMutableStateRequest{
		Namespace: cenv.Namespace().String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: storeID,
		},
		ArchetypeId: tests.ArchetypeID,
	})
	s.NoError(err)
	s.InDelta(adminDescResp.DatabaseMutableState.Size(), currentApproxSize, sizeDelta)
}

// TestNamespaceDelete_WithChasmExecutions verifies that running CHASM executions are cleaned
// up when their namespace is deleted, exercising the DeleteExecution history service API.
func (s *ChasmSuite) TestNamespaceDelete_WithChasmExecutions() {
	cenv := newChasmTestEnv(s.Context(), s.T())
	tv := testvars.New(s.T())

	// Register a fresh namespace for this test.
	var namespaceSuffix [4]byte
	_, err := rand.Read(namespaceSuffix[:])
	s.NoError(err)
	namespaceName := fmt.Sprintf("ns-chasm-delete-%x", namespaceSuffix)
	_, err = cenv.FrontendClient().RegisterNamespace(s.Context(), &workflowservice.RegisterNamespaceRequest{
		Namespace:                        namespaceName,
		WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		HistoryArchivalState:             enumspb.ARCHIVAL_STATE_DISABLED,
		VisibilityArchivalState:          enumspb.ARCHIVAL_STATE_DISABLED,
	})
	s.NoError(err)

	descResp, err := cenv.FrontendClient().DescribeNamespace(s.Context(), &workflowservice.DescribeNamespaceRequest{
		Namespace: namespaceName,
	})
	s.NoError(err)
	nsID := namespace.ID(descResp.GetNamespaceInfo().GetId())

	// Create running CHASM executions in the new namespace.
	const numExecutions = 3
	for range numExecutions {
		_, err = tests.NewPayloadStoreHandler(cenv.chasmCtx, tests.NewPayloadStoreRequest{
			NamespaceID:      nsID,
			StoreID:          tv.Any().String(),
			IDReusePolicy:    chasm.BusinessIDReusePolicyRejectDuplicate,
			IDConflictPolicy: chasm.BusinessIDConflictPolicyFail,
		})
		s.NoError(err)
	}

	// Wait for visibility records to appear.
	visQuery := fmt.Sprintf("TemporalNamespaceDivision = '%d'", tests.ArchetypeID)
	s.Await(func(s *ChasmSuite) {
		resp, err := cenv.FrontendClient().ListWorkflowExecutions(s.Context(), &workflowservice.ListWorkflowExecutionsRequest{
			Namespace: namespaceName,
			PageSize:  10,
			Query:     visQuery,
		})
		s.NoError(err)
		s.Len(resp.Executions, numExecutions)
	}, testcore.AwaitESToSettle)

	// Delete the namespace, which should trigger DeleteExecution for all CHASM executions.
	_, err = cenv.OperatorClient().DeleteNamespace(s.Context(), &operatorservice.DeleteNamespaceRequest{
		Namespace: namespaceName,
	})
	s.NoError(err)

	// Verify all CHASM executions are cleaned up from visibility.
	s.Await(func(s *ChasmSuite) {
		resp, err := cenv.FrontendClient().ListWorkflowExecutions(s.Context(), &workflowservice.ListWorkflowExecutionsRequest{
			Namespace: namespaceName,
			PageSize:  10,
			Query:     visQuery,
		})
		if _, ok := errors.AsType[*serviceerror.NamespaceNotFound](err); ok {
			return // namespace fully deleted is also acceptable
		}
		s.NoError(err)
		s.Empty(resp.Executions)
	}, await.Timeout(20*time.Second*debug.TimeoutMultiplier), await.PollBackoff(time.Second))
}

// TestArchetypeRetention verifies that a retention registered via chasm.WithRetention overrides the
// namespace retention and is floored at the namespace min retention. It asserts on the scheduled
// DeleteHistoryEventTask instead of waiting for the retention period to elapse.
func (s *ChasmSuite) TestArchetypeRetention() {
	const (
		namespaceRetention = 24 * time.Hour
		minRetention       = 2 * time.Hour
	)

	env := testcore.NewEnv(
		s.T(),
		testcore.WithHistoryTaskRecorder(),
		testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
		testcore.WithDynamicConfig(dynamicconfig.NamespaceMinRetentionGlobal, minRetention),
		testcore.WithDynamicConfig(dynamicconfig.NamespaceMinRetentionLocal, minRetention),
		testcore.WithDynamicConfig(dynamicconfig.RetentionTimerJitterDuration, time.Duration(0)),
	)
	chasmCtx, err := env.GetTestCluster().Host().ChasmContext(s.Context())
	s.NoError(err)
	recorder := env.GetTestCluster().GetHistoryTaskRecorder()
	s.NotNil(recorder)

	testCases := []struct {
		name               string
		archetypeRetention time.Duration
		expectedRetention  time.Duration
	}{
		{
			name:              "no archetype retention uses namespace retention",
			expectedRetention: namespaceRetention,
		},
		{
			name:               "archetype retention overrides with longer retention",
			archetypeRetention: 30 * 24 * time.Hour,
			expectedRetention:  30 * 24 * time.Hour,
		},
		{
			name:               "archetype retention overrides with shorter retention",
			archetypeRetention: 12 * time.Hour,
			expectedRetention:  12 * time.Hour,
		},
		{
			name:               "archetype retention is floored at namespace min retention",
			archetypeRetention: time.Minute,
			expectedRetention:  minRetention,
		},
	}

	for _, tc := range testCases {
		// Sequential because the retention override applies to the whole dedicated cluster.
		s.RunSequential(tc.name, func(s *ChasmSuite) {
			tv := testvars.New(s.T())
			ctx, cancel := context.WithTimeout(chasmCtx, chasmTestTimeout)
			defer cancel()

			defer env.OverrideDynamicConfig(tests.Retention, tc.archetypeRetention)()

			storeID := tv.Any().String()
			createResp, err := tests.NewPayloadStoreHandler(ctx, tests.NewPayloadStoreRequest{
				NamespaceID: env.NamespaceID(),
				StoreID:     storeID,
			})
			s.NoError(err)

			beforeClose := time.Now()
			_, err = tests.ClosePayloadStoreHandler(ctx, tests.ClosePayloadStoreRequest{
				NamespaceID: env.NamespaceID(),
				StoreID:     storeID,
			})
			s.NoError(err)
			afterClose := time.Now()

			var deleteTask *historytasks.DeleteHistoryEventTask
			s.Await(func(s *ChasmSuite) {
				recorded := recorder.GetRecordedTasksByCategoryFiltered(historytasks.CategoryTimer, testcore.TaskFilter{
					NamespaceID: env.NamespaceID().String(),
					WorkflowID:  storeID,
					RunID:       createResp.RunID,
				})
				for _, rec := range recorded {
					if task, ok := rec.Task.(*historytasks.DeleteHistoryEventTask); ok {
						deleteTask = task
					}
				}
				s.NotNil(deleteTask, "expected a DeleteHistoryEventTask for retention")
			}, await.Timeout(5*time.Second), await.PollFixed(50*time.Millisecond))

			s.Equal(tests.ArchetypeID, deleteTask.ArchetypeID)
			// Persisted task timestamps are rounded to millisecond precision.
			s.WithinRange(
				deleteTask.VisibilityTimestamp,
				beforeClose.Add(tc.expectedRetention).Add(-time.Millisecond),
				afterClose.Add(tc.expectedRetention).Add(time.Millisecond),
			)
		})
	}
}

// TODO: More tests here...
