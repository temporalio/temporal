package nexusoperation

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	nexusoperationpb "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/protoutils"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestAllowsTimeSkipping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		status           nexusoperationpb.OperationStatus
		withCancellation bool
		want             bool
	}{
		{name: "scheduled", status: nexusoperationpb.OPERATION_STATUS_SCHEDULED},
		{name: "started", status: nexusoperationpb.OPERATION_STATUS_STARTED},
		{name: "backing off", status: nexusoperationpb.OPERATION_STATUS_BACKING_OFF, want: true},
		{name: "backing off with cancellation", status: nexusoperationpb.OPERATION_STATUS_BACKING_OFF, withCancellation: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			op := NewOperation(&nexusoperationpb.OperationState{Status: test.status})
			if test.withCancellation {
				op.Cancellation = chasm.NewComponentField[*Cancellation](nil, newCancellation(&nexusoperationpb.CancellationState{}))
			}

			require.Equal(t, test.want, op.AllowsTimeSkipping(&chasm.MockContext{}))
		})
	}
}

func TestRequestCancelDeduplicationAfterTerminalState(t *testing.T) {
	const requestID = "cancel-request-id"

	newCanceledOperation := func() (*Operation, *chasm.MockMutableContext) {
		ctx := &chasm.MockMutableContext{}
		op := newTestOperation()
		op.Status = nexusoperationpb.OPERATION_STATUS_CANCELED
		op.Cancellation = chasm.NewComponentField(
			ctx,
			newCancellation(&nexusoperationpb.CancellationState{
				RequestId: requestID,
			}),
		)
		return op, ctx
	}

	t.Run("same request", func(t *testing.T) {
		// With the same RequestId, the cancellation is idempotent, and returns a successful response.
		op, ctx := newCanceledOperation()

		err := op.RequestCancel(ctx, &nexusoperationpb.CancellationState{
			RequestId: requestID,
		})

		require.NoError(t, err)
		require.Equal(t, nexusoperationpb.OPERATION_STATUS_CANCELED, op.Status)
	})

	t.Run("new request", func(t *testing.T) {
		// With a new RequestId, the operation now fails. It is already completed.
		op, ctx := newCanceledOperation()

		err := op.RequestCancel(ctx, &nexusoperationpb.CancellationState{
			RequestId: "new-request-id",
		})

		require.ErrorIs(t, err, ErrOperationAlreadyCompleted)
		require.Equal(t, nexusoperationpb.OPERATION_STATUS_CANCELED, op.Status)
	})
}

func TestTerminate(t *testing.T) {
	t.Parallel()

	newOpWithStatus := func(status nexusoperationpb.OperationStatus) (*Operation, *chasm.MockMutableContext) {
		ctx := &chasm.MockMutableContext{
			MockContext: chasm.MockContext{
				HandleNow: func(chasm.Component) time.Time { return defaultTime },
				HandleNamespaceEntry: func() *namespace.Namespace {
					return namespace.NewNamespaceForTest(
						&persistencespb.NamespaceInfo{Name: "ns-name"}, nil, false, nil, 0,
					)
				},
				GoCtx: context.WithValue(context.Background(), OperationContextKey, &OperationContext{
					MetricTagConfig: dynamicconfig.GetTypedPropertyFn(NexusMetricTagConfig{}),
				}),
			},
		}
		op := newTestOperation()
		op.Status = status
		return op, ctx
	}

	t.Run("TerminatesARunningOperation", func(t *testing.T) {
		op, ctx := newOpWithStatus(nexusoperationpb.OPERATION_STATUS_STARTED)

		_, err := op.Terminate(ctx, chasm.TerminateComponentRequest{RequestID: "req-id"})
		require.NoError(t, err)
		require.Equal(t, nexusoperationpb.OPERATION_STATUS_TERMINATED, op.Status)
	})

	// Terminating an operation that already reached a terminal outcome is a FailedPrecondition.
	for _, status := range []nexusoperationpb.OperationStatus{
		nexusoperationpb.OPERATION_STATUS_SUCCEEDED,
		nexusoperationpb.OPERATION_STATUS_CANCELED,
		nexusoperationpb.OPERATION_STATUS_FAILED,
		nexusoperationpb.OPERATION_STATUS_TIMED_OUT,
	} {
		t.Run("Rejects"+status.String(), func(t *testing.T) {
			op, ctx := newOpWithStatus(status)

			_, err := op.Terminate(ctx, chasm.TerminateComponentRequest{RequestID: "req-id"})
			require.ErrorIs(t, err, ErrOperationAlreadyCompleted)
			require.Equal(t, status, op.Status)
		})
	}

	t.Run("IsIdempotentForTheSameRequestID", func(t *testing.T) {
		op, ctx := newOpWithStatus(nexusoperationpb.OPERATION_STATUS_STARTED)

		_, err := op.Terminate(ctx, chasm.TerminateComponentRequest{RequestID: "req-id"})
		require.NoError(t, err)
		_, err = op.Terminate(ctx, chasm.TerminateComponentRequest{RequestID: "req-id"})
		require.NoError(t, err)
	})
}

func TestIsWaitStageReached(t *testing.T) {
	t.Parallel()

	ctx := &chasm.MockContext{}
	allStatuses := protoutils.EnumValues[nexusoperationpb.OperationStatus]()

	tests := []struct {
		name       string
		waitStage  enumspb.NexusOperationWaitStage
		reached    []nexusoperationpb.OperationStatus
		notReached []nexusoperationpb.OperationStatus
	}{
		{
			name:       "Unspecified",
			waitStage:  enumspb.NEXUS_OPERATION_WAIT_STAGE_UNSPECIFIED,
			notReached: allStatuses,
		},
		{
			name:      "Started",
			waitStage: enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
			reached: []nexusoperationpb.OperationStatus{
				nexusoperationpb.OPERATION_STATUS_STARTED,
				nexusoperationpb.OPERATION_STATUS_SUCCEEDED,
				nexusoperationpb.OPERATION_STATUS_FAILED,
				nexusoperationpb.OPERATION_STATUS_CANCELED,
				nexusoperationpb.OPERATION_STATUS_TERMINATED,
				nexusoperationpb.OPERATION_STATUS_TIMED_OUT,
			},
			notReached: []nexusoperationpb.OperationStatus{
				nexusoperationpb.OPERATION_STATUS_UNSPECIFIED,
				nexusoperationpb.OPERATION_STATUS_SCHEDULED,
				nexusoperationpb.OPERATION_STATUS_BACKING_OFF,
			},
		},
		{
			name:      "Closed",
			waitStage: enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
			reached: []nexusoperationpb.OperationStatus{
				nexusoperationpb.OPERATION_STATUS_SUCCEEDED,
				nexusoperationpb.OPERATION_STATUS_FAILED,
				nexusoperationpb.OPERATION_STATUS_CANCELED,
				nexusoperationpb.OPERATION_STATUS_TERMINATED,
				nexusoperationpb.OPERATION_STATUS_TIMED_OUT,
			},
			notReached: []nexusoperationpb.OperationStatus{
				nexusoperationpb.OPERATION_STATUS_UNSPECIFIED,
				nexusoperationpb.OPERATION_STATUS_SCHEDULED,
				nexusoperationpb.OPERATION_STATUS_BACKING_OFF,
				nexusoperationpb.OPERATION_STATUS_STARTED,
			},
		},
	}

	coveredWaitStages := []enumspb.NexusOperationWaitStage{}
	for _, tt := range tests {
		coveredWaitStages = append(coveredWaitStages, tt.waitStage)
		t.Run(tt.name, func(t *testing.T) {
			op := newTestOperation()

			coveredStatuses := append(slices.Clone(tt.reached), tt.notReached...)
			require.ElementsMatch(t, allStatuses, coveredStatuses)

			for _, status := range tt.reached {
				op.Status = status
				require.Truef(t, op.isWaitStageReached(ctx, tt.waitStage), "expected %s to match %s", status, tt.waitStage)
			}

			for _, status := range tt.notReached {
				op.Status = status
				require.Falsef(t, op.isWaitStageReached(ctx, tt.waitStage), "expected %s not to match %s", status, tt.waitStage)
			}
		})
	}

	allWaitStages := protoutils.EnumValues[enumspb.NexusOperationWaitStage]()
	require.ElementsMatch(t, allWaitStages, coveredWaitStages)
}

func newScheduledTestOperation(t *testing.T, ctx *chasm.MockMutableContext) *Operation {
	t.Helper()
	op := newTestOperation()
	require.NoError(t, TransitionScheduled.Apply(op, ctx, EventScheduled{}))
	return op
}

func TestHandleNexusCompletion(t *testing.T) {
	newStartedOp := func(t *testing.T, ctx *chasm.MockMutableContext) *Operation {
		t.Helper()
		op := newScheduledTestOperation(t, ctx)
		require.NoError(t, TransitionStarted.Apply(op, ctx, EventStarted{OperationToken: "tok"}))
		return op
	}
	newBackingOffOp := func(t *testing.T, ctx *chasm.MockMutableContext) *Operation {
		t.Helper()
		op := newScheduledTestOperation(t, ctx)
		require.NoError(t, transitionAttemptFailed.Apply(op, ctx, EventAttemptFailed{
			Failure: &failurepb.Failure{
				Message: "retryable failure",
			},
			RetryPolicy: backoff.NewConstantDelayRetryPolicy(time.Minute),
		}))
		return op
	}
	ctrl := gomock.NewController(t)
	nsRegistry := namespace.NewMockRegistry(ctrl)
	nsRegistry.EXPECT().GetNamespaceName(namespace.ID("ns-id")).Return(namespace.Name("ns-name"), nil).AnyTimes()

	newCtx := func() *chasm.MockMutableContext {
		return &chasm.MockMutableContext{
			MockContext: chasm.MockContext{
				HandleNow: func(chasm.Component) time.Time { return defaultTime },
				HandleExecutionKey: func() chasm.ExecutionKey {
					return chasm.ExecutionKey{NamespaceID: "ns-id"}
				},
				HandleNamespaceEntry: func() *namespace.Namespace {
					return namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Name: "ns-name"}, nil, false, nil, 0)
				},
				GoCtx: context.WithValue(context.Background(), OperationContextKey, &OperationContext{
					MetricTagConfig: dynamicconfig.GetTypedPropertyFn(NexusMetricTagConfig{}),
				}),
			},
		}
	}

	t.Run("InvalidRequestID", func(t *testing.T) {
		for _, tc := range []struct{ name, requestID string }{
			{"empty", ""},
			{"mismatched", "other-request-id"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := newCtx()
				op := newScheduledTestOperation(t, ctx)
				err := op.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
					RequestId: tc.requestID,
					Outcome:   &persistencespb.ChasmNexusCompletion_Success{Success: mustToPayload(t, "result")},
				})
				require.ErrorAs(t, err, new(*serviceerror.NotFound))
				require.Equal(t, nexusoperationpb.OPERATION_STATUS_SCHEDULED, op.GetStatus())
			})
		}
	})

	t.Run("Success", func(t *testing.T) {
		t.Run("AfterStarted", func(t *testing.T) {
			ctx := newCtx()
			op := newStartedOp(t, ctx)
			err := op.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
				RequestId: op.GetRequestId(),
				Outcome: &persistencespb.ChasmNexusCompletion_Success{
					Success: mustToPayload(t, "result"),
				},
			})
			require.NoError(t, err)
			require.Equal(t, nexusoperationpb.OPERATION_STATUS_SUCCEEDED, op.GetStatus())
		})

		t.Run("RejectsStaleOperationToken", func(t *testing.T) {
			ctx := newCtx()
			op := newStartedOp(t, ctx)
			err := op.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
				RequestId:      op.GetRequestId(),
				OperationToken: "stale-tok",
				Outcome: &persistencespb.ChasmNexusCompletion_Success{
					Success: mustToPayload(t, "result"),
				},
			})
			var notFound *serviceerror.NotFound
			require.ErrorAs(t, err, &notFound)
			require.Equal(t, nexusoperationpb.OPERATION_STATUS_STARTED, op.GetStatus())
		})

		t.Run("CompletionBeforeStart", func(t *testing.T) {
			ctx := newCtx()
			op := newScheduledTestOperation(t, ctx)
			startTime := defaultTime.Add(-time.Second)
			err := op.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
				StartTime:      timestamppb.New(startTime),
				RequestId:      op.GetRequestId(),
				OperationToken: "tok",
				Outcome: &persistencespb.ChasmNexusCompletion_Success{
					Success: mustToPayload(t, "result"),
				},
			})
			require.NoError(t, err)
			require.Equal(t, nexusoperationpb.OPERATION_STATUS_SUCCEEDED, op.GetStatus())
			require.Equal(t, "tok", op.GetOperationToken())
			require.Equal(t, startTime, op.GetStartedTime().AsTime())
		})

		t.Run("CompletionBeforeStartWithoutStartTime", func(t *testing.T) {
			ctx := newCtx()
			op := newScheduledTestOperation(t, ctx)
			err := op.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
				RequestId:      op.GetRequestId(),
				OperationToken: "tok",
				Outcome: &persistencespb.ChasmNexusCompletion_Success{
					Success: mustToPayload(t, "result"),
				},
			})
			require.NoError(t, err)
			require.Equal(t, nexusoperationpb.OPERATION_STATUS_SUCCEEDED, op.GetStatus())
			require.Equal(t, "tok", op.GetOperationToken())
			require.Equal(t, defaultTime, op.GetStartedTime().AsTime())
		})

		t.Run("CompletionDuringRetryBackoff", func(t *testing.T) {
			ctx := newCtx()
			op := newBackingOffOp(t, ctx)
			startTime := defaultTime.Add(-time.Second)

			err := op.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
				StartTime:      timestamppb.New(startTime),
				RequestId:      op.GetRequestId(),
				OperationToken: "tok",
				Outcome: &persistencespb.ChasmNexusCompletion_Success{
					Success: mustToPayload(t, "result"),
				},
			})

			require.NoError(t, err)
			require.Equal(t, nexusoperationpb.OPERATION_STATUS_SUCCEEDED, op.GetStatus())
			require.Equal(t, "tok", op.GetOperationToken())
			require.Equal(t, startTime, op.GetStartedTime().AsTime())
			require.Equal(t, startTime, op.GetLastAttemptCompleteTime().AsTime())
			require.Nil(t, op.GetLastAttemptFailure())
			require.Nil(t, op.GetNextAttemptScheduleTime())
		})
	})

	t.Run("Failure", func(t *testing.T) {
		t.Run("AfterStarted", func(t *testing.T) {
			ctx := newCtx()
			op := newStartedOp(t, ctx)
			err := op.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
				RequestId: op.GetRequestId(),
				Outcome: &persistencespb.ChasmNexusCompletion_Failure{
					Failure: &failurepb.Failure{Message: "oops"},
				},
			})
			require.NoError(t, err)
			require.Equal(t, nexusoperationpb.OPERATION_STATUS_FAILED, op.GetStatus())
		})

		t.Run("CompletionBeforeStart", func(t *testing.T) {
			ctx := newCtx()
			op := newScheduledTestOperation(t, ctx)
			startTime := defaultTime.Add(-time.Second)
			err := op.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
				StartTime:      timestamppb.New(startTime),
				RequestId:      op.GetRequestId(),
				OperationToken: "tok",
				Outcome: &persistencespb.ChasmNexusCompletion_Failure{
					Failure: &failurepb.Failure{Message: "oops"},
				},
			})
			require.NoError(t, err)
			require.Equal(t, nexusoperationpb.OPERATION_STATUS_FAILED, op.GetStatus())
			require.Equal(t, "tok", op.GetOperationToken())
			require.Equal(t, startTime, op.GetStartedTime().AsTime())
		})
	})

	t.Run("Canceled", func(t *testing.T) {
		t.Run("AfterStarted", func(t *testing.T) {
			ctx := newCtx()
			op := newStartedOp(t, ctx)
			err := op.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
				RequestId: op.GetRequestId(),
				Outcome: &persistencespb.ChasmNexusCompletion_Failure{
					Failure: &failurepb.Failure{
						Message: "canceled",
						FailureInfo: &failurepb.Failure_CanceledFailureInfo{
							CanceledFailureInfo: &failurepb.CanceledFailureInfo{},
						},
					},
				},
			})
			require.NoError(t, err)
			require.Equal(t, nexusoperationpb.OPERATION_STATUS_CANCELED, op.GetStatus())
		})

		t.Run("CompletionBeforeStart", func(t *testing.T) {
			ctx := newCtx()
			op := newScheduledTestOperation(t, ctx)
			startTime := defaultTime.Add(-time.Second)
			err := op.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
				StartTime:      timestamppb.New(startTime),
				RequestId:      op.GetRequestId(),
				OperationToken: "tok",
				Outcome: &persistencespb.ChasmNexusCompletion_Failure{
					Failure: &failurepb.Failure{
						Message: "canceled",
						FailureInfo: &failurepb.Failure_CanceledFailureInfo{
							CanceledFailureInfo: &failurepb.CanceledFailureInfo{},
						},
					},
				},
			})
			require.NoError(t, err)
			require.Equal(t, nexusoperationpb.OPERATION_STATUS_CANCELED, op.GetStatus())
			require.Equal(t, "tok", op.GetOperationToken())
			require.Equal(t, startTime, op.GetStartedTime().AsTime())
		})
	})
}

func TestDescribeCircuitBreaker(t *testing.T) {
	t.Parallel()

	for _, endpoint := range []string{"test-endpoint", commonnexus.SystemEndpoint} {
		for _, status := range protoutils.EnumValues[nexusoperationpb.OperationStatus]() {
			for _, cancellationStatus := range protoutils.EnumValues[nexusoperationpb.CancellationStatus]() {
				for _, breaker := range []string{"closed", "open"} {
					t.Run(endpoint+"/"+status.String()+"/"+cancellationStatus.String()+"/"+breaker, func(t *testing.T) {
						t.Parallel()

						// System endpoint tasks run on the transfer queue, which has no circuit breaker.
						checksBreaker := endpoint != commonnexus.SystemEndpoint
						blocked := checksBreaker && breaker == "open"

						ctx := newCallbackTestContext()
						calls := 0
						ctx.GoCtx = context.WithValue(context.Background(), OperationContextKey, &OperationContext{
							DestinationBlocked: func(namespaceID, destination string) bool {
								calls++
								require.Equal(t, "ns-id", namespaceID)
								require.Equal(t, endpoint, destination)
								return breaker == "open"
							},
						})
						op := newTestOperation()
						op.Endpoint = endpoint
						op.Status = status
						op.RequestData = chasm.NewDataField(ctx, &nexusoperationpb.OperationRequestData{})
						op.Visibility = chasm.NewComponentField(ctx, chasm.NewVisibility(ctx))
						if cancellationStatus != nexusoperationpb.CANCELLATION_STATUS_UNSPECIFIED {
							op.Cancellation = chasm.NewComponentField(ctx, newCancellation(&nexusoperationpb.CancellationState{
								Status: cancellationStatus,
							}))
						}

						resp, err := op.buildDescribeResponse(ctx, &nexusoperationpb.DescribeNexusOperationRequest{
							FrontendRequest: &workflowservice.DescribeNexusOperationExecutionRequest{},
						})
						require.NoError(t, err)
						info := resp.GetFrontendResponse().GetInfo()
						state, reason := PendingOperationState(status), ""
						if status == nexusoperationpb.OPERATION_STATUS_SCHEDULED && blocked {
							state, reason = enumspb.PENDING_NEXUS_OPERATION_STATE_BLOCKED, "The circuit breaker is open."
						}
						require.Equal(t, state, info.GetState())
						require.Equal(t, reason, info.GetBlockedReason())
						require.Equal(t, operationExecutionStatus(status), info.GetStatus())
						cancelState, cancelReason := CancellationAPIState(cancellationStatus), ""
						if cancellationStatus == nexusoperationpb.CANCELLATION_STATUS_SCHEDULED && blocked {
							cancelState, cancelReason = enumspb.NEXUS_OPERATION_CANCELLATION_STATE_BLOCKED, "The circuit breaker is open."
						}
						require.Equal(t, cancelState, info.GetCancellationInfo().GetState())
						require.Equal(t, cancelReason, info.GetCancellationInfo().GetBlockedReason())
						expectedCalls := 0
						if checksBreaker {
							if status == nexusoperationpb.OPERATION_STATUS_SCHEDULED {
								expectedCalls++
							}
							if cancellationStatus == nexusoperationpb.CANCELLATION_STATUS_SCHEDULED {
								expectedCalls++
							}
						}
						require.Equal(t, expectedCalls, calls)
						require.Equal(t, status, op.Status)
						if cancellation, ok := op.Cancellation.TryGet(ctx); ok {
							require.Equal(t, cancellationStatus, cancellation.Status)
						}
					})
				}
			}
		}
	}
}

func TestDestinationBlocked_Panics(t *testing.T) {
	t.Parallel()

	for _, endpoint := range []string{"test-endpoint", commonnexus.SystemEndpoint} {
		t.Run(endpoint+"/missing OperationContext", func(t *testing.T) {
			t.Parallel()

			ctx := newCallbackTestContext()
			ctx.GoCtx = context.Background()
			op := newTestOperation()
			op.Endpoint = endpoint
			require.Panics(t, func() { op.DestinationBlocked(ctx) })
		})
	}

	t.Run("unset DestinationBlocked", func(t *testing.T) {
		t.Parallel()

		ctx := newCallbackTestContext()
		ctx.GoCtx = context.WithValue(context.Background(), OperationContextKey, &OperationContext{})
		op := newTestOperation()
		require.Panics(t, func() { op.DestinationBlocked(ctx) })
	})
}

func TestDescribeOutcome(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		status          nexusoperationpb.OperationStatus
		outcome         *nexusoperationpb.OperationOutcome // nil means no outcome set
		lastAttemptFail *failurepb.Failure
		expectedResult  *commonpb.Payload
		expectedFailure *failurepb.Failure
	}{
		{
			name:   "Successful",
			status: nexusoperationpb.OPERATION_STATUS_SUCCEEDED,
			outcome: &nexusoperationpb.OperationOutcome{
				Variant: &nexusoperationpb.OperationOutcome_Successful_{
					Successful: &nexusoperationpb.OperationOutcome_Successful{Result: payload.EncodeString("result")},
				},
			},
			expectedResult: payload.EncodeString("result"),
		},
		{
			name:   "Failed",
			status: nexusoperationpb.OPERATION_STATUS_FAILED,
			outcome: &nexusoperationpb.OperationOutcome{
				Variant: &nexusoperationpb.OperationOutcome_Failed_{
					Failed: &nexusoperationpb.OperationOutcome_Failed{
						Failure: &failurepb.Failure{Message: "outcome failure"},
					},
				},
			},
			expectedFailure: &failurepb.Failure{Message: "outcome failure"},
		},
		{
			name:            "NoOutcome_FallsBackToLastAttemptFailure",
			status:          nexusoperationpb.OPERATION_STATUS_TIMED_OUT,
			lastAttemptFail: &failurepb.Failure{Message: "last attempt failure"},
			expectedFailure: &failurepb.Failure{Message: "last attempt failure"},
		},
		{
			name:   "Outcome_PreferredOverLastAttemptFailure",
			status: nexusoperationpb.OPERATION_STATUS_TIMED_OUT,
			outcome: &nexusoperationpb.OperationOutcome{
				Variant: &nexusoperationpb.OperationOutcome_Failed_{
					Failed: &nexusoperationpb.OperationOutcome_Failed{
						Failure: &failurepb.Failure{Message: "operation timed out"},
					},
				},
			},
			lastAttemptFail: &failurepb.Failure{Message: "last attempt failure"},
			expectedFailure: &failurepb.Failure{Message: "operation timed out"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &chasm.MockMutableContext{}
			op := NewOperation(&nexusoperationpb.OperationState{
				Status:             tc.status,
				LastAttemptFailure: tc.lastAttemptFail,
			})
			if tc.outcome != nil {
				op.Outcome = chasm.NewDataField(ctx, tc.outcome)
			}

			result, failure := op.outcome(ctx)
			protorequire.ProtoEqual(t, tc.expectedResult, result)
			protorequire.ProtoEqual(t, tc.expectedFailure, failure)
		})
	}
}

// TestOperation_BuildExecutionInfo_ReturnsIsolatedSearchAttributes proves that the
// DescribeNexusOperation response carries an isolated copy of the Visibility component's
// search-attribute map.
//
// CustomSearchAttributes returns the component's live map by reference, and the describe
// response is marshalled by gRPC after the read lease is released, so aliasing it would
// let a concurrent mutation race the marshal ("concurrent map iteration and map write").
// Rather than race the panic (nondeterministic), we test the positive invariant: mutating
// the returned response map must not touch the live component map. Before the fix this
// fails because the maps are shared.
func TestOperation_BuildExecutionInfo_ReturnsIsolatedSearchAttributes(t *testing.T) {
	logger := log.NewNoopLogger()
	registry := chasm.NewRegistry(logger)
	require.NoError(t, registry.Register(&chasm.CoreLibrary{}))
	require.NoError(t, registry.Register(&Library{}))

	timeSource := clock.NewEventTimeSource()
	timeSource.Update(time.Now())
	nodeBackend := &chasm.MockNodeBackend{
		HandleNextTransitionCount: func() int64 { return 2 },
		HandleGetCurrentVersion:   func() int64 { return 1 },
		HandleCurrentVersionedTransition: func() *persistencespb.VersionedTransition {
			return &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1}
		},
	}
	root := chasm.NewEmptyTree(registry, nodeBackend, chasm.DefaultPathEncoder, logger, metrics.NoopMetricsHandler)
	ctx := chasm.NewMutableContext(context.Background(), root)

	op := NewOperation(&nexusoperationpb.OperationState{Status: nexusoperationpb.OPERATION_STATUS_STARTED})
	op.RequestData = chasm.NewDataField(ctx, &nexusoperationpb.OperationRequestData{})
	visibility, err := chasm.NewVisibilityWithData(
		ctx,
		map[string]*commonpb.Payload{"saKey": payload.EncodeString("v")},
		nil,
	)
	require.NoError(t, err)
	op.Visibility = chasm.NewComponentField(ctx, visibility)
	require.NoError(t, root.SetRootComponent(op))
	_, err = root.CloseTransaction(context.Background(), true)
	require.NoError(t, err)

	ctx = chasm.NewMutableContext(context.Background(), root)
	info := op.buildExecutionInfo(ctx)
	require.Contains(t, info.GetSearchAttributes().GetIndexedFields(), "saKey")

	// Mutating the response map must not reach back into the live Visibility component map.
	info.GetSearchAttributes().GetIndexedFields()["injected"] = payload.EncodeString("x")
	require.NotContains(t, op.Visibility.Get(ctx).CustomSearchAttributes(ctx), "injected",
		"DescribeNexusOperation response SearchAttributes must be a copy, not the live Visibility map")
}

func TestDescribeCallerRPSThrottled(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		breakerOpen bool
		backingOff  bool
		wantReason  string
	}{
		{name: "throttled", wantReason: "Requests from this namespace to the endpoint are being rate limited."},
		{name: "breaker takes precedence", breakerOpen: true, wantReason: "The circuit breaker is open."},
		{name: "backing off", backingOff: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := newCallbackTestContext()
			ctx.GoCtx = context.WithValue(t.Context(), OperationContextKey, &OperationContext{
				DestinationBlocked: func(string, string) bool { return tc.breakerOpen },
				DestinationThrottled: func(ns namespace.Name, destination string) bool {
					require.Equal(t, namespace.Name("ns-name"), ns)
					require.Equal(t, "endpoint", destination)
					return true
				},
			})
			op := newTestOperation()
			op.Endpoint = "endpoint"
			op.Status = nexusoperationpb.OPERATION_STATUS_SCHEDULED
			cancel := newCancellation(&nexusoperationpb.CancellationState{Status: nexusoperationpb.CANCELLATION_STATUS_SCHEDULED})
			if tc.backingOff {
				op.Status = nexusoperationpb.OPERATION_STATUS_BACKING_OFF
				cancel.Status = nexusoperationpb.CANCELLATION_STATUS_BACKING_OFF
			}
			op.Cancellation = chasm.NewComponentField(ctx, cancel)
			op.RequestData = chasm.NewDataField(ctx, &nexusoperationpb.OperationRequestData{})
			op.Visibility = chasm.NewComponentField(ctx, chasm.NewVisibility(ctx))
			opStatus, cancelStatus := op.Status, cancel.Status
			info := op.buildExecutionInfo(ctx)
			wantState, wantCancelState := PendingOperationState(opStatus), CancellationAPIState(cancelStatus)
			if tc.wantReason != "" {
				wantState = enumspb.PENDING_NEXUS_OPERATION_STATE_BLOCKED
				wantCancelState = enumspb.NEXUS_OPERATION_CANCELLATION_STATE_BLOCKED
			}
			require.Equal(t, wantState, info.State)
			require.Equal(t, wantCancelState, info.CancellationInfo.State)
			require.Equal(t, tc.wantReason, info.BlockedReason)
			require.Equal(t, tc.wantReason, info.CancellationInfo.BlockedReason)
		})
	}
}

func TestStandaloneOperationRecordsSchedulerPrincipal(t *testing.T) {
	t.Parallel()

	principal := &commonpb.Principal{Type: "users", Name: "scheduler", AuthContext: []byte("scheduler-id")}
	for _, tc := range []struct {
		name          string
		namespaceName string
		library       *Library
		wantPrincipal *commonpb.Principal
	}{
		{
			name:          "enabled for namespace",
			namespaceName: "enabled-ns",
			library: newLibrary(libraryParams{
				Config: &Config{
					EnablePrincipalPropagation: func(ns string) bool { return ns == "enabled-ns" },
				},
				DynamicConfig: dynamicconfig.NewNoopCollection(),
			}),
			wantPrincipal: principal,
		},
		{
			name:          "disabled for namespace",
			namespaceName: "disabled-ns",
			library: newLibrary(libraryParams{
				Config: &Config{
					EnablePrincipalPropagation: func(ns string) bool { return ns == "enabled-ns" },
				},
				DynamicConfig: dynamicconfig.NewNoopCollection(),
			}),
		},
		{
			name:          "nil library",
			namespaceName: "enabled-ns",
			library:       NewNilLibrary(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			logger := log.NewNoopLogger()
			registry := chasm.NewRegistry(logger)
			require.NoError(t, registry.Register(&chasm.CoreLibrary{}))
			require.NoError(t, registry.Register(tc.library))
			backend := &chasm.MockNodeBackend{
				HandleGetNamespaceEntry: func() *namespace.Namespace {
					return namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Name: tc.namespaceName}, nil, false, nil, 0)
				},
				HandleNextTransitionCount: func() int64 { return 1 },
				HandleGetCurrentVersion:   func() int64 { return 1 },
				HandleCurrentVersionedTransition: func() *persistencespb.VersionedTransition {
					return &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1}
				},
			}
			root := chasm.NewEmptyTree(registry, backend, chasm.DefaultPathEncoder, logger, metrics.NoopMetricsHandler)
			op := newTestOperation()
			require.NoError(t, root.SetRootComponent(op))
			mutation, err := root.CloseTransaction(headers.SetPrincipal(t.Context(), principal), true)
			require.NoError(t, err)
			protorequire.ProtoEqual(t, tc.wantPrincipal, mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes().GetStartedByPrincipal())
		})
	}
}

func TestOperationLoadsSchedulerPrincipal(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		principal *commonpb.Principal
	}{
		{name: "no recorded principal"},
		{name: "legacy principal", principal: &commonpb.Principal{Type: "users", Name: "scheduler"}},
		{name: "with auth context", principal: &commonpb.Principal{Type: "users", Name: "scheduler", AuthContext: []byte("scheduler-id")}},
	} {
		for _, scope := range []struct {
			name       string
			standalone bool
		}{
			{name: "workflow"},
			{name: "standalone", standalone: true},
		} {
			t.Run(tc.name+"/"+scope.name, func(t *testing.T) {
				t.Parallel()
				ctx := &chasm.MockContext{
					HandleExecutionInfo: func() chasm.ExecutionInfo {
						require.True(t, scope.standalone)
						return chasm.ExecutionInfo{StartedByPrincipal: tc.principal}
					},
					HandleNamespaceEntry: func() *namespace.Namespace {
						return namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Name: "ns-name"}, nil, false, nil, 0)
					},
				}
				op := newTestOperation()
				op.RequestData = chasm.NewDataField(nil, &nexusoperationpb.OperationRequestData{})
				if !scope.standalone {
					op.Store = chasm.NewMockParentPtr[OperationStore](&mockStoreComponent{invocationData: InvocationData{Principal: tc.principal}})
				}
				cancellation := newCancellation(&nexusoperationpb.CancellationState{})
				cancellation.Operation = chasm.NewMockParentPtr(op)

				start, err := op.loadStartArgs(ctx, nil)
				require.NoError(t, err)
				cancel, err := cancellation.loadArgs(ctx, nil)
				require.NoError(t, err)
				protorequire.ProtoEqual(t, tc.principal, start.principal)
				protorequire.ProtoEqual(t, tc.principal, cancel.principal)
				if tc.principal != nil {
					require.NotSame(t, tc.principal, start.principal)
					require.NotSame(t, tc.principal, cancel.principal)
				}
			})
		}
	}
}
