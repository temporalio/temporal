//go:build test_dep

package failpointservice

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/failpointservice/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/testx/failpoint"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var (
	testFault  = failpoint.NewFaultKey("remote.fault", "A remote fault.", failpoint.ExactOnly)
	testSwitch = failpoint.NewSwitch("remote.switch", "A remote switch.")
	testError  = failpoint.DeclareError("remote.error", errors.New("a declared error"))
)

func TestValidation(t *testing.T) {
	t.Parallel()

	fault := &failpointservice.Target{Key: testFault.Name()}
	for _, tc := range []struct {
		name                    string
		target                  *failpointservice.Target
		recurrence              enumsspb.FailpointRecurrence
		errorName, errorMessage *wrapperspb.StringValue
		code                    codes.Code
		message                 string
	}{
		{name: "unknown key", target: &failpointservice.Target{Key: "remote.unknown"}, code: codes.NotFound, message: testFault.Name()},
		{name: "missing key", code: codes.InvalidArgument, message: "key is required"},
		{name: "wrong kind", target: &failpointservice.Target{Key: testSwitch.Name()}, code: codes.InvalidArgument, message: "requires a fault key"},
		{name: "unknown scope", target: &failpointservice.Target{Key: testFault.Name(), Scope: map[string]string{"cluster": "a"}}, code: codes.InvalidArgument, message: "known dimensions: endpoint, namespaceID, shardID"},
		{name: "empty scope value", target: &failpointservice.Target{Key: testFault.Name(), Scope: map[string]string{"namespaceID": ""}}, code: codes.InvalidArgument, message: "empty value"},
		{name: "unspecified recurrence", target: fault, errorName: wrapperspb.String("remote.error"), code: codes.InvalidArgument, message: "ONCE or ALWAYS"},
		{name: "unknown recurrence", target: fault, recurrence: enumsspb.FailpointRecurrence(42), errorName: wrapperspb.String("remote.error"), code: codes.InvalidArgument, message: "ONCE or ALWAYS"},
		{name: "no error", target: fault, recurrence: enumsspb.FAILPOINT_RECURRENCE_ALWAYS, code: codes.InvalidArgument, message: "exactly one"},
		{name: "both errors", target: fault, recurrence: enumsspb.FAILPOINT_RECURRENCE_ALWAYS, errorName: wrapperspb.String("remote.error"), errorMessage: wrapperspb.String(""), code: codes.InvalidArgument, message: "exactly one"},
		{name: "unknown error", target: fault, recurrence: enumsspb.FAILPOINT_RECURRENCE_ALWAYS, errorName: wrapperspb.String("remote.unknown"), code: codes.InvalidArgument, message: "known errors: remote.error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			registry := failpoint.NewRegistry()
			_, err := newHandler(registry, log.NewNoopLogger()).InjectReturn(t.Context(), &failpointservice.InjectReturnRequest{
				Target: tc.target, Recurrence: tc.recurrence, ErrorName: tc.errorName, ErrorMessage: tc.errorMessage,
			})
			require.Equal(t, tc.code, status.Code(err))
			require.ErrorContains(t, err, tc.message)
			require.False(t, registry.Configured())
		})
	}

	for _, tc := range []struct {
		name     string
		duration *durationpb.Duration
	}{
		{name: "missing"},
		{name: "negative", duration: durationpb.New(-time.Second)},
		{name: "invalid nanos", duration: &durationpb.Duration{Nanos: 1_000_000_000}},
		{name: "overflow", duration: &durationpb.Duration{Seconds: 10_000_000_000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := newHandler(failpoint.NewRegistry(), log.NewNoopLogger()).InjectPause(t.Context(), &failpointservice.InjectPauseRequest{
				Target: fault, Recurrence: enumsspb.FAILPOINT_RECURRENCE_ALWAYS, Duration: tc.duration,
			})
			require.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}
}

func TestRulesSeedPrecision(t *testing.T) {
	t.Parallel()
	set, err := parseRules(`{"seed":18446744073709551615,"rules":[]}`)
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), set.Seed)
}

func TestApplyRulesLogsSeed(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		rules string
		seed  uint64
	}{
		{
			name:  "omitted seed",
			rules: `{"rules":[{"key":"remote.switch","activationProbability":1,"fireProbability":1}]}`,
		},
		{
			name:  "explicit seed",
			rules: `{"seed":42,"rules":[{"key":"remote.switch","activationProbability":1,"fireProbability":1}]}`,
			seed:  42,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			logger := testlogger.NewTestLogger(t, testlogger.FailOnAnyUnexpectedError)
			logs := logger.StartCapture()
			_, err := newHandler(failpoint.NewRegistry(), logger).ApplyRules(t.Context(), &failpointservice.ApplyRulesRequest{
				RulesJson: tc.rules,
			})
			require.NoError(t, err)
			logs.RequireContains(t, testlogger.CapturedLogPattern{
				Level:   testlogger.Info,
				Message: "Applied failpoint rules through FailpointService",
				Tags: map[string]any{
					"failpoint-seed": tc.seed,
				},
			})
		})
	}
}

func TestAwaitBlockCanceled(t *testing.T) {
	t.Parallel()
	handler := newHandler(failpoint.NewRegistry(), log.NewNoopLogger())
	target := &failpointservice.Target{Key: testFault.Name()}
	_, err := handler.InjectBlock(t.Context(), &failpointservice.InjectBlockRequest{
		Target: target, Recurrence: enumsspb.FAILPOINT_RECURRENCE_ALWAYS,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = handler.AwaitBlock(ctx, &failpointservice.AwaitBlockRequest{Target: target})
	require.Equal(t, codes.Canceled, status.Code(err))
}
