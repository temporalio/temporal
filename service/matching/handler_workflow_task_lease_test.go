package matching

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/service/matching/workers"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type leaseLookupRegistry struct {
	workers.Registry
	heartbeat  *workerpb.WorkerHeartbeat
	receivedAt time.Time
	err        error
}

func (r leaseLookupRegistry) DescribeWorker(namespace.ID, string) (workers.WorkerDescription, error) {
	return workers.WorkerDescription{Heartbeat: r.heartbeat, ReceivedAt: r.receivedAt}, r.err
}

type leaseOwnershipLookup func(string, time.Time, time.Time) (string, time.Time)

func (f leaseOwnershipLookup) LookupOwnershipChange(key string, since, now time.Time) (string, time.Time) {
	return f(key, since, now)
}

func TestDescribeWorkerLeaseGraceAfterOwnershipMove(t *testing.T) {
	t.Parallel()
	const leaseTimeout = 5 * time.Second
	grace := dynamicconfig.MatchingWorkerRegistryLeaseStartupGracePeriod.Get(dynamicconfig.NewNoopCollection())()
	now := time.Now()
	moved := now.Add(-10 * time.Second)
	notFound := serviceerror.NewNotFound("missing worker")
	for _, tc := range []struct {
		name       string
		owner      string
		moved      time.Time
		receivedAt time.Time
		wantGrace  bool
	}{
		{"new owner", "matching-b", moved, time.Time{}, true},
		{"ownership grace elapsed", "matching-b", now.Add(-25 * time.Second), time.Time{}, false},
		{"already owned the registry", "matching-b", time.Time{}, time.Time{}, false},
		{"lookup routed to previous owner", "matching-a", moved, time.Time{}, false},
		{"expired heartbeat predates acquisition", "matching-b", moved, moved.Add(-time.Second), true},
		{"expired heartbeat received by current owner", "matching-b", moved, moved.Add(time.Second), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			registry := leaseLookupRegistry{err: notFound}
			if !tc.receivedAt.IsZero() {
				registry = leaseLookupRegistry{
					heartbeat: &workerpb.WorkerHeartbeat{WorkerInstanceKey: "worker"}, receivedAt: tc.receivedAt,
				}
			}
			handler := &Handler{
				config:                      &Config{WorkflowTaskLeaseTimeout: dynamicconfig.GetDurationPropertyFn(leaseTimeout)},
				logger:                      log.NewTestLogger(),
				workersRegistry:             registry,
				workerLeaseRecoveryDeadline: now.Add(-time.Minute),
				workerLeaseRecoveryGrace:    grace,
				address:                     "matching-b",
				workerRegistryOwnership: leaseOwnershipLookup(func(key string, since, now time.Time) (string, time.Time) {
					wantKey, _ := tqid.WorkerRegistryPartition("namespace").RoutingKey(0)
					require.Equal(t, wantKey, key)
					require.Equal(t, grace, now.Sub(since))
					return tc.owner, tc.moved
				}),
			}
			request := &matchingservice.DescribeWorkerRequest{
				NamespaceId:            "namespace",
				Request:                &workflowservice.DescribeWorkerRequest{WorkerInstanceKey: "worker"},
				CheckWorkflowTaskLease: true,
			}
			for range 2 {
				response, err := handler.DescribeWorker(t.Context(), request)
				if tc.wantGrace {
					require.NoError(t, err)
					protorequire.ProtoEqual(t, &matchingservice.DescribeWorkerResponse{
						WorkerLeaseRecoveryDeadline: timestamppb.New(moved.Add(25 * time.Second)),
					}, response)
				} else if tc.owner != handler.address {
					require.ErrorAs(t, err, new(*serviceerror.Unavailable))
				} else if tc.receivedAt.IsZero() {
					require.ErrorIs(t, err, notFound)
				} else {
					require.NoError(t, err)
					protorequire.ProtoEqual(t, &matchingservice.DescribeWorkerResponse{
						WorkerInfo:            &workerpb.WorkerInfo{WorkerHeartbeat: registry.heartbeat},
						WorkerLeaseExpiration: timestamppb.New(tc.receivedAt.Add(leaseTimeout)),
					}, response)
				}
			}
		})
	}
}

func TestDescribeWorkerLeaseStartupGrace(t *testing.T) {
	t.Parallel()
	now := time.Now()
	graceDeadline := now.Add(time.Minute)
	oldReceipt := now.Add(-20 * time.Second)
	lease := &workerpb.WorkerHeartbeat{
		WorkerInstanceKey: "worker",
		HeartbeatTime:     timestamppb.New(now.Add(time.Hour)),
	}
	missingWorker := serviceerror.NewNotFound("missing worker")
	missingNamespace := serviceerror.NewNamespaceNotFound("namespace")
	unavailable := serviceerror.NewUnavailable("registry unavailable")
	recoveryResponse := &matchingservice.DescribeWorkerResponse{
		WorkerLeaseRecoveryDeadline: timestamppb.New(graceDeadline),
	}
	for _, tc := range []struct {
		name       string
		checkLease bool
		deadline   time.Time
		registry   leaseLookupRegistry
		want       *matchingservice.DescribeWorkerResponse
		wantError  error
	}{
		{
			name: "cold worker missing", checkLease: true, deadline: graceDeadline,
			registry: leaseLookupRegistry{err: missingWorker}, want: recoveryResponse,
		},
		{
			name: "cold namespace missing", checkLease: true, deadline: graceDeadline,
			registry: leaseLookupRegistry{err: missingNamespace}, want: recoveryResponse,
		},
		{
			name: "public describe still returns not found", deadline: graceDeadline,
			registry: leaseLookupRegistry{err: missingWorker}, wantError: missingWorker,
		},
		{
			name: "grace elapsed", checkLease: true, deadline: now.Add(-time.Minute),
			registry: leaseLookupRegistry{err: missingWorker}, wantError: missingWorker,
		},
		{
			name: "lookup unavailable", checkLease: true, deadline: graceDeadline,
			registry: leaseLookupRegistry{err: unavailable}, wantError: unavailable,
		},
		{
			name: "returning worker has a live lease", checkLease: true, deadline: graceDeadline,
			registry: leaseLookupRegistry{heartbeat: lease, receivedAt: now},
			want: &matchingservice.DescribeWorkerResponse{
				WorkerInfo:            &workerpb.WorkerInfo{WorkerHeartbeat: lease},
				WorkerLeaseExpiration: timestamppb.New(now.Add(15 * time.Second)),
			},
		},
		{
			name: "worker is registered but lease has expired", checkLease: true, deadline: graceDeadline,
			registry: leaseLookupRegistry{heartbeat: lease, receivedAt: oldReceipt},
			want: &matchingservice.DescribeWorkerResponse{
				WorkerInfo:            &workerpb.WorkerInfo{WorkerHeartbeat: lease},
				WorkerLeaseExpiration: timestamppb.New(oldReceipt.Add(15 * time.Second)),
			},
		},
		{
			name: "public describe still returns registered worker", deadline: graceDeadline,
			registry: leaseLookupRegistry{heartbeat: lease, receivedAt: oldReceipt},
			want: &matchingservice.DescribeWorkerResponse{
				WorkerInfo: &workerpb.WorkerInfo{WorkerHeartbeat: lease},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := &Handler{
				config:                      &Config{WorkflowTaskLeaseTimeout: dynamicconfig.MatchingWorkflowTaskLeaseTimeout.Get(dynamicconfig.NewNoopCollection())},
				logger:                      log.NewTestLogger(),
				workersRegistry:             tc.registry,
				workerLeaseRecoveryDeadline: tc.deadline,
			}
			response, err := h.DescribeWorker(t.Context(), &matchingservice.DescribeWorkerRequest{
				NamespaceId:            "namespace",
				Request:                &workflowservice.DescribeWorkerRequest{WorkerInstanceKey: lease.GetWorkerInstanceKey()},
				CheckWorkflowTaskLease: tc.checkLease,
			})
			if tc.wantError != nil {
				require.ErrorIs(t, err, tc.wantError)
				require.Nil(t, response)
				return
			}
			require.NoError(t, err)
			protorequire.ProtoEqual(t, tc.want, response)
		})
	}
}
