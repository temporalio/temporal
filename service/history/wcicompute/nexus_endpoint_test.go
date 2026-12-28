package wcicompute

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/compute"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/api/workercontrollerservice/v1"
	"go.temporal.io/server/chasm/lib/workercontroller"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/nexus/nexustest"
	"go.uber.org/mock/gomock"
)

func workerEndpoint(namespaceID, taskQueue string) *persistencespb.NexusEndpointEntry {
	return &persistencespb.NexusEndpointEntry{Endpoint: &persistencespb.NexusEndpoint{Spec: &persistencespb.NexusEndpointSpec{
		Target: &persistencespb.NexusEndpointTarget{Variant: &persistencespb.NexusEndpointTarget_Worker_{
			Worker: &persistencespb.NexusEndpointTarget_Worker{NamespaceId: namespaceID, TaskQueue: taskQueue},
		}},
	}}}
}

// newEndpointTestClient enables nexus and serves endpoints from lookup.
func newEndpointTestClient(t *testing.T, settings dynamicconfig.StaticClient, lookup func(namespace.ID, string) (*persistencespb.NexusEndpointEntry, error)) (*Client, *fakeMatching) {
	t.Helper()
	if settings == nil {
		settings = dynamicconfig.StaticClient{}
	}
	if _, ok := settings[client.WorkerControllerEnabledComputeProviders.Key()]; !ok {
		settings[client.WorkerControllerEnabledComputeProviders.Key()] = []string{"nexus"}
	}
	dc := testDC(settings)
	matching := &fakeMatching{server: nil}
	registry := nexustest.FakeEndpointRegistry{OnGetByName: func(_ context.Context, ns namespace.ID, name string) (*persistencespb.NexusEndpointEntry, error) {
		return lookup(ns, name)
	}}
	nexus := NewNexusClient(matching, namespace.NewMockRegistry(gomock.NewController(t)), registry, dc)
	return NewClient(NewFactory(dc, nexus, nexus)).(*Client), matching
}

func nexusSpec(endpoint string) *iface.ComputeProviderSpec {
	return &iface.ComputeProviderSpec{ProviderType: iface.ComputeProviderTypeNexus, NexusEndpoint: endpoint}
}

func respondInvoke(failure *workercontrollerservice.ComputeFailure) func(*matchingservice.DispatchNexusTaskRequest) (*matchingservice.DispatchNexusTaskResponse, error) {
	return func(*matchingservice.DispatchNexusTaskRequest) (*matchingservice.DispatchNexusTaskResponse, error) {
		payload, err := converter.GetDefaultDataConverter().ToPayload(&workercontrollerservice.InvokeWorkerResponse{Failure: failure})
		if err != nil {
			return nil, err
		}
		return syncSuccess(payload), nil
	}
}

func TestNexusProviderGatedByAllowList(t *testing.T) {
	never := func(namespace.ID, string) (*persistencespb.NexusEndpointEntry, error) { panic("not resolved") }
	off, _ := newEndpointTestClient(t, dynamicconfig.StaticClient{client.WorkerControllerEnabledComputeProviders.Key(): []string{"test-invoke"}}, never)
	require.False(t, off.Supports("ns", "nexus"))
	_, err := off.factory.For("ns-id", "ns", nexusSpec("ep"))
	require.ErrorIs(t, err, workercontroller.ErrProviderNotSupportedOnCHASM)

	on, _ := newEndpointTestClient(t, nil, never)
	require.True(t, on.Supports("ns", "nexus"))
	require.Equal(t, wcimetrics.ComputePathNexus, on.ComputePath("ns", "nexus"))
	_, ok := on.LaunchStrategy("ns", "nexus")
	require.False(t, ok, "the handler decides; the compatibility check is skipped")
}

func TestNexusProviderDispatchesToEndpointTarget(t *testing.T) {
	var caller namespace.ID
	c, matching := newEndpointTestClient(t, nil, func(ns namespace.ID, name string) (*persistencespb.NexusEndpointEntry, error) {
		caller = ns
		require.Equal(t, "ep", name)
		return workerEndpoint("customer-ns-id", "customer-tq"), nil
	})
	matching.respond = respondInvoke(nil)

	require.NoError(t, c.InvokeWorker(context.Background(), rc, nexusSpec("ep"), "req"))
	require.Equal(t, namespace.ID(rc.NamespaceID), caller, "resolved as the WCI's namespace, for the allowed-caller check")
	req := matching.requests[0]
	require.Equal(t, "customer-ns-id", req.GetNamespaceId())
	require.Equal(t, "customer-tq", req.GetTaskQueue().GetName())
	require.Equal(t, "ep", req.GetRequest().GetEndpoint())
}

func TestNexusProviderEndpointErrors(t *testing.T) {
	for name, tc := range map[string]struct {
		entry *persistencespb.NexusEndpointEntry
		err   error
		class compute.FailureClass
	}{
		"not found":       {err: serviceerror.NewNotFound("no"), class: compute.FailureNotFound},
		"caller denied":   {err: serviceerror.NewPermissionDenied("no", ""), class: compute.FailureAccessDenied},
		"external target": {entry: &persistencespb.NexusEndpointEntry{}, class: compute.FailureRejected},
	} {
		t.Run(name, func(t *testing.T) {
			c, matching := newEndpointTestClient(t, nil, func(namespace.ID, string) (*persistencespb.NexusEndpointEntry, error) { return tc.entry, tc.err })
			err := c.InvokeWorker(context.Background(), rc, nexusSpec("ep"), "req")
			var pErr *compute.ProviderError
			require.ErrorAs(t, err, &pErr)
			require.Equal(t, tc.class, pErr.Class)
			require.Empty(t, matching.requests)
		})
	}

	c, _ := newEndpointTestClient(t, nil, func(namespace.ID, string) (*persistencespb.NexusEndpointEntry, error) {
		return nil, serviceerror.NewUnavailable("registry down")
	})
	err := c.InvokeWorker(context.Background(), rc, nexusSpec("ep"), "req")
	var pErr *compute.ProviderError
	require.NotErrorAs(t, err, &pErr, "a registry outage is ours, so it retries")
}

func TestNexusProviderTruncatesFailureMessage(t *testing.T) {
	c, matching := newEndpointTestClient(t, dynamicconfig.StaticClient{workercontroller.NexusFailureMessageMaxBytes.Key(): 8},
		func(namespace.ID, string) (*persistencespb.NexusEndpointEntry, error) {
			return workerEndpoint("customer-ns-id", "tq"), nil
		})
	matching.respond = respondInvoke(&workercontrollerservice.ComputeFailure{
		FailureClass: workercontrollerservice.FAILURE_CLASS_REJECTED,
		Message:      strings.Repeat("x", 10_000),
	})

	err := c.InvokeWorker(context.Background(), rc, nexusSpec("ep"), "req")
	var pErr *compute.ProviderError
	require.ErrorAs(t, err, &pErr)
	require.Equal(t, compute.FailureRejected, pErr.Class)
	require.Equal(t, "xxxxxxxx", err.Error())
}
