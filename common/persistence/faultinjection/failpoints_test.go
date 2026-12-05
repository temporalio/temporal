package faultinjection_test

import (
	"errors"
	"fmt"
	"testing"

	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/persistence/mock"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
	"go.uber.org/mock/gomock"
)

type injectorSuite struct {
	parallelsuite.Suite[*injectorSuite]
}

func TestInjectorSuite(t *testing.T) {
	parallelsuite.Run(t, &injectorSuite{})
}

func getTarget(namespaceID string) config.FaultInjectionTarget {
	return config.FaultInjectionTarget{
		Store:   config.ExecutionStoreName,
		Method:  "GetWorkflowExecution",
		Request: &persistence.GetWorkflowExecutionRequest{NamespaceID: namespaceID},
	}
}

func (s *injectorSuite) TestNilRegistry() {
	s.Nil(faultinjection.NewFailpointInjector(nil))
}

func (s *injectorSuite) TestUnconfiguredRegistry() {
	injector := faultinjection.NewFailpointInjector(failpoint.NewRegistry())
	s.NoError(injector(getTarget("ns-1")))
}

func (s *injectorSuite) TestScopedToNamespaceID() {
	errInjected := errors.New("injected")
	key := faultinjection.FailpointKey(config.ExecutionStoreName, "GetWorkflowExecution")
	matching := getTarget("ns-1")
	otherMethod := matching
	otherMethod.Method = "UpdateWorkflowExecution"
	nilRequest := matching
	nilRequest.Request = (*persistence.GetWorkflowExecutionRequest)(nil)
	for _, tc := range []struct {
		name   string
		target config.FaultInjectionTarget
		want   error
	}{
		{name: "matching namespace", target: matching, want: errInjected},
		{name: "different namespace", target: getTarget("ns-2")},
		{name: "empty namespace", target: getTarget("")},
		{name: "different method", target: otherMethod},
		{name: "nil request", target: nilRequest},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			registry := failpoint.NewRegistry()
			fp := failpoint.New(key)
			fp.CallWith(func(request *persistence.GetWorkflowExecutionRequest) error {
				if request == matching.Request {
					return errInjected
				}
				return errors.New("unexpected request")
			})
			registry.Set(fp, failpointscope.NamespaceID.Matches("ns-1"))

			s.ErrorIs(faultinjection.NewFailpointInjector(registry)(tc.target), tc.want)
		})
	}
}

func (s *injectorSuite) TestQueueArgument() {
	const messageID int64 = 42
	errInjected := errors.New("injected")
	registry := failpoint.NewRegistry()
	key := faultinjection.FailpointKey(config.QueueName, "DeleteMessageFromDLQ")
	failpointtest.Inject(s.T(), registry, key).CallWith(func(id int64) error {
		if id == messageID {
			return errInjected
		}
		return errors.New("unexpected queue message ID")
	})

	ctrl := gomock.NewController(s.T())
	baseFactory := mock.NewMockDataStoreFactory(ctrl)
	baseFactory.EXPECT().NewQueue(persistence.NamespaceReplicationQueueType).Return(mock.NewMockQueue(ctrl), nil)
	factory := faultinjection.NewFaultInjectionDatastoreFactory(nil, baseFactory, faultinjection.NewFailpointInjector(registry))
	queue, err := factory.NewQueue(persistence.NamespaceReplicationQueueType)
	s.NoError(err)
	s.ErrorIs(queue.DeleteMessageFromDLQ(s.Context(), messageID), errInjected)
}

func (s *injectorSuite) TestUnknownTargetIsIgnored() {
	registry := failpoint.NewRegistry()
	injector := faultinjection.NewFailpointInjector(registry)
	key := faultinjection.FailpointKey(config.ExecutionStoreName, "GetWorkflowExecution")
	failpointtest.Inject(s.T(), registry, key, failpointtest.MayNotFire()).Return(errors.New("injected"))

	unknown := getTarget("ns-1")
	unknown.Method = "NoSuchMethod"
	s.NoError(injector(unknown), "a server must not fail on a method that has no key")
}

func (s *injectorSuite) TestUnknownKeyPanics() {
	for _, tc := range []struct {
		name   string
		store  config.DataStoreName
		method string
	}{
		{name: "unknown store", store: "NoSuchStore", method: "GetWorkflowExecution"},
		{name: "unknown method", store: config.ExecutionStoreName, method: "NoSuchMethod"},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			s.Panics(func() { faultinjection.FailpointKey(tc.store, tc.method) })
		})
	}
}

func (s *injectorSuite) TestAfterExecutionNil() {
	s.NoError(faultinjection.AfterExecution(nil))
}

func (s *injectorSuite) TestFailpointExecution() {
	timeout := &persistence.TimeoutError{Msg: "injected timeout"}
	afterExecution := faultinjection.AfterExecution(timeout)
	storeErr := errors.New("store failed")
	for _, tc := range []struct {
		name       string
		injected   error
		storeCalls int
		storeErr   error
		wantErr    error
	}{
		{name: "after execution", injected: afterExecution, storeCalls: 1, wantErr: timeout},
		{name: "store error wins", injected: afterExecution, storeCalls: 1, storeErr: storeErr, wantErr: storeErr},
		{name: "before execution", injected: timeout, wantErr: timeout},
		{name: "wrapped marker", injected: fmt.Errorf("injected fault: %w", afterExecution), storeCalls: 1, wantErr: timeout},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			registry := failpoint.NewRegistry()
			key := faultinjection.FailpointKey(config.ExecutionStoreName, "GetWorkflowExecution")
			failpointtest.Inject(s.T(), registry, key).Return(tc.injected)

			store := s.newExecutionStore(registry, tc.storeCalls, tc.storeErr)
			_, err := store.GetWorkflowExecution(s.Context(), &persistence.GetWorkflowExecutionRequest{})
			s.Same(tc.wantErr, err)
		})
	}
}

func (s *injectorSuite) TestRuleErrors() {
	for _, tc := range []struct {
		name       string
		storeCalls int
	}{
		{name: "Timeout", storeCalls: 0},
		{name: "ExecuteAndTimeout", storeCalls: 1},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			key := faultinjection.FailpointKey(config.ExecutionStoreName, "GetWorkflowExecution")
			spec := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{
				Key:                   key.Name(),
				ActivationProbability: new(1.0),
				Errors:                map[string]*float64{tc.name: new(1.0)},
			}}}
			catalog := faultinjection.RuleErrors()
			s.NotSame(catalog[tc.name], faultinjection.RuleErrors()[tc.name])
			set, err := spec.Resolve(nil, 0, catalog)
			s.NoError(err)
			registry := failpoint.NewRegistry()
			s.NoError(registry.SetRules(set))

			store := s.newExecutionStore(registry, tc.storeCalls, nil)
			_, err = store.GetWorkflowExecution(s.Context(), &persistence.GetWorkflowExecutionRequest{})
			var timeout *persistence.TimeoutError
			s.ErrorAs(err, &timeout)
			s.Equal(&persistence.TimeoutError{Msg: "fault injection error injected by a failpoint rule: persistence.TimeoutError"}, timeout)
		})
	}
}

func (s *injectorSuite) newExecutionStore(registry *failpoint.Registry, storeCalls int, storeErr error) persistence.ExecutionStore {
	ctrl := gomock.NewController(s.T())
	baseFactory := mock.NewMockDataStoreFactory(ctrl)
	baseStore := mock.NewMockExecutionStore(ctrl)
	baseFactory.EXPECT().NewExecutionStore().Return(baseStore, nil)
	baseStore.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, storeErr).Times(storeCalls)
	factory := faultinjection.NewFaultInjectionDatastoreFactory(nil, baseFactory, faultinjection.NewFailpointInjector(registry))
	store, err := factory.NewExecutionStore()
	s.NoError(err)
	return store
}
