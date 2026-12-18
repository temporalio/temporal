package faultinjection

import (
	"context"
	"errors"
	"testing"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/mock"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
	"go.uber.org/mock/gomock"
)

type storeFaultInjectorSuite struct {
	parallelsuite.Suite[*storeFaultInjectorSuite]
}

func TestStoreFaultInjectorSuite(t *testing.T) {
	parallelsuite.Run(t, &storeFaultInjectorSuite{})
}

// Tests that we propagate errors from the base data store factory when creating a QueueV2
func (s *storeFaultInjectorSuite) TestDataStoreFactoryCreateErr() {
	ctrl := gomock.NewController(s.T())
	dataStoreFactory := mock.NewMockDataStoreFactory(ctrl)

	errCreate := errors.New("error creating QueueV2")
	dataStoreFactory.EXPECT().NewQueueV2().Return(nil, errCreate)

	factory := NewFaultInjectionDatastoreFactory(&config.FaultInjection{}, dataStoreFactory, nil)

	_, err := factory.NewQueueV2()
	s.ErrorIs(err, errCreate)
}

func (s *storeFaultInjectorSuite) TestInject() {
	verifyError := func(s *storeFaultInjectorSuite, expectErr bool, err error) {
		s.T().Helper()
		if expectErr {
			s.Error(err)
			s.Contains(err.Error(), "fault injection error")
			if _, ok := errors.AsType[*serviceerror.ResourceExhausted](err); !ok {
				var timeoutErr *persistence.TimeoutError
				s.ErrorAs(err, &timeoutErr)
			}
		} else {
			s.NoError(err)
		}
	}

	for _, tc := range []struct {
		name         string
		methodConfig config.FaultInjectionMethodConfig
		expectErr    bool
	}{
		{
			name:         "No errors",
			methodConfig: config.FaultInjectionMethodConfig{},
			expectErr:    false,
		},
		{
			name: "All errors",
			methodConfig: config.FaultInjectionMethodConfig{
				Errors: map[string]float64{
					"ResourceExhausted": 0.3,
					"Timeout":           0.7,
				}},
			expectErr: true,
		},
	} {
		s.Run(tc.name, func(s *storeFaultInjectorSuite) {
			faultInjectionConfig := &config.FaultInjection{
				Targets: config.FaultInjectionTargets{
					DataStores: map[config.DataStoreName]config.FaultInjectionDataStoreConfig{
						config.QueueV2Name: {
							Methods: map[string]config.FaultInjectionMethodConfig{
								"EnqueueMessage":      tc.methodConfig,
								"ReadMessages":        tc.methodConfig,
								"CreateQueue":         tc.methodConfig,
								"RangeDeleteMessages": tc.methodConfig,
							},
						},
					},
				},
			}

			ctrl := gomock.NewController(s.T())
			baseFactory := mock.NewMockDataStoreFactory(ctrl)
			factory := NewFaultInjectionDatastoreFactory(faultInjectionConfig, baseFactory, nil)
			baseQueue := mock.NewMockQueueV2(ctrl)
			baseFactory.EXPECT().NewQueueV2().Return(baseQueue, nil)

			q, err := factory.NewQueueV2()
			s.NoError(err)

			baseQueueTimes := 0
			if !tc.expectErr {
				baseQueueTimes = 1
			}

			baseQueue.EXPECT().EnqueueMessage(gomock.Any(), gomock.Any()).Return(nil, nil).Times(baseQueueTimes)
			_, err = q.EnqueueMessage(context.Background(), nil)
			verifyError(s, tc.expectErr, err)

			baseQueue.EXPECT().ReadMessages(gomock.Any(), gomock.Any()).Return(nil, nil).Times(baseQueueTimes)
			_, err = q.ReadMessages(context.Background(), nil)
			verifyError(s, tc.expectErr, err)

			baseQueue.EXPECT().CreateQueue(gomock.Any(), gomock.Any()).Return(nil, nil).Times(baseQueueTimes)
			_, err = q.CreateQueue(context.Background(), nil)
			verifyError(s, tc.expectErr, err)

			baseQueue.EXPECT().RangeDeleteMessages(gomock.Any(), gomock.Any()).Return(nil, nil).Times(baseQueueTimes)
			_, err = q.RangeDeleteMessages(context.Background(), nil)
			verifyError(s, tc.expectErr, err)

			// List queues is not configured for FI.
			baseQueue.EXPECT().ListQueues(gomock.Any(), gomock.Any()).Return(nil, nil)
			_, err = q.ListQueues(context.Background(), nil)
			verifyError(s, false, err)

			q2, err := factory.NewQueueV2()
			s.NoError(err)
			s.Equal(q, q2, "NewQueueV2 should cache previous result")
		})
	}
}

func (s *storeFaultInjectorSuite) TestStoreNotConfigured() {
	faultInjectionConfig := &config.FaultInjection{
		Targets: config.FaultInjectionTargets{
			DataStores: map[config.DataStoreName]config.FaultInjectionDataStoreConfig{
				config.QueueV2Name: {},
			},
		},
	}

	ctrl := gomock.NewController(s.T())
	baseFactory := mock.NewMockDataStoreFactory(ctrl)
	factory := NewFaultInjectionDatastoreFactory(faultInjectionConfig, baseFactory, nil)
	baseQueue := mock.NewMockQueueV2(ctrl)
	baseFactory.EXPECT().NewQueueV2().Return(baseQueue, nil)

	baseExecutionStore := mock.NewMockExecutionStore(ctrl)
	baseFactory.EXPECT().NewExecutionStore().Return(baseExecutionStore, nil)

	q, err := factory.NewQueueV2()
	s.NoError(err, "store with empty configuration shouldn't use fault injection")

	baseQueue.EXPECT().EnqueueMessage(gomock.Any(), gomock.Any()).Return(&persistence.InternalEnqueueMessageResponse{}, nil)
	resp1, err := q.EnqueueMessage(context.Background(), nil)
	s.NoError(err)
	s.NotNil(resp1)

	e, err := factory.NewExecutionStore()
	s.NoError(err, "store with missing configuration shouldn't use fault injection")
	baseExecutionStore.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.InternalCreateWorkflowExecutionResponse{}, nil)
	resp2, err := e.CreateWorkflowExecution(context.Background(), nil)
	s.NoError(err)
	s.NotNil(resp2)
}

func (s *storeFaultInjectorSuite) TestFailpointsAndLegacyInjectionAreExclusive() {
	request := &persistence.GetWorkflowExecutionRequest{NamespaceID: "ns"}
	legacy := errors.New("legacy callback error")
	cfg := &config.FaultInjection{}
	//nolint:staticcheck // Tests the deprecated config injector.
	cfg.Injector = func(target config.FaultInjectionTarget) error {
		if target.Method != "GetWorkflowExecution" {
			return nil
		}
		return legacy
	}
	newStore := func(s *storeFaultInjectorSuite, registry *failpoint.Registry) persistence.ExecutionStore {
		ctrl := gomock.NewController(s.T())
		baseFactory := mock.NewMockDataStoreFactory(ctrl)
		baseFactory.EXPECT().NewExecutionStore().Return(mock.NewMockExecutionStore(ctrl), nil)
		store, err := NewFaultInjectionDatastoreFactory(cfg, baseFactory, registry).NewExecutionStore()
		s.NoError(err)
		return store
	}

	s.Run("a failpoint of the called method panics", func(s *storeFaultInjectorSuite) {
		registry := failpointtest.NewRegistry(s.T())
		failpointtest.Inject(s.T(), registry, FailpointWrapper(config.ExecutionStoreName, "GetWorkflowExecution").Before(), failpointtest.MayNotFire()).
			Return(errors.New("failpoint error"))

		s.Panics(func() { _, _ = newStore(s, registry).GetWorkflowExecution(s.Context(), request) })
	})

	s.Run("a failpoint of another method leaves the legacy injection", func(s *storeFaultInjectorSuite) {
		registry := failpointtest.NewRegistry(s.T())
		failpointtest.Inject(s.T(), registry, FailpointWrapper(config.ExecutionStoreName, "CreateWorkflowExecution").Before(), failpointtest.MayNotFire()).
			Return(errors.New("failpoint error"))

		_, err := newStore(s, registry).GetWorkflowExecution(s.Context(), request)
		s.ErrorIs(err, legacy)
	})
}

type scopeCountingRequest struct {
	scopeReads int
}

func (r *scopeCountingRequest) RequestScope() persistence.RequestScope {
	r.scopeReads++
	return persistence.RequestScope{}
}

func (s *storeFaultInjectorSuite) TestScopeExtractionRequiresKeyCandidate() {
	registry := failpointtest.NewRegistry(s.T())
	inject := failpointFaultInjector(registry, false)
	const store = config.ExecutionStoreName
	request := &scopeCountingRequest{}
	target := config.FaultInjectionTarget{Store: store, Method: "GetWorkflowExecution", Request: request}
	unrelated := failpoint.New(FailpointWrapper(store, "CreateWorkflowExecution").Before())
	registry.Set(unrelated, failpoint.AnyScope)

	s.Nil(inject(s.Context(), target))
	s.Zero(request.scopeReads)

	after := failpoint.New(FailpointWrapper(store, target.Method).After())
	injected := errors.New("after error")
	after.Return(injected)
	registry.Set(after, failpoint.AnyScope)

	fault := inject(s.Context(), target)
	s.NotNil(fault)
	s.ErrorIs(fault.after(nil, nil), injected)
	s.Equal(1, request.scopeReads)
}
