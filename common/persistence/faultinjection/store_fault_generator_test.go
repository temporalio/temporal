package faultinjection

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/mock"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
	"go.uber.org/mock/gomock"
)

func TestFaultInjection_DataStoreFactory_CreateErr(t *testing.T) {
	// Tests that we propagate errors from the base data store factory when creating a QueueV2

	t.Parallel()

	ctrl := gomock.NewController(t)
	dataStoreFactory := mock.NewMockDataStoreFactory(ctrl)

	errCreate := errors.New("error creating QueueV2")
	dataStoreFactory.EXPECT().NewQueueV2().Return(nil, errCreate)

	factory := NewFaultInjectionDatastoreFactory(&config.FaultInjection{}, dataStoreFactory, nil)

	_, err := factory.NewQueueV2()
	assert.ErrorIs(t, err, errCreate)
}

func TestFaultInjection_Inject(t *testing.T) {
	t.Parallel()

	verifyError := func(t *testing.T, expectErr bool, err error) {
		t.Helper()
		if expectErr {
			assert.Error(t, err)
			assert.Contains(t, err.Error(), "fault injection error")
			if _, ok := errors.AsType[*serviceerror.ResourceExhausted](err); !ok {
				var timeoutErr *persistence.TimeoutError
				assert.ErrorAs(t, err, &timeoutErr)
			}
		} else {
			assert.NoError(t, err)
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
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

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

			ctrl := gomock.NewController(t)
			baseFactory := mock.NewMockDataStoreFactory(ctrl)
			factory := NewFaultInjectionDatastoreFactory(faultInjectionConfig, baseFactory, nil)
			baseQueue := mock.NewMockQueueV2(ctrl)
			baseFactory.EXPECT().NewQueueV2().Return(baseQueue, nil)

			q, err := factory.NewQueueV2()
			require.NoError(t, err)

			baseQueueTimes := 0
			if !tc.expectErr {
				baseQueueTimes = 1
			}

			baseQueue.EXPECT().EnqueueMessage(gomock.Any(), gomock.Any()).Return(nil, nil).Times(baseQueueTimes)
			_, err = q.EnqueueMessage(context.Background(), nil)
			verifyError(t, tc.expectErr, err)

			baseQueue.EXPECT().ReadMessages(gomock.Any(), gomock.Any()).Return(nil, nil).Times(baseQueueTimes)
			_, err = q.ReadMessages(context.Background(), nil)
			verifyError(t, tc.expectErr, err)

			baseQueue.EXPECT().CreateQueue(gomock.Any(), gomock.Any()).Return(nil, nil).Times(baseQueueTimes)
			_, err = q.CreateQueue(context.Background(), nil)
			verifyError(t, tc.expectErr, err)

			baseQueue.EXPECT().RangeDeleteMessages(gomock.Any(), gomock.Any()).Return(nil, nil).Times(baseQueueTimes)
			_, err = q.RangeDeleteMessages(context.Background(), nil)
			verifyError(t, tc.expectErr, err)

			// List queues is not configured for FI.
			baseQueue.EXPECT().ListQueues(gomock.Any(), gomock.Any()).Return(nil, nil)
			_, err = q.ListQueues(context.Background(), nil)
			verifyError(t, false, err)

			q2, err := factory.NewQueueV2()
			require.NoError(t, err)
			assert.Equal(t, q, q2, "NewQueueV2 should cache previous result")
		})
	}
}

func TestFaultInjection_StoreNotConfigured(t *testing.T) {
	t.Parallel()

	faultInjectionConfig := &config.FaultInjection{
		Targets: config.FaultInjectionTargets{
			DataStores: map[config.DataStoreName]config.FaultInjectionDataStoreConfig{
				config.QueueV2Name: {},
			},
		},
	}

	ctrl := gomock.NewController(t)
	baseFactory := mock.NewMockDataStoreFactory(ctrl)
	factory := NewFaultInjectionDatastoreFactory(faultInjectionConfig, baseFactory, nil)
	baseQueue := mock.NewMockQueueV2(ctrl)
	baseFactory.EXPECT().NewQueueV2().Return(baseQueue, nil)

	baseExecutionStore := mock.NewMockExecutionStore(ctrl)
	baseFactory.EXPECT().NewExecutionStore().Return(baseExecutionStore, nil)

	q, err := factory.NewQueueV2()
	require.NoError(t, err, "store with empty configuration shouldn't use fault injection")

	baseQueue.EXPECT().EnqueueMessage(gomock.Any(), gomock.Any()).Return(&persistence.InternalEnqueueMessageResponse{}, nil)
	resp1, err := q.EnqueueMessage(context.Background(), nil)
	require.NoError(t, err)
	require.NotNil(t, resp1)

	e, err := factory.NewExecutionStore()
	require.NoError(t, err, "store with missing configuration shouldn't use fault injection")
	baseExecutionStore.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.InternalCreateWorkflowExecutionResponse{}, nil)
	resp2, err := e.CreateWorkflowExecution(context.Background(), nil)
	require.NoError(t, err)
	require.NotNil(t, resp2)
}

type storeFaultInjectorSuite struct {
	parallelsuite.Suite[*storeFaultInjectorSuite]
}

func TestStoreFaultInjectorSuite(t *testing.T) {
	parallelsuite.Run(t, &storeFaultInjectorSuite{})
}

func (s *storeFaultInjectorSuite) TestConfiguredExecuteAndTimeout() {
	injector := configuredFaultInjector(&config.FaultInjectionDataStoreConfig{
		Methods: map[string]config.FaultInjectionMethodConfig{
			"GetWorkflowExecution": {Errors: map[string]float64{"ExecuteAndTimeout": 1}},
		},
	})
	f := injector(s.Context(), config.FaultInjectionTarget{Method: "GetWorkflowExecution"})
	called := false
	_, err := f.inject(func() error {
		called = true
		return nil
	}, func() any { return nil })
	s.True(called)
	s.Equal(&persistence.TimeoutError{Msg: "fault injection error at GetWorkflowExecution with 1.00 rate: persistence.TimeoutError"}, err)
}

func (s *storeFaultInjectorSuite) TestRuntimeInjectorPrecedence() {
	request := &persistence.GetWorkflowExecutionRequest{NamespaceID: "ns"}
	var calls []string
	record := func(name string, err error) config.FaultInjector {
		return func(target config.FaultInjectionTarget) error {
			s.Equal(config.FaultInjectionTarget{Store: config.ExecutionStoreName, Method: "GetWorkflowExecution", Request: request}, target)
			calls = append(calls, name)
			return err
		}
	}
	errExtra := errors.New("extra")

	ctrl := gomock.NewController(s.T())
	baseFactory := mock.NewMockDataStoreFactory(ctrl)
	baseStore := mock.NewMockExecutionStore(ctrl)
	baseFactory.EXPECT().NewExecutionStore().Return(baseStore, nil)

	factory := NewFaultInjectionDatastoreFactory(
		&config.FaultInjection{Injector: record("config", nil)}, //nolint:staticcheck // Tests the deprecated config injector.
		baseFactory,
		nil,
		record("first", nil),
		nil,
		record("second", errExtra),
		record("third", nil),
	)
	store, err := factory.NewExecutionStore()
	s.NoError(err)

	_, err = store.GetWorkflowExecution(s.Context(), request)
	s.ErrorIs(err, errExtra)
	s.Equal([]string{"config", "first", "second"}, calls)
}

func (s *storeFaultInjectorSuite) TestFailpointsAndOtherInjectionAreExclusive() {
	for _, tc := range []struct {
		name string
		cfg  *config.FaultInjection
	}{
		{name: "config", cfg: &config.FaultInjection{Targets: config.FaultInjectionTargets{
			DataStores: map[config.DataStoreName]config.FaultInjectionDataStoreConfig{
				config.ExecutionStoreName: {Methods: map[string]config.FaultInjectionMethodConfig{
					"GetWorkflowExecution": {Errors: map[string]float64{"Timeout": 1}},
				}},
			},
		}}},
		{name: "injector", cfg: &config.FaultInjection{Injector: func(config.FaultInjectionTarget) error { return nil }}}, //nolint:staticcheck // Tests the deprecated config injector.
	} {
		s.Run(tc.name, func(s *storeFaultInjectorSuite) {
			ctrl := gomock.NewController(s.T())
			baseFactory := mock.NewMockDataStoreFactory(ctrl)
			baseFactory.EXPECT().NewExecutionStore().Return(mock.NewMockExecutionStore(ctrl), nil)
			registry := failpoint.NewRegistry()
			failpointtest.Inject(s.T(), registry, FailpointWrapper(config.ExecutionStoreName, "GetWorkflowExecution").Before(), failpointtest.MayNotFire()).Return(errors.New("injected"))
			store, err := NewFaultInjectionDatastoreFactory(tc.cfg, baseFactory, registry).NewExecutionStore()
			s.NoError(err)

			s.Panics(func() {
				_, _ = store.GetWorkflowExecution(s.Context(), &persistence.GetWorkflowExecutionRequest{})
			})
		})
	}
}
