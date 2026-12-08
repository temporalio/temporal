package faultinjection_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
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

func (s *injectorSuite) TestWrapper() {
	wrapper := faultinjection.FailpointWrapper(config.ExecutionStoreName, "GetWorkflowExecution")
	s.Equal("persistence.ExecutionStore.GetWorkflowExecution", wrapper.Name())
	s.Equal("persistence.ExecutionStore.GetWorkflowExecution.before", wrapper.Before().Name())
	s.Equal("persistence.ExecutionStore.GetWorkflowExecution.after", wrapper.After().Name())
	s.Equal("Before the GetWorkflowExecution method of the ExecutionStore persistence store runs.", wrapper.Before().Description())
	s.Equal("After the GetWorkflowExecution method of the ExecutionStore persistence store returned.", wrapper.After().Description())
}

// executionStore returns the execution store of a fault injection factory over a mock store.
func (s *injectorSuite) executionStore(registry *failpoint.Registry) (persistence.ExecutionStore, *mock.MockExecutionStore) {
	ctrl := gomock.NewController(s.T())
	baseFactory := mock.NewMockDataStoreFactory(ctrl)
	baseStore := mock.NewMockExecutionStore(ctrl)
	baseFactory.EXPECT().NewExecutionStore().Return(baseStore, nil)
	factory := faultinjection.NewFaultInjectionDatastoreFactory(nil, baseFactory, registry)
	store, err := factory.NewExecutionStore()
	s.NoError(err)
	return store, baseStore
}

func (s *injectorSuite) TestWithoutFailpoints() {
	request := &persistence.GetWorkflowExecutionRequest{NamespaceID: "ns-1"}
	want := &persistence.InternalGetWorkflowExecutionResponse{}
	wrapper := faultinjection.FailpointWrapper(config.ExecutionStoreName, "GetWorkflowExecution")
	for _, tc := range []struct {
		name                string
		registry            *failpoint.Registry
		configuredUntilCall bool
	}{
		{name: "nil registry"},
		{name: "unconfigured registry", registry: failpoint.NewRegistry()},
		{
			name:                "registry cleared during call",
			registry:            failpoint.NewRegistry(),
			configuredUntilCall: true,
		},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			store, baseStore := s.executionStore(tc.registry)
			call := baseStore.EXPECT().GetWorkflowExecution(gomock.Any(), request).Return(want, nil)
			if tc.configuredUntilCall {
				remove := tc.registry.Set(failpoint.New(wrapper.After()), failpoint.AnyScope)
				call.Do(func(context.Context, *persistence.GetWorkflowExecutionRequest) { remove() })
			}
			got, err := store.GetWorkflowExecution(s.Context(), request)
			s.NoError(err)
			s.Same(want, got)
			if tc.registry != nil {
				s.False(slices.ContainsFunc(tc.registry.NeverExecuted(), func(key failpoint.KeyInfo) bool {
					return key.Fault == wrapper.Before() || key.Fault == wrapper.After()
				}))
			}
		})
	}
}

func (s *injectorSuite) TestBefore() {
	errInjected := errors.New("injected")
	wrapper := faultinjection.FailpointWrapper(config.ExecutionStoreName, "GetWorkflowExecution")
	matching := &persistence.GetWorkflowExecutionRequest{NamespaceID: "ns-1"}
	for _, tc := range []struct {
		name    string
		request *persistence.GetWorkflowExecutionRequest
		skipped bool
	}{
		{name: "matching namespace", request: matching, skipped: true},
		{name: "different namespace", request: &persistence.GetWorkflowExecutionRequest{NamespaceID: "ns-2"}},
		{name: "empty namespace", request: &persistence.GetWorkflowExecutionRequest{}},
		{name: "nil request", request: nil},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			registry := failpoint.NewRegistry()
			fp := failpoint.New(wrapper.Before())
			fp.CallWith(func(_ context.Context, request *persistence.GetWorkflowExecutionRequest) error {
				if request == matching {
					return errInjected
				}
				return errors.New("unexpected request")
			})
			registry.Set(fp, failpointscope.NamespaceID.Matches("ns-1"))

			store, baseStore := s.executionStore(registry)
			if !tc.skipped {
				baseStore.EXPECT().GetWorkflowExecution(gomock.Any(), tc.request).Return(nil, nil)
			}
			_, err := store.GetWorkflowExecution(s.Context(), tc.request)
			if tc.skipped {
				s.ErrorIs(err, errInjected)
			} else {
				s.NoError(err)
			}
		})
	}
}

func (s *injectorSuite) TestAppendHistoryNodesAmbientNamespace() {
	key := faultinjection.FailpointWrapper(config.ExecutionStoreName, "AppendHistoryNodes").Before()
	errInjected := errors.New("injected")
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{{
		Key:                   failpoint.KeyPattern(key.Name()),
		Scope:                 failpointscope.NamespaceID.Matches("ns-1"),
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{{Errors: []error{errInjected}}},
	}}}))
	request := &persistence.InternalAppendHistoryNodesRequest{ShardID: 7}
	store, baseStore := s.executionStore(registry)
	s.ErrorIs(store.AppendHistoryNodes(failpoint.WithScope(s.Context(), failpointscope.NamespaceID.Is("ns-1")), request), errInjected)

	baseStore.EXPECT().AppendHistoryNodes(gomock.Any(), request).Return(nil)
	s.NoError(store.AppendHistoryNodes(failpoint.WithScope(s.Context(), failpointscope.NamespaceID.Is("ns-2")), request))
}

func (s *injectorSuite) TestRequestShardScope() {
	request := &persistence.InternalReadHistoryBranchRequest{ShardID: 7}
	errInjected := faultinjection.ErrRuleUnavailable
	key := faultinjection.FailpointWrapper(config.ExecutionStoreName, "ReadHistoryBranch").Before()
	rules, err := (failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{
		Key:                   key.Name(),
		Scope:                 map[string]string{"shardID": "7"},
		ActivationProbability: new(1.0),
		FireProbability:       new(1.0),
		Faults:                []failpoint.FaultSpec{{Error: failpoint.ErrorNames{"persistence.Unavailable"}}},
	}}}).Resolve(failpointscope.RuleDimensions, 0)
	s.NoError(err)
	for _, tc := range []struct {
		name    string
		request *persistence.InternalReadHistoryBranchRequest
		ambient failpoint.Scope
		want    error
	}{
		{
			name:    "request shard matches",
			request: request,
			want:    errInjected,
		},
		{
			name:    "request shard overrides ambient shard",
			request: request,
			ambient: failpoint.Scope{failpointscope.ShardID.Is("8")},
			want:    errInjected,
		},
		{
			name:    "another shard",
			request: &persistence.InternalReadHistoryBranchRequest{ShardID: 8},
			ambient: failpoint.Scope{failpointscope.ShardID.Is("7")},
		},
		{
			name:    "unknown shard",
			request: &persistence.InternalReadHistoryBranchRequest{},
		},
		{
			name:    "unknown request shard falls back to ambient",
			request: &persistence.InternalReadHistoryBranchRequest{},
			ambient: failpoint.Scope{failpointscope.ShardID.Is("7")},
			want:    errInjected,
		},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			registry := failpoint.NewRegistry()
			s.NoError(registry.SetRules(rules))
			store, baseStore := s.executionStore(registry)
			if tc.want == nil {
				baseStore.EXPECT().ReadHistoryBranch(gomock.Any(), tc.request).Return(nil, nil)
			}
			_, err := store.ReadHistoryBranch(failpoint.WithScope(s.Context(), tc.ambient...), tc.request)
			s.ErrorIs(err, tc.want)
		})
	}
}

func (s *injectorSuite) TestAfter() {
	errInjected := errors.New("injected")
	errStore := errors.New("store failed")
	wrapper := faultinjection.FailpointWrapper(config.ExecutionStoreName, "GetWorkflowExecution")
	request := &persistence.GetWorkflowExecutionRequest{NamespaceID: "ns-1"}
	response := &persistence.InternalGetWorkflowExecutionResponse{DBRecordVersion: 42}
	for _, tc := range []struct {
		name     string
		storeErr error
		injected error
		wantErr  error
		wantResp *persistence.InternalGetWorkflowExecutionResponse
	}{
		{name: "replaces the result", injected: errInjected, wantErr: errInjected},
		{name: "keeps success", wantResp: response},
		{name: "keeps the error of the store when nothing is injected", storeErr: errStore, wantErr: errStore, wantResp: response},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			registry := failpoint.NewRegistry()
			var got failpoint.Result[any]
			var gotCtx context.Context
			ctx := s.Context()
			failpointtest.Inject(s.T(), registry, wrapper.After()).CallWith(func(hookCtx context.Context, result failpoint.Result[any]) error {
				gotCtx, got = hookCtx, result
				return tc.injected
			})

			store, baseStore := s.executionStore(registry)
			baseStore.EXPECT().GetWorkflowExecution(ctx, request).Return(response, tc.storeErr)
			resp, err := store.GetWorkflowExecution(ctx, request)
			s.Equal(failpoint.Result[any]{Request: request, Response: response, Err: tc.storeErr}, got)
			s.ErrorIs(err, tc.wantErr)
			s.Equal(tc.wantResp, resp)
			s.Equal(ctx, gotCtx)
		})
	}
}

func (s *injectorSuite) TestHookCancellation() {
	wrapper := faultinjection.FailpointWrapper(config.ShardStoreName, "UpdateShard")
	for _, key := range []failpoint.FaultKey{wrapper.Before(), wrapper.After()} {
		s.Run(key.Name(), func(s *injectorSuite) {
			registry := failpoint.NewRegistry()
			fp := failpointtest.Inject(s.T(), registry, key)
			waitBlocked := fp.Block()
			defer fp.Disable()

			ctrl := gomock.NewController(s.T())
			baseFactory := mock.NewMockDataStoreFactory(ctrl)
			baseStore := mock.NewMockShardStore(ctrl)
			baseFactory.EXPECT().NewShardStore().Return(baseStore, nil)
			factory := faultinjection.NewFaultInjectionDatastoreFactory(nil, baseFactory, registry)
			store, err := factory.NewShardStore()
			s.NoError(err)

			ctx, cancel := context.WithCancel(s.Context())
			defer cancel()
			request := &persistence.InternalUpdateShardRequest{}
			var storeCalled atomic.Bool
			baseStore.EXPECT().UpdateShard(ctx, request).DoAndReturn(func(context.Context, *persistence.InternalUpdateShardRequest) error {
				storeCalled.Store(true)
				return nil
			}).MaxTimes(1)
			result := make(chan error, 1)
			go func() { result <- store.UpdateShard(ctx, request) }()
			s.NoError(waitBlocked(s.Context()))
			cancel()
			select {
			case err := <-result:
				s.ErrorIs(err, context.Canceled)
				s.Equal(key == wrapper.After(), storeCalled.Load())
			case <-time.After(time.Second):
				fp.Disable()
				<-result
				s.FailNow("UpdateShard is still blocked after cancellation")
			}
		})
	}
}

func TestDeclaredKeysMatchStoreInterfaces(t *testing.T) {
	t.Parallel()
	for _, store := range []struct {
		name    config.DataStoreName
		typ     reflect.Type
		methods []string
	}{
		{config.ShardStoreName, reflect.TypeFor[persistence.ShardStore](), faultinjection.ShardStoreMethods},
		{config.TaskStoreName, reflect.TypeFor[persistence.TaskStore](), faultinjection.TaskStoreMethods},
		{config.MetadataStoreName, reflect.TypeFor[persistence.MetadataStore](), faultinjection.MetadataStoreMethods},
		{config.ExecutionStoreName, reflect.TypeFor[persistence.ExecutionStore](), faultinjection.ExecutionStoreMethods},
		{config.QueueName, reflect.TypeFor[persistence.Queue](), faultinjection.QueueMethods},
		{config.QueueV2Name, reflect.TypeFor[persistence.QueueV2](), faultinjection.QueueV2Methods},
		{config.ClusterMDStoreName, reflect.TypeFor[persistence.ClusterMetadataStore](), faultinjection.ClusterMetadataStoreMethods},
		{config.NexusEndpointStoreName, reflect.TypeFor[persistence.NexusEndpointStore](), faultinjection.NexusEndpointStoreMethods},
	} {
		t.Run(string(store.name), func(t *testing.T) {
			t.Parallel()
			var want []string
			for i := range store.typ.NumMethod() {
				method := store.typ.Method(i)
				if method.Type.NumIn() > 0 && method.Type.In(0) == reflect.TypeFor[context.Context]() {
					want = append(want, method.Name)
				}
			}
			require.ElementsMatch(t, want, store.methods)
			for _, method := range want {
				wrapper := faultinjection.FailpointWrapper(store.name, method)
				require.Equal(t, "persistence."+string(store.name)+"."+method+".before", wrapper.Before().Name())
				require.Equal(t, "persistence."+string(store.name)+"."+method+".after", wrapper.After().Name())
			}
		})
	}
}

func (s *injectorSuite) TestContextOnlyMethod() {
	registry := failpoint.NewRegistry()
	errInjected := errors.New("injected")
	s.NoError(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{{
		Key: "persistence.MetadataStore.GetMetadata.before", ActivationProbability: 1, FireProbability: 1,
		Faults: []failpoint.Fault{{Errors: []error{errInjected}}},
	}}}))
	ctrl := gomock.NewController(s.T())
	baseFactory := mock.NewMockDataStoreFactory(ctrl)
	baseFactory.EXPECT().NewMetadataStore().Return(mock.NewMockMetadataStore(ctrl), nil)
	factory := faultinjection.NewFaultInjectionDatastoreFactory(nil, baseFactory, registry)
	store, err := factory.NewMetadataStore()
	s.NoError(err)
	_, err = store.GetMetadata(s.Context())
	s.ErrorIs(err, errInjected)

	key := faultinjection.FailpointWrapper(config.MetadataStoreName, "GetMetadata").Before()
	failpointtest.Inject(s.T(), registry, key).CallWith(func(_ context.Context, request any) error {
		s.Nil(request)
		return errInjected
	})
	_, err = store.GetMetadata(s.Context())
	s.ErrorIs(err, errInjected)
}

func (s *injectorSuite) TestAfterMultipleResponses() {
	registry := failpoint.NewRegistry()
	key := faultinjection.FailpointWrapper(config.QueueName, "ReadMessagesFromDLQ").After()
	messages := []*persistence.QueueMessage{{ID: 42}}
	token := []byte("next page")
	errInjected := errors.New("injected")
	var got failpoint.Result[any]
	failpointtest.Inject(s.T(), registry, key).CallWith(func(_ context.Context, result failpoint.Result[any]) error {
		got = result
		return errInjected
	})

	ctrl := gomock.NewController(s.T())
	baseFactory := mock.NewMockDataStoreFactory(ctrl)
	baseQueue := mock.NewMockQueue(ctrl)
	baseFactory.EXPECT().NewQueue(persistence.NamespaceReplicationQueueType).Return(baseQueue, nil)
	baseQueue.EXPECT().ReadMessagesFromDLQ(gomock.Any(), int64(0), int64(100), 1, nil).Return(messages, token, nil)
	factory := faultinjection.NewFaultInjectionDatastoreFactory(nil, baseFactory, registry)
	queue, err := factory.NewQueue(persistence.NamespaceReplicationQueueType)
	s.NoError(err)

	gotMessages, gotToken, err := queue.ReadMessagesFromDLQ(s.Context(), 0, 100, 1, nil)
	s.Equal(failpoint.Result[any]{Request: int64(0), Response: []any{messages, token}}, got)
	s.ErrorIs(err, errInjected)
	s.Nil(gotMessages)
	s.Nil(gotToken)
}

func (s *injectorSuite) TestShardOwnershipLostRule() {
	wrapper := faultinjection.FailpointWrapper(config.ExecutionStoreName, "CreateWorkflowExecution")
	request := &persistence.InternalCreateWorkflowExecutionRequest{ShardID: 7}
	for _, tc := range []struct {
		name    string
		key     failpoint.FaultKey
		request *persistence.InternalCreateWorkflowExecutionRequest
		shardID int32
	}{
		{name: "before write", key: wrapper.Before(), request: request, shardID: 7},
		{name: "after write", key: wrapper.After(), request: request, shardID: 7},
		{name: "missing request", key: wrapper.Before()},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			registry := failpoint.NewRegistry()
			s.NoError(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{{
				Key:                   failpoint.KeyPattern(tc.key.Name()),
				ActivationProbability: 1,
				FireProbability:       1,
				Faults:                []failpoint.Fault{{Errors: []error{faultinjection.ErrRuleShardOwnershipLost}}},
			}}}))
			store, baseStore := s.executionStore(registry)
			if tc.key == wrapper.After() {
				baseStore.EXPECT().CreateWorkflowExecution(gomock.Any(), tc.request).Return(nil, nil)
			}
			_, err := store.CreateWorkflowExecution(s.Context(), tc.request)
			s.Equal(&persistence.ShardOwnershipLostError{
				ShardID: tc.shardID,
				Msg:     faultinjection.ErrRuleShardOwnershipLost.Error(),
			}, err)
			s.NotSame(faultinjection.ErrRuleShardOwnershipLost, err)
		})
	}
}

func (s *injectorSuite) TestQueueArgument() {
	const messageID int64 = 42
	errInjected := errors.New("injected")
	registry := failpoint.NewRegistry()
	wrapper := faultinjection.FailpointWrapper(config.QueueName, "DeleteMessageFromDLQ")
	failpointtest.Inject(s.T(), registry, wrapper.Before()).CallWith(func(_ context.Context, id int64) error {
		if id == messageID {
			return errInjected
		}
		return errors.New("unexpected queue message ID")
	})

	ctrl := gomock.NewController(s.T())
	baseFactory := mock.NewMockDataStoreFactory(ctrl)
	baseFactory.EXPECT().NewQueue(persistence.NamespaceReplicationQueueType).Return(mock.NewMockQueue(ctrl), nil)
	factory := faultinjection.NewFaultInjectionDatastoreFactory(nil, baseFactory, registry)
	queue, err := factory.NewQueue(persistence.NamespaceReplicationQueueType)
	s.NoError(err)
	s.ErrorIs(queue.DeleteMessageFromDLQ(s.Context(), messageID), errInjected)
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
			s.Panics(func() { faultinjection.FailpointWrapper(tc.store, tc.method) })
		})
	}
}

func (s *injectorSuite) TestRuleErrors() {
	s.ErrorAs(faultinjection.ErrRuleShardOwnershipLost, new(*persistence.ShardOwnershipLostError))
	s.ErrorAs(faultinjection.ErrRuleTimeout, new(*persistence.TimeoutError))
	s.ErrorAs(faultinjection.ErrRuleResourceExhausted, new(*serviceerror.ResourceExhausted))
	s.ErrorAs(faultinjection.ErrRuleUnavailable, new(*serviceerror.Unavailable))
}

func (s *injectorSuite) TestRuleErrorNames() {
	key := faultinjection.FailpointWrapper(config.ExecutionStoreName, "CreateWorkflowExecution").Before()
	for _, tc := range []struct {
		name string
		want error
	}{
		{"persistence.ResourceExhausted", faultinjection.ErrRuleResourceExhausted},
		{"persistence.ShardOwnershipLost", faultinjection.ErrRuleShardOwnershipLost},
		{"persistence.Timeout", faultinjection.ErrRuleTimeout},
		{"persistence.Unavailable", faultinjection.ErrRuleUnavailable},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			spec := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{
				Key:                   key.Name(),
				ActivationProbability: new(1.0),
				FireProbability:       new(1.0),
				Faults:                []failpoint.FaultSpec{{Error: failpoint.ErrorNames{tc.name}}},
			}}}
			set, err := spec.Resolve(nil, 0)
			s.NoError(err)
			s.Len(set.Rules, 1)
			s.Len(set.Rules[0].Faults, 1)
			errs := set.Rules[0].Faults[0].Errors
			s.Len(errs, 1)
			s.Same(tc.want, errs[0])
		})
	}
}
