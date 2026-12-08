package faultinjection_test

import (
	"context"
	"errors"
	"reflect"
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

// errorRules returns rules that fail every execution of the keys that match key, in scope, with err.
func errorRules(key string, scope failpoint.Matcher, err error) failpoint.RuleSet {
	return failpoint.RuleSet{Rules: []failpoint.Rule{{
		Key:                   failpoint.KeyPattern(key),
		Scope:                 scope,
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{{Errors: []error{err}}},
	}}}
}

// newFactory returns a fault injection factory over a mock data store factory, and the mock and its
// controller for the expectations of the test.
func (s *injectorSuite) newFactory(registry *failpoint.Registry) (*faultinjection.FaultInjectionDataStoreFactory, *mock.MockDataStoreFactory, *gomock.Controller) {
	ctrl := gomock.NewController(s.T())
	baseFactory := mock.NewMockDataStoreFactory(ctrl)
	return faultinjection.NewFaultInjectionDatastoreFactory(nil, baseFactory, registry), baseFactory, ctrl
}

// executionStore returns the execution store of a fault injection factory over a mock store.
func (s *injectorSuite) executionStore(registry *failpoint.Registry) (persistence.ExecutionStore, *mock.MockExecutionStore) {
	factory, baseFactory, ctrl := s.newFactory(registry)
	baseStore := mock.NewMockExecutionStore(ctrl)
	baseFactory.EXPECT().NewExecutionStore().Return(baseStore, nil)
	store, err := factory.NewExecutionStore()
	s.NoError(err)
	return store, baseStore
}

func (s *injectorSuite) TestWithoutFailpoints() {
	request := &persistence.GetWorkflowExecutionRequest{NamespaceID: "ns-1"}
	want := &persistence.InternalGetWorkflowExecutionResponse{}
	for _, tc := range []struct {
		name     string
		registry *failpoint.Registry
	}{
		{name: "nil registry"},
		{name: "unconfigured registry", registry: failpoint.NewRegistry()},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			store, baseStore := s.executionStore(tc.registry)
			baseStore.EXPECT().GetWorkflowExecution(gomock.Any(), request).Return(want, nil)
			got, err := store.GetWorkflowExecution(s.Context(), request)
			s.NoError(err)
			s.Same(want, got)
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

func (s *injectorSuite) TestRequestShardScope() {
	request := &persistence.InternalReadHistoryBranchRequest{ShardID: 7}
	errInjected := errors.New("injected")
	key := faultinjection.FailpointWrapper(config.ExecutionStoreName, "ReadHistoryBranch").Before()
	rules := errorRules(key.Name(), failpointscope.ShardID.Matches("7"), errInjected)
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

func (s *injectorSuite) TestDeclaredKeysMatchStoreInterfaces() {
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
		s.Run(string(store.name), func(s *injectorSuite) {
			var want []string
			for method := range store.typ.Methods() {
				if method.Type.NumIn() > 0 && method.Type.In(0) == reflect.TypeFor[context.Context]() {
					want = append(want, method.Name)
				}
			}
			s.ElementsMatch(want, store.methods)
			for _, method := range want {
				wrapper := faultinjection.FailpointWrapper(store.name, method)
				s.Equal("persistence."+string(store.name)+"."+method+".before", wrapper.Before().Name())
				s.Equal("persistence."+string(store.name)+"."+method+".after", wrapper.After().Name())
			}
		})
	}
}

func (s *injectorSuite) TestContextOnlyMethod() {
	registry := failpoint.NewRegistry()
	errInjected := errors.New("injected")
	s.NoError(registry.SetRules(errorRules("persistence.MetadataStore.GetMetadata.before", failpoint.AnyScope, errInjected)))
	factory, baseFactory, ctrl := s.newFactory(registry)
	baseFactory.EXPECT().NewMetadataStore().Return(mock.NewMockMetadataStore(ctrl), nil)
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

	factory, baseFactory, ctrl := s.newFactory(registry)
	baseQueue := mock.NewMockQueue(ctrl)
	baseFactory.EXPECT().NewQueue(persistence.NamespaceReplicationQueueType).Return(baseQueue, nil)
	baseQueue.EXPECT().ReadMessagesFromDLQ(gomock.Any(), int64(0), int64(100), 1, nil).Return(messages, token, nil)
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
			s.NoError(registry.SetRules(errorRules(tc.key.Name(), failpoint.AnyScope, faultinjection.ErrRuleShardOwnershipLost)))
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

	factory, baseFactory, ctrl := s.newFactory(registry)
	baseFactory.EXPECT().NewQueue(persistence.NamespaceReplicationQueueType).Return(mock.NewMockQueue(ctrl), nil)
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
