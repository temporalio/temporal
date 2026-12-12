package frontend

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	enumspb "go.temporal.io/api/enums/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	"go.temporal.io/api/operatorservice/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/mysql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/sqlite"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/esconfig"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/resourcetest"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/testing/mocksdk"
	"go.temporal.io/server/common/wideevents"
	"go.temporal.io/server/service/worker/deletenamespace"
	delnserrors "go.temporal.io/server/service/worker/deletenamespace/errors"
	"go.temporal.io/testx/await"
	"go.temporal.io/testx/testcontext"
	"go.uber.org/mock/gomock"
	expmaps "golang.org/x/exp/maps"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
)

var (
	testNamespace = "test-namespace"
	testIndexName = "test-index-name"
)

type (
	operatorHandlerSuite struct {
		suite.Suite

		controller   *gomock.Controller
		mockResource *resourcetest.Test

		currentClusterName string

		handler *OperatorHandlerImpl
	}
)

func TestOperatorHandlerSuite(t *testing.T) {
	s := new(operatorHandlerSuite)
	suite.Run(t, s)
}

func (s *operatorHandlerSuite) SetupTest() {
	s.controller = gomock.NewController(s.T())
	s.mockResource = resourcetest.NewTest(s.controller, primitives.FrontendService)
	s.currentClusterName = "current-cluster"
	s.mockResource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(s.currentClusterName).AnyTimes()

	endpointClient := newNexusEndpointClient(
		newNexusEndpointClientConfig(dynamicconfig.NewNoopCollection()),
		s.mockResource.NamespaceCache,
		s.mockResource.MatchingClient,
		s.mockResource.NexusEndpointManager,
		s.mockResource.Logger,
	)

	args := NewOperatorHandlerImplArgs{
		&Config{
			NumHistoryShards: 4,
			EnableElasticsearchNamespaceSearchAttributeAliases: dynamicconfig.GetBoolPropertyFn(false),
		},
		s.mockResource.Logger,
		nil,
		s.mockResource.GetSDKClientFactory(),
		s.mockResource.GetMetricsHandler(),
		s.mockResource.GetVisibilityManager(),
		s.mockResource.GetSearchAttributesManager(),
		health.NewServer(),
		s.mockResource.GetHistoryClient(),
		s.mockResource.GetClusterMetadataManager(),
		s.mockResource.GetClusterMetadata(),
		s.mockResource.GetClientFactory(),
		s.mockResource.NamespaceCache,
		endpointClient,
		newNamespaceHandler(
			s.mockResource.Logger,
			wideevents.NoopLogger(),
			s.mockResource.MetadataMgr,
			s.mockResource.NamespaceCache,
			s.mockResource.GetClusterMetadata(),
			nil,
			nil,
			nil,
			nil,
			nil,
			clock.NewRealTimeSource(),
			NewConfig(dynamicconfig.NewNoopCollection(), 4),
			nil,
			metrics.NoopMetricsHandler,
			namespace.NewDefaultReplicationResolverFactory(),
		),
		s.mockResource.ClientBean,
		// Authorization is not configured by default: every call is allowed.
		s.newAuthInterceptor(authorization.NewNoopAuthorizer()),
	}
	s.handler = NewOperatorHandlerImpl(args)
	s.handler.Start()
}

func (s *operatorHandlerSuite) TearDownTest() {
	s.controller.Finish()
	s.handler.Stop()
}

func (s *operatorHandlerSuite) Run(name string, subtest func()) bool {
	oldController := s.controller
	oldMockResource := s.mockResource
	oldHandler := s.handler

	return s.Suite.Run(name, func() {
		s.SetupTest()
		defer func() {
			s.TearDownTest()
			s.controller = oldController
			s.mockResource = oldMockResource
			s.handler = oldHandler
		}()

		subtest()
	})
}

func (s *operatorHandlerSuite) Test_AddSearchAttributes() {
	ctx := context.Background()
	testCases := []struct {
		name                      string
		request                   *operatorservice.AddSearchAttributesRequest
		storeNames                []string
		indexName                 string
		getSearchAttributesCalled bool
		getSearchAttributesErr    error
		addInternalSuccess        bool
		expectedErrMsg            string
	}{
		{
			name:           "fail: request is nil",
			request:        nil,
			expectedErrMsg: errRequestNotSet.Error(),
		},
		{
			name:           "fail: search attributes not set in request",
			request:        &operatorservice.AddSearchAttributesRequest{},
			expectedErrMsg: errSearchAttributesNotSet.Error(),
		},
		{
			name: "fail: cannot add reserved name search attribute",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"WorkflowId": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
			},
			expectedErrMsg: fmt.Sprintf(errSearchAttributeIsReservedMessage, "WorkflowId"),
		},
		{
			name: "fail: unknown search attribute type",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.IndexedValueType(-1),
				},
			},
			expectedErrMsg: fmt.Sprintf(errUnknownSearchAttributeTypeMessage, -1),
		},
		{
			name: "fail: cannot get existing search attributes",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
			},
			storeNames:                []string{esconfig.PersistenceName},
			getSearchAttributesCalled: true,
			getSearchAttributesErr:    errors.New("mock error get search attributes"),
			expectedErrMsg:            "mock error get search attributes",
		},
		{
			name: "success",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
			},
			storeNames:                []string{esconfig.PersistenceName},
			indexName:                 testIndexName,
			getSearchAttributesCalled: true,
			addInternalSuccess:        true,
			expectedErrMsg:            "",
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return(tc.storeNames).AnyTimes()
			s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(tc.indexName).AnyTimes()

			saTypeMap := searchattribute.TestNameTypeMap()
			if len(tc.storeNames) > 0 && tc.storeNames[0] == esconfig.PersistenceName {
				saTypeMap = searchattribute.TestEsNameTypeMap()
			}

			if tc.getSearchAttributesCalled {
				s.mockResource.SearchAttributesManager.EXPECT().
					GetSearchAttributes(tc.indexName, true).
					Return(saTypeMap, tc.getSearchAttributesErr)
			}

			if tc.addInternalSuccess {
				s.mockResource.VisibilityManager.EXPECT().
					AddSearchAttributes(
						gomock.Any(),
						&manager.AddSearchAttributesRequest{SearchAttributes: tc.request.SearchAttributes},
					).
					Return(nil)
				s.mockResource.SearchAttributesManager.EXPECT().
					UpdateSearchAttributes(
						gomock.Any(),
						tc.indexName,
						tc.request.GetSearchAttributes(),
						nil,
					).
					Return(nil)
			}

			_, err := s.handler.AddSearchAttributes(ctx, tc.request)
			if tc.expectedErrMsg == "" {
				s.NoError(err)
			} else {
				s.ErrorContains(err, tc.expectedErrMsg)
			}
		})
	}
}

func (s *operatorHandlerSuite) Test_AddSearchAttributes_DualVisibility() {
	ctx := context.Background()
	testCases := []struct {
		name              string
		request           *operatorservice.AddSearchAttributesRequest
		addVisManager1    bool
		addVisManager1Err error
		addVisManager2    bool
		addVisManager2Err error
		expectedErrMsg    string
	}{
		{
			name: "success",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
				Namespace: testNamespace,
			},
			addVisManager1: true,
			addVisManager2: true,
		},
		{
			name: "fail: failed to add search attributes to visibility manager 1",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
				Namespace: testNamespace,
			},
			addVisManager1:    true,
			addVisManager1Err: errors.New("mock error add vis manager 1"),
			expectedErrMsg:    "mock error add vis manager 1",
		},
		{
			name: "fail: failed to add search attributes to visibility manager 2",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
				Namespace: testNamespace,
			},
			addVisManager1:    true,
			addVisManager2:    true,
			addVisManager2Err: errors.New("mock error add vis manager 2"),
			expectedErrMsg:    "mock error add vis manager 2",
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			mockVisManager1 := manager.NewMockVisibilityManager(s.controller)
			mockVisManager2 := manager.NewMockVisibilityManager(s.controller)
			mockManagerSelector := visibility.NewMockmanagerSelector(s.controller)
			mockDualVisManager := visibility.NewVisibilityManagerDual(
				mockVisManager1,
				mockVisManager2,
				mockManagerSelector,
				dynamicconfig.GetBoolPropertyFn(false),
			)
			s.handler.visibilityMgr = mockDualVisManager

			testIndexName1 := testIndexName + "-1"
			testIndexName2 := testIndexName + "-2"
			mockVisManager1.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName}).AnyTimes()
			mockVisManager1.EXPECT().GetIndexName().Return(testIndexName1).AnyTimes()
			mockVisManager2.EXPECT().GetStoreNames().Return([]string{mysql.PluginName}).AnyTimes()
			mockVisManager2.EXPECT().GetIndexName().Return(testIndexName2).AnyTimes()

			s.mockResource.SearchAttributesManager.EXPECT().
				GetSearchAttributes(testIndexName1, true).
				Return(searchattribute.TestNameTypeMap(), nil).
				AnyTimes()

			s.mockResource.SearchAttributesManager.EXPECT().
				GetSearchAttributes(testIndexName2, true).
				Return(searchattribute.TestNameTypeMap(), nil).
				AnyTimes()

			// Both stores read the namespace aliases: the Elasticsearch store to skip names that
			// are already aliases, and the SQL store to assign new aliases.
			s.mockResource.ClientFactory.EXPECT().
				NewLocalFrontendClientWithTimeout(gomock.Any(), gomock.Any()).
				Return(nil, s.mockResource.GetFrontendClient(), nil).AnyTimes()
			s.mockResource.FrontendClient.EXPECT().
				DescribeNamespace(
					gomock.Any(),
					&workflowservice.DescribeNamespaceRequest{Namespace: testNamespace},
				).
				Return(
					&workflowservice.DescribeNamespaceResponse{
						Config: &namespacepb.NamespaceConfig{
							CustomSearchAttributeAliases: searchattribute.TestAliases,
						},
					},
					nil,
				).AnyTimes()

			if tc.addVisManager1 {
				mockVisManager1.EXPECT().AddSearchAttributes(
					gomock.Any(),
					&manager.AddSearchAttributesRequest{SearchAttributes: tc.request.SearchAttributes},
				).Return(nil)
				s.mockResource.SearchAttributesManager.EXPECT().
					UpdateSearchAttributes(gomock.Any(), testIndexName1, tc.request.GetSearchAttributes(), nil).
					Return(tc.addVisManager1Err)
			}

			if tc.addVisManager2 {
				s.mockResource.FrontendClient.EXPECT().
					UpdateNamespace(gomock.Any(), gomock.Any()).
					Return(&workflowservice.UpdateNamespaceResponse{}, tc.addVisManager2Err)
			}

			_, err := s.handler.AddSearchAttributes(ctx, tc.request)
			if tc.expectedErrMsg == "" {
				s.NoError(err)
			} else {
				s.ErrorContains(err, tc.expectedErrMsg)
			}
		})
	}
}

func (s *operatorHandlerSuite) Test_AddSearchAttributesInternal() {
	ctx := context.Background()
	testCases := []struct {
		name                   string
		request                *operatorservice.AddSearchAttributesRequest
		storeName              string
		indexName              string
		getSearchAttributesErr error
		addEsCalled            bool
		addEsSchemaErr         error
		addEsMetadataErr       error
		addSQLCalled           bool
		addSQLErr              error
		expectedErrMsg         string
	}{
		{
			name: "fail: cannot get search attributes",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
			},
			storeName:              esconfig.PersistenceName,
			indexName:              testIndexName,
			getSearchAttributesErr: errors.New("mock error get search attributes"),
			expectedErrMsg:         "Unable to get search attributes: mock error get search attributes",
		},
		{
			name: "fail: cannot add search attributes to elasticsearch visibility",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
			},
			storeName:      esconfig.PersistenceName,
			indexName:      testIndexName,
			addEsCalled:    true,
			addEsSchemaErr: errors.New("mock error add es schema"),
			expectedErrMsg: "mock error add es schema",
		},
		{
			name: "fail: cannot save search attributes",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
			},
			storeName:        esconfig.PersistenceName,
			indexName:        testIndexName,
			addEsCalled:      true,
			addEsMetadataErr: errors.New("mock error add es metadata"),
			expectedErrMsg:   "mock error add es metadata",
		},
		{
			name: "success: add search attributes to elasticsearch visibility",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
			},
			storeName:      esconfig.PersistenceName,
			indexName:      testIndexName,
			addEsCalled:    true,
			expectedErrMsg: "",
		},
		{
			name: "fail: cannot add search attributes to sql visibility",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
				Namespace: testNamespace,
			},
			storeName:      mysql.PluginName,
			indexName:      testIndexName,
			addSQLCalled:   true,
			addSQLErr:      errors.New("mock error add sql mapping"),
			expectedErrMsg: "mock error add sql mapping",
		},
		{
			name: "success: add search attributes to sql visibility",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
				Namespace: testNamespace,
			},
			storeName:      mysql.PluginName,
			indexName:      testIndexName,
			addSQLCalled:   true,
			expectedErrMsg: "",
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			saTypeMap := searchattribute.TestNameTypeMap()
			if tc.storeName == esconfig.PersistenceName {
				saTypeMap = searchattribute.TestEsNameTypeMap()
			}

			s.mockResource.SearchAttributesManager.EXPECT().
				GetSearchAttributes(tc.indexName, true).
				Return(saTypeMap, tc.getSearchAttributesErr)
			s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return([]string{tc.storeName})
			s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(tc.indexName)

			if tc.addEsCalled {
				s.mockResource.VisibilityManager.EXPECT().AddSearchAttributes(
					gomock.Any(),
					&manager.AddSearchAttributesRequest{SearchAttributes: tc.request.SearchAttributes},
				).Return(tc.addEsSchemaErr)

				if tc.addEsSchemaErr == nil {
					s.mockResource.SearchAttributesManager.EXPECT().
						UpdateSearchAttributes(gomock.Any(), tc.indexName, tc.request.GetSearchAttributes(), nil).
						Return(tc.addEsMetadataErr)
				}
			}

			if tc.addSQLCalled {
				s.mockResource.ClientFactory.EXPECT().
					NewLocalFrontendClientWithTimeout(gomock.Any(), gomock.Any()).
					Return(nil, s.mockResource.GetFrontendClient(), nil).AnyTimes()

				s.mockResource.FrontendClient.EXPECT().
					DescribeNamespace(
						gomock.Any(),
						&workflowservice.DescribeNamespaceRequest{Namespace: testNamespace},
					).
					Return(
						&workflowservice.DescribeNamespaceResponse{
							Config: &namespacepb.NamespaceConfig{
								CustomSearchAttributeAliases: searchattribute.TestAliases,
							},
						},
						nil,
					)

				s.mockResource.FrontendClient.EXPECT().
					UpdateNamespace(gomock.Any(), gomock.Any()).
					Return(&workflowservice.UpdateNamespaceResponse{}, tc.addSQLErr)
			}

			err := s.handler.addSearchAttributesInternal(ctx, tc.request, s.mockResource.VisibilityManager)
			if tc.expectedErrMsg == "" {
				s.NoError(err)
			} else {
				s.ErrorContains(err, tc.expectedErrMsg)
			}
		})
	}
}

func (s *operatorHandlerSuite) Test_AddSearchAttributesElasticsearch() {
	ctx := context.Background()
	testCases := []struct {
		name                  string
		request               *operatorservice.AddSearchAttributesRequest
		passValidation        bool
		customAttributesToAdd map[string]enumspb.IndexedValueType
		addEsSchemaErr        error
		addEsMetadataErr      error
		expectedErrMsg        string
	}{
		{
			name: "success",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
			},
			passValidation: true,
			customAttributesToAdd: map[string]enumspb.IndexedValueType{
				"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
			},
			expectedErrMsg: "",
		},
		{
			name: "success: search attribute already exists",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomKeywordField": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
			},
			expectedErrMsg: "",
		},
		{
			name: "success: mix new and already exists search attributes",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr":         enumspb.INDEXED_VALUE_TYPE_KEYWORD,
					"CustomKeywordField": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
			},
			passValidation: true,
			customAttributesToAdd: map[string]enumspb.IndexedValueType{
				"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
			},
			expectedErrMsg: "",
		},

		{
			name: "fail: cannot add elasticsearch schema",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
			},
			passValidation: true,
			customAttributesToAdd: map[string]enumspb.IndexedValueType{
				"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
			},
			addEsSchemaErr: errors.New("mock error add es schema"),
			expectedErrMsg: fmt.Sprintf(
				errUnableToSaveSearchAttributesMessage,
				errors.New("mock error add es schema"),
			),
		},
		{
			name: "fail: cannot save search attributes metadata",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
			},
			passValidation: true,
			customAttributesToAdd: map[string]enumspb.IndexedValueType{
				"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
			},
			addEsMetadataErr: errors.New("mock error save metadata"),
			expectedErrMsg: fmt.Sprintf(
				errUnableToSaveSearchAttributesMessage,
				errors.New("mock error save metadata"),
			),
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			saTypeMap := searchattribute.TestEsNameTypeMap()
			s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName)
			s.mockResource.SearchAttributesManager.EXPECT().
				GetSearchAttributes(testIndexName, true).
				Return(saTypeMap, nil)

			if tc.passValidation {
				s.mockResource.VisibilityManager.EXPECT().AddSearchAttributes(
					gomock.Any(),
					&manager.AddSearchAttributesRequest{SearchAttributes: tc.customAttributesToAdd},
				).Return(tc.addEsSchemaErr)

				if tc.addEsSchemaErr == nil {
					s.mockResource.SearchAttributesManager.EXPECT().
						UpdateSearchAttributes(gomock.Any(), testIndexName, tc.customAttributesToAdd, nil).
						Return(tc.addEsMetadataErr)
				}
			}

			err := s.handler.addSearchAttributesElasticsearch(
				ctx,
				tc.request,
				s.mockResource.VisibilityManager,
			)
			if tc.expectedErrMsg == "" {
				s.NoError(err)
			} else {
				s.ErrorContains(err, tc.expectedErrMsg)
			}
		})
	}
}

func TestAddSearchAttributesElasticsearchConcurrent(t *testing.T) {
	t.Parallel()

	ctx := testcontext.For(t)
	logger := log.NewNoopLogger()
	serializer := serialization.NewSerializer()
	factory := sql.NewFactory(config.SQL{
		PluginName:        sqlite.PluginName,
		DatabaseName:      filepath.Join(t.TempDir(), "metadata"),
		ConnectAttributes: map[string]string{"mode": "memory"},
	}, resolver.NewNoopResolver(), "active", logger, metrics.NoopMetricsHandler, serializer)
	t.Cleanup(factory.Close)
	store, err := factory.NewClusterMetadataStore()
	require.NoError(t, err)
	t.Cleanup(store.Close)
	metadataManager := persistence.NewClusterMetadataManagerImpl(store, serializer, "active", logger)

	const keyword = enumspb.INDEXED_VALUE_TYPE_KEYWORD
	const index = "visibility"
	attrs := &persistencespb.ClusterMetadata{
		ClusterName: "active",
		IndexSearchAttributes: map[string]*persistencespb.IndexSearchAttributes{
			index: {CustomSearchAttributes: map[string]enumspb.IndexedValueType{"Existing": keyword}},
		},
	}
	applied, err := metadataManager.SaveClusterMetadata(ctx, &persistence.SaveClusterMetadataRequest{ClusterMetadata: attrs})
	require.NoError(t, err)
	require.True(t, applied)

	visibilityManager := manager.NewMockVisibilityManager(gomock.NewController(t))
	visibilityManager.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName}).Times(2)
	visibilityManager.EXPECT().GetIndexName().Return(index).Times(2)
	requestA := &operatorservice.AddSearchAttributesRequest{
		SearchAttributes: map[string]enumspb.IndexedValueType{"First": keyword},
	}
	requestB := &operatorservice.AddSearchAttributesRequest{
		SearchAttributes: map[string]enumspb.IndexedValueType{"Second": keyword},
	}
	bReachedMapping := make(chan struct{})
	releaseB := make(chan struct{})
	visibilityManager.EXPECT().AddSearchAttributes(gomock.Any(),
		&manager.AddSearchAttributesRequest{SearchAttributes: requestA.GetSearchAttributes()},
	).Return(nil)
	visibilityManager.EXPECT().AddSearchAttributes(gomock.Any(),
		&manager.AddSearchAttributesRequest{SearchAttributes: requestB.GetSearchAttributes()},
	).DoAndReturn(func(ctx context.Context, _ *manager.AddSearchAttributesRequest) error {
		close(bReachedMapping)
		select {
		case <-releaseB:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	newHandler := func() *OperatorHandlerImpl {
		return &OperatorHandlerImpl{
			config:        &Config{EnableElasticsearchNamespaceSearchAttributeAliases: dynamicconfig.GetBoolPropertyFn(false)},
			logger:        logger,
			visibilityMgr: visibilityManager,
			saManager:     searchattribute.NewManager(clock.NewRealTimeSource(), metadataManager, logger, dynamicconfig.GetBoolPropertyFn(false)),
		}
	}
	handlerA, handlerB := newHandler(), newHandler()
	resultB := make(chan error, 1)
	go func() {
		_, err := handlerB.AddSearchAttributes(ctx, requestB)
		resultB <- err
	}()

	// B has read the initial metadata. Let A read the same version and commit first.
	await.Rcv(t, bReachedMapping)
	_, err = handlerA.AddSearchAttributes(ctx, requestA)
	close(releaseB)
	errB := await.Rcv(t, resultB)
	require.NoError(t, err)
	require.NoError(t, errB)

	saved, err := metadataManager.GetCurrentClusterMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, map[string]enumspb.IndexedValueType{
		"Existing": keyword,
		"First":    keyword,
		"Second":   keyword,
	}, saved.GetIndexSearchAttributes()[index].GetCustomSearchAttributes())
}

func (s *operatorHandlerSuite) Test_AddSearchAttributesElasticsearch_SkipsNamespaceAliases() {
	for _, tc := range []struct {
		name        string
		describeErr error
		expectedAdd map[string]enumspb.IndexedValueType
	}{
		{
			// CustomerId is already an alias of the namespace, so only NewAttr is added.
			name:        "namespace alias",
			expectedAdd: map[string]enumspb.IndexedValueType{"NewAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD},
		},
		{
			// The namespace is optional for cluster-level custom search attributes.
			name:        "namespace not found",
			describeErr: serviceerror.NewNamespaceNotFound(testNamespace),
			expectedAdd: map[string]enumspb.IndexedValueType{
				"NewAttr":    enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				"CustomerId": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
			},
		},
	} {
		s.Run(tc.name, func() {
			saTypeMap := searchattribute.TestEsNameTypeMap()
			s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName)
			s.mockResource.SearchAttributesManager.EXPECT().GetSearchAttributes(testIndexName, true).Return(saTypeMap, nil)
			s.mockResource.ClientFactory.EXPECT().
				NewLocalFrontendClientWithTimeout(gomock.Any(), gomock.Any()).
				Return(nil, s.mockResource.GetFrontendClient(), nil)
			s.mockResource.FrontendClient.EXPECT().
				DescribeNamespace(gomock.Any(), &workflowservice.DescribeNamespaceRequest{Namespace: testNamespace}).
				Return(&workflowservice.DescribeNamespaceResponse{
					Config: &namespacepb.NamespaceConfig{
						CustomSearchAttributeAliases: map[string]string{"Keyword01": "CustomerId"},
					},
				}, tc.describeErr)
			s.mockResource.VisibilityManager.EXPECT().
				AddSearchAttributes(gomock.Any(), &manager.AddSearchAttributesRequest{SearchAttributes: tc.expectedAdd}).
				Return(nil)
			s.mockResource.SearchAttributesManager.EXPECT().
				UpdateSearchAttributes(gomock.Any(), testIndexName, tc.expectedAdd, nil).
				Return(nil)

			err := s.handler.addSearchAttributesElasticsearch(
				context.Background(),
				&operatorservice.AddSearchAttributesRequest{
					SearchAttributes: map[string]enumspb.IndexedValueType{
						"NewAttr":    enumspb.INDEXED_VALUE_TYPE_KEYWORD,
						"CustomerId": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
					},
					Namespace: testNamespace,
				},
				s.mockResource.VisibilityManager,
			)
			s.Require().NoError(err)
		})
	}
}

func (s *operatorHandlerSuite) Test_AddSearchAttributesSQL() {
	ctx := context.Background()
	testCases := []struct {
		name                        string
		request                     *operatorservice.AddSearchAttributesRequest
		customSearchAttributesToAdd []string
		getFrontendClientErr        error
		describeNamespaceCalled     bool
		describeNamespaceErr        error
		updateNamespaceCalled       bool
		updateNamespaceErr          error
		expectedErrMsg              string
	}{
		{
			name: "success",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
				Namespace: testNamespace,
			},
			customSearchAttributesToAdd: []string{"CustomAttr"},
			describeNamespaceCalled:     true,
			updateNamespaceCalled:       true,
			expectedErrMsg:              "",
		},
		{
			name: "success: search attribute already exists",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomKeywordField": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
				Namespace: testNamespace,
			},
			describeNamespaceCalled: true,
			expectedErrMsg:          "",
		},
		{
			name: "success: mix new and already exists search attributes",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr":         enumspb.INDEXED_VALUE_TYPE_KEYWORD,
					"CustomKeywordField": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
				Namespace: testNamespace,
			},
			customSearchAttributesToAdd: []string{"CustomAttr"},
			describeNamespaceCalled:     true,
			updateNamespaceCalled:       true,
			expectedErrMsg:              "",
		},

		{
			name: "fail: cannot get frontend client",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
				Namespace: testNamespace,
			},
			getFrontendClientErr: errors.New("mock error get frontend client"),
			expectedErrMsg:       "mock error get frontend client",
		},
		{
			name: "fail: namespace not set in request",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
			},
			expectedErrMsg: errNamespaceNotSet.Error(),
		},
		{
			name: "fail: cannot describe namespace",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
				Namespace: testNamespace,
			},
			describeNamespaceCalled: true,
			describeNamespaceErr:    errors.New("mock error describe namespace"),
			expectedErrMsg:          fmt.Sprintf(errUnableToGetNamespaceInfoMessage, testNamespace, "mock error describe namespace"),
		},
		{
			name: "fail: too many search attributes",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					// there is already one keyword search attribute defined in TestNameTypeMap
					"CustomAttr1": enumspb.INDEXED_VALUE_TYPE_INT,
					"CustomAttr2": enumspb.INDEXED_VALUE_TYPE_INT,
					"CustomAttr3": enumspb.INDEXED_VALUE_TYPE_INT,
					"CustomAttr4": enumspb.INDEXED_VALUE_TYPE_INT,
				},
				Namespace: testNamespace,
			},
			describeNamespaceCalled: true,
			expectedErrMsg: fmt.Sprintf(
				errTooManySearchAttributesMessage,
				3,
				enumspb.INDEXED_VALUE_TYPE_INT,
			),
		},
		{
			name: "fail: cannot update namespace",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
				Namespace: testNamespace,
			},
			customSearchAttributesToAdd: []string{"CustomAttr"},
			describeNamespaceCalled:     true,
			updateNamespaceCalled:       true,
			updateNamespaceErr:          errors.New("mock error update namespace"),
			expectedErrMsg: fmt.Sprintf(
				errUnableToSaveSearchAttributesMessage,
				"mock error update namespace",
			),
		},
		{
			name: "fail: update namespace race condition",
			request: &operatorservice.AddSearchAttributesRequest{
				SearchAttributes: map[string]enumspb.IndexedValueType{
					"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				},
				Namespace: testNamespace,
			},
			customSearchAttributesToAdd: []string{"CustomAttr"},
			describeNamespaceCalled:     true,
			updateNamespaceCalled:       true,
			updateNamespaceErr:          errCustomSearchAttributeFieldAlreadyAllocated,
			expectedErrMsg:              errRaceConditionAddingSearchAttributes.Error(),
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			saTypeMap := searchattribute.TestNameTypeMap()
			s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName)
			s.mockResource.SearchAttributesManager.EXPECT().
				GetSearchAttributes(testIndexName, true).
				Return(saTypeMap, nil)

			s.mockResource.ClientFactory.EXPECT().
				NewLocalFrontendClientWithTimeout(gomock.Any(), gomock.Any()).
				Return(nil, s.mockResource.GetFrontendClient(), tc.getFrontendClientErr).AnyTimes()

			if tc.describeNamespaceCalled {
				s.mockResource.FrontendClient.EXPECT().
					DescribeNamespace(
						gomock.Any(),
						&workflowservice.DescribeNamespaceRequest{Namespace: testNamespace},
					).
					Return(
						&workflowservice.DescribeNamespaceResponse{
							Config: &namespacepb.NamespaceConfig{CustomSearchAttributeAliases: searchattribute.TestAliases},
						},
						tc.describeNamespaceErr,
					)
			}

			if tc.updateNamespaceCalled {
				s.mockResource.FrontendClient.EXPECT().
					UpdateNamespace(gomock.Any(), gomock.Any()).
					DoAndReturn(func(
						ctx context.Context,
						r *workflowservice.UpdateNamespaceRequest,
						opts ...any,
					) (*workflowservice.UpdateNamespaceResponse, error) {
						s.Len(r.Config.CustomSearchAttributeAliases, len(tc.customSearchAttributesToAdd))
						aliases := expmaps.Values(r.Config.CustomSearchAttributeAliases)
						for _, saName := range tc.customSearchAttributesToAdd {
							s.Contains(aliases, saName)
						}
						return &workflowservice.UpdateNamespaceResponse{}, tc.updateNamespaceErr
					})
			}

			err := s.handler.addSearchAttributeAliases(
				ctx,
				tc.request,
				s.mockResource.VisibilityManager,
			)
			if tc.expectedErrMsg == "" {
				s.NoError(err)
			} else {
				s.ErrorContains(err, tc.expectedErrMsg)
			}
		})
	}
}

func (s *operatorHandlerSuite) Test_ListSearchAttributes_Elasticsearch() {
	handler := s.handler
	ctx := context.Background()

	// Configure Elasticsearch: add advanced visibility store config with index name.
	s.mockResource.VisibilityManager.EXPECT().HasStoreName(esconfig.PersistenceName).Return(true)
	s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName).AnyTimes()
	s.mockResource.SearchAttributesManager.EXPECT().GetSearchAttributes(testIndexName, true).Return(searchattribute.TestEsNameTypeMap(), nil)
	resp, err := handler.ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{})
	s.Require().NoError(err)
	s.NotNil(resp)

	s.mockResource.SearchAttributesManager.EXPECT().GetSearchAttributes(testIndexName, true).Return(searchattribute.NameTypeMap{}, errors.New("random error"))
	resp, err = handler.ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{})
	s.Require().Error(err)
	s.Nil(resp)
}

func (s *operatorHandlerSuite) Test_ListSearchAttributes_ElasticsearchHidesPreallocatedFields() {
	ctx := context.Background()
	customSearchAttributes := maps.Clone(searchattribute.TestEsNameTypeMap().Custom())
	maps.Copy(customSearchAttributes, searchattribute.TestNameTypeMap().Custom())
	saTypeMap := searchattribute.NewNameTypeMap(customSearchAttributes)
	legacyOnly := searchattribute.TestEsNameTypeMap().Custom()

	s.mockResource.VisibilityManager.EXPECT().HasStoreName(esconfig.PersistenceName).Return(true).AnyTimes()
	s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName).AnyTimes()
	s.mockResource.SearchAttributesManager.EXPECT().GetSearchAttributes(testIndexName, true).Return(saTypeMap, nil).AnyTimes()

	// Without a namespace, only the cluster-level custom search attributes are returned.
	resp, err := s.handler.ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{})
	s.Require().NoError(err)
	s.Equal(legacyOnly, resp.GetCustomAttributes())

	// With a namespace, its aliases of pre-allocated fields are returned too.
	ns := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: testNamespace},
		&persistencespb.NamespaceConfig{CustomSearchAttributeAliases: map[string]string{
			"Keyword05": "NewAttr",
			// Same name as a cluster-level custom search attribute: not exposed.
			"Keyword06": "CustomKeywordField",
			// A field that is not in cluster metadata (eg: a larger pool on another cluster): not exposed.
			"Keyword50": "OtherAttr",
		}},
		s.currentClusterName,
	)
	s.mockResource.NamespaceCache.EXPECT().GetNamespace(namespace.Name(testNamespace)).Return(ns, nil)
	resp, err = s.handler.ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{Namespace: testNamespace})
	s.Require().NoError(err)
	expected := maps.Clone(legacyOnly)
	expected["NewAttr"] = enumspb.INDEXED_VALUE_TYPE_KEYWORD
	s.Equal(expected, resp.GetCustomAttributes())

	// A namespace that can't be read is an error.
	s.mockResource.NamespaceCache.EXPECT().GetNamespace(namespace.Name("missing")).
		Return(nil, serviceerror.NewNamespaceNotFound("missing"))
	_, err = s.handler.ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{Namespace: "missing"})
	var namespaceNotFoundErr *serviceerror.NamespaceNotFound
	s.Require().ErrorAs(err, &namespaceNotFoundErr)
}

// esTypeMapWithPreallocatedFields returns the custom search attributes of an Elasticsearch cluster
// with legacy cluster-level search attributes and the pre-allocated fields in cluster metadata.
func esTypeMapWithPreallocatedFields() searchattribute.NameTypeMap {
	customSearchAttributes := maps.Clone(searchattribute.TestEsNameTypeMap().Custom())
	maps.Copy(customSearchAttributes, searchattribute.TestNameTypeMap().Custom())
	return searchattribute.NewNameTypeMap(customSearchAttributes)
}

func (s *operatorHandlerSuite) Test_AddSearchAttributes_ElasticsearchNamespaceAliases() {
	ctx := context.Background()
	s.handler.config.EnableElasticsearchNamespaceSearchAttributeAliases = func() bool { return true }

	s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName})
	s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName).AnyTimes()
	s.mockResource.SearchAttributesManager.EXPECT().
		GetSearchAttributes(testIndexName, true).
		Return(esTypeMapWithPreallocatedFields(), nil)
	s.mockResource.ClientFactory.EXPECT().
		NewLocalFrontendClientWithTimeout(gomock.Any(), gomock.Any()).
		Return(nil, s.mockResource.GetFrontendClient(), nil).AnyTimes()
	s.mockResource.FrontendClient.EXPECT().
		DescribeNamespace(gomock.Any(), &workflowservice.DescribeNamespaceRequest{Namespace: testNamespace}).
		Return(&workflowservice.DescribeNamespaceResponse{Config: &namespacepb.NamespaceConfig{}}, nil)
	// The legacy cluster-level CustomKeywordField is already usable by every namespace: only
	// NewAttr gets an alias, and nothing is added to the index mapping or cluster metadata.
	s.mockResource.FrontendClient.EXPECT().
		UpdateNamespace(gomock.Any(), gomock.Any()).
		DoAndReturn(func(
			_ context.Context,
			r *workflowservice.UpdateNamespaceRequest,
			_ ...any,
		) (*workflowservice.UpdateNamespaceResponse, error) {
			s.Equal([]string{"NewAttr"}, expmaps.Values(r.GetConfig().GetCustomSearchAttributeAliases()))
			for field := range r.GetConfig().GetCustomSearchAttributeAliases() {
				s.True(sadefs.IsPreallocatedCSAFieldName(field, enumspb.INDEXED_VALUE_TYPE_KEYWORD), field)
			}
			return &workflowservice.UpdateNamespaceResponse{}, nil
		})

	err := s.handler.addSearchAttributesInternal(
		ctx,
		&operatorservice.AddSearchAttributesRequest{
			SearchAttributes: map[string]enumspb.IndexedValueType{
				"NewAttr":            enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				"CustomKeywordField": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
			},
			Namespace: testNamespace,
		},
		s.mockResource.VisibilityManager,
	)
	s.Require().NoError(err)
}

func (s *operatorHandlerSuite) Test_AddSearchAttributes_ElasticsearchRejectsPreallocatedFieldNames() {
	for _, namespaceAliases := range []bool{false, true} {
		s.handler.config.EnableElasticsearchNamespaceSearchAttributeAliases = func() bool { return namespaceAliases }
		for _, searchAttributes := range []map[string]enumspb.IndexedValueType{
			{"Keyword05": enumspb.INDEXED_VALUE_TYPE_KEYWORD},
			// A different type than the pre-allocated field would conflict with its mapping.
			{"Keyword05": enumspb.INDEXED_VALUE_TYPE_INT},
			{"Text01": enumspb.INDEXED_VALUE_TYPE_TEXT, "CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD},
		} {
			s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName})
			// Nothing else is called: the request is rejected before any change.
			err := s.handler.addSearchAttributesInternal(
				context.Background(),
				&operatorservice.AddSearchAttributesRequest{SearchAttributes: searchAttributes, Namespace: testNamespace},
				s.mockResource.VisibilityManager,
			)
			s.Require().ErrorContains(err, "pre-allocated custom search attribute field name", "namespaceAliases=%v", namespaceAliases)
			var invalidArgumentErr *serviceerror.InvalidArgument
			s.Require().ErrorAs(err, &invalidArgumentErr)
		}
	}
}

func (s *operatorHandlerSuite) Test_AddSearchAttributesSQL_AllowsPreallocatedFieldNames() {
	// SQL visibility allows an alias with the same name as a pre-allocated field.
	s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return([]string{mysql.PluginName})
	s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName)
	s.mockResource.SearchAttributesManager.EXPECT().
		GetSearchAttributes(testIndexName, true).
		Return(searchattribute.TestNameTypeMap(), nil)
	s.mockResource.ClientFactory.EXPECT().
		NewLocalFrontendClientWithTimeout(gomock.Any(), gomock.Any()).
		Return(nil, s.mockResource.GetFrontendClient(), nil).
		AnyTimes()
	s.mockResource.FrontendClient.EXPECT().
		DescribeNamespace(gomock.Any(), &workflowservice.DescribeNamespaceRequest{Namespace: testNamespace}).
		Return(&workflowservice.DescribeNamespaceResponse{Config: &namespacepb.NamespaceConfig{}}, nil)
	s.mockResource.FrontendClient.EXPECT().
		UpdateNamespace(gomock.Any(), gomock.Any()).
		Return(&workflowservice.UpdateNamespaceResponse{}, nil)

	err := s.handler.addSearchAttributesInternal(
		context.Background(),
		&operatorservice.AddSearchAttributesRequest{
			SearchAttributes: map[string]enumspb.IndexedValueType{"Keyword05": enumspb.INDEXED_VALUE_TYPE_KEYWORD},
			Namespace:        testNamespace,
		},
		s.mockResource.VisibilityManager,
	)
	s.Require().NoError(err)
}

func (s *operatorHandlerSuite) Test_SearchAttributeAliases_RejectedOnStandbyCluster() {
	ctx := context.Background()
	s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName).AnyTimes()
	s.mockResource.SearchAttributesManager.EXPECT().
		GetSearchAttributes(testIndexName, true).
		Return(searchattribute.TestNameTypeMap(), nil).
		Times(2)
	s.mockResource.ClientFactory.EXPECT().
		NewLocalFrontendClientWithTimeout(gomock.Any(), gomock.Any()).
		Return(nil, s.mockResource.GetFrontendClient(), nil).AnyTimes().
		Times(2)
	s.mockResource.FrontendClient.EXPECT().
		DescribeNamespace(gomock.Any(), &workflowservice.DescribeNamespaceRequest{Namespace: testNamespace}).
		Return(&workflowservice.DescribeNamespaceResponse{
			NamespaceInfo:     &namespacepb.NamespaceInfo{Name: testNamespace},
			Config:            &namespacepb.NamespaceConfig{CustomSearchAttributeAliases: searchattribute.TestAliases},
			ReplicationConfig: &replicationpb.NamespaceReplicationConfig{ActiveClusterName: "other-cluster"},
			IsGlobalNamespace: true,
		}, nil).
		Times(2)
	// No UpdateNamespace call is expected.

	var notActiveErr *serviceerror.NamespaceNotActive
	err := s.handler.addSearchAttributeAliases(
		ctx,
		&operatorservice.AddSearchAttributesRequest{
			SearchAttributes: map[string]enumspb.IndexedValueType{"NewAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD},
			Namespace:        testNamespace,
		},
		s.mockResource.VisibilityManager,
	)
	s.Require().ErrorAs(err, &notActiveErr)

	err = s.handler.removeSearchAttributeAliases(ctx, testNamespace, []string{"CustomKeywordField"}, s.mockResource.VisibilityManager)
	s.Require().ErrorAs(err, &notActiveErr)
}

// expectNamespaceAliasesForRemove sets the expectations of removing search attributes of the
// test namespace on an Elasticsearch visibility store with legacy cluster-level search attributes
// and the alias Keyword05 -> NewAttr.
func (s *operatorHandlerSuite) expectNamespaceAliasesForRemove(saTypeMap searchattribute.NameTypeMap) {
	s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName})
	s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName).AnyTimes()
	s.mockResource.SearchAttributesManager.EXPECT().
		GetSearchAttributes(testIndexName, true).
		Return(saTypeMap, nil).
		AnyTimes()
	s.mockResource.ClientFactory.EXPECT().
		NewLocalFrontendClientWithTimeout(gomock.Any(), gomock.Any()).
		Return(nil, s.mockResource.GetFrontendClient(), nil).AnyTimes()
	s.mockResource.FrontendClient.EXPECT().
		DescribeNamespace(gomock.Any(), &workflowservice.DescribeNamespaceRequest{Namespace: testNamespace}).
		Return(&workflowservice.DescribeNamespaceResponse{
			Config: &namespacepb.NamespaceConfig{
				CustomSearchAttributeAliases: map[string]string{"Keyword05": "NewAttr"},
			},
		}, nil).
		AnyTimes()
}

func (s *operatorHandlerSuite) expectRemoveNewAttrAlias() {
	s.mockResource.FrontendClient.EXPECT().
		UpdateNamespace(gomock.Any(), &workflowservice.UpdateNamespaceRequest{
			Namespace: testNamespace,
			Config: &namespacepb.NamespaceConfig{
				CustomSearchAttributeAliases: map[string]string{"Keyword05": ""},
			},
		}).
		Return(&workflowservice.UpdateNamespaceResponse{}, nil)
}

func (s *operatorHandlerSuite) expectRemoveClusterLevelCustomKeywordField() {
	s.mockResource.SearchAttributesManager.EXPECT().
		UpdateSearchAttributes(gomock.Any(), testIndexName, nil, map[string]struct{}{"CustomKeywordField": {}}).
		Return(nil)
}

func (s *operatorHandlerSuite) Test_RemoveSearchAttributes_ElasticsearchLegacyWithNamespace() {
	// Without namespace aliases, a request with a namespace (eg: from the CLI, which always sets
	// one) still removes cluster-level search attributes from cluster metadata. Namespace aliases
	// are removed too, since they can be replicated from another cluster.
	saTypeMap := esTypeMapWithPreallocatedFields()
	s.expectNamespaceAliasesForRemove(saTypeMap)
	s.expectRemoveNewAttrAlias()
	s.expectRemoveClusterLevelCustomKeywordField()

	err := s.handler.removeSearchAttributesInternal(
		context.Background(),
		&operatorservice.RemoveSearchAttributesRequest{
			SearchAttributes: []string{"NewAttr", "CustomKeywordField"},
			Namespace:        testNamespace,
		},
		s.mockResource.VisibilityManager,
	)
	s.Require().NoError(err)
}

func (s *operatorHandlerSuite) Test_RemoveSearchAttributes_ElasticsearchNamespaceAliases() {
	saTypeMap := esTypeMapWithPreallocatedFields()
	// Each subtest gets a new handler (see Run), so namespace aliases are enabled in each of them.
	enableNamespaceAliases := func() {
		s.handler.config.EnableElasticsearchNamespaceSearchAttributeAliases = func() bool { return true }
	}

	s.Run("namespace aliases are removed from the namespace", func() {
		enableNamespaceAliases()
		s.expectNamespaceAliasesForRemove(saTypeMap)
		s.expectRemoveNewAttrAlias()
		err := s.handler.removeSearchAttributesInternal(
			context.Background(),
			&operatorservice.RemoveSearchAttributesRequest{
				SearchAttributes: []string{"NewAttr"},
				Namespace:        testNamespace,
			},
			s.mockResource.VisibilityManager,
		)
		s.Require().NoError(err)
	})

	s.Run("cluster-level search attributes are not removed with a namespace", func() {
		enableNamespaceAliases()
		s.expectNamespaceAliasesForRemove(saTypeMap)
		// Nothing is changed: neither the alias nor cluster metadata.
		err := s.handler.removeSearchAttributesInternal(
			context.Background(),
			&operatorservice.RemoveSearchAttributesRequest{
				SearchAttributes: []string{"NewAttr", "CustomKeywordField"},
				Namespace:        testNamespace,
			},
			s.mockResource.VisibilityManager,
		)
		var invalidArgumentErr *serviceerror.InvalidArgument
		s.Require().ErrorAs(err, &invalidArgumentErr)
		s.Require().ErrorContains(err, "CustomKeywordField")
	})

	s.Run("cluster-level search attributes are removed without a namespace", func() {
		enableNamespaceAliases()
		s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName})
		s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName).AnyTimes()
		s.mockResource.SearchAttributesManager.EXPECT().
			GetSearchAttributes(testIndexName, true).
			Return(saTypeMap, nil)
		s.expectRemoveClusterLevelCustomKeywordField()
		err := s.handler.removeSearchAttributesInternal(
			context.Background(),
			&operatorservice.RemoveSearchAttributesRequest{SearchAttributes: []string{"CustomKeywordField"}},
			s.mockResource.VisibilityManager,
		)
		s.Require().NoError(err)
	})
}

func (s *operatorHandlerSuite) Test_ListSearchAttributes_SQL() {
	handler := s.handler
	ctx := context.Background()

	s.mockResource.VisibilityManager.EXPECT().HasStoreName(esconfig.PersistenceName).Return(false)
	s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName).AnyTimes()
	s.mockResource.ClientFactory.EXPECT().
		NewLocalFrontendClientWithTimeout(gomock.Any(), gomock.Any()).
		Return(nil, s.mockResource.GetFrontendClient(), nil).AnyTimes().
		AnyTimes()
	s.mockResource.FrontendClient.EXPECT().
		DescribeNamespace(gomock.Any(), &workflowservice.DescribeNamespaceRequest{Namespace: testNamespace}).
		Return(
			&workflowservice.DescribeNamespaceResponse{
				Config: &namespacepb.NamespaceConfig{CustomSearchAttributeAliases: searchattribute.TestAliases},
			},
			nil,
		).
		AnyTimes()

	s.mockResource.SearchAttributesManager.EXPECT().
		GetSearchAttributes(testIndexName, true).
		Return(searchattribute.TestNameTypeMap(), nil)
	resp, err := handler.ListSearchAttributes(
		ctx,
		&operatorservice.ListSearchAttributesRequest{Namespace: testNamespace},
	)
	s.NoError(err)
	s.NotNil(resp)

	s.mockResource.SearchAttributesManager.EXPECT().
		GetSearchAttributes(testIndexName, true).
		Return(searchattribute.NameTypeMap{}, errors.New("random error"))
	resp, err = handler.ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{})
	s.Error(err)
	s.Nil(resp)
}

func (s *operatorHandlerSuite) Test_RemoveSearchAttributes_Elasticsearch() {
	ctx := context.Background()

	type test struct {
		Name       string
		Request    *operatorservice.RemoveSearchAttributesRequest
		SaveCalled bool
		Expected   error
	}
	testCases := []test{
		{
			Name: "success",
			Request: &operatorservice.RemoveSearchAttributesRequest{
				SearchAttributes: []string{
					"CustomKeywordField",
				},
			},
			SaveCalled: true,
		},
		{
			Name: "reserved search attribute",
			Request: &operatorservice.RemoveSearchAttributesRequest{
				SearchAttributes: []string{
					"WorkflowId",
				},
			},
			Expected: &serviceerror.InvalidArgument{Message: "Unable to remove non-custom search attributes: WorkflowId."},
		},
		{
			Name: "search attribute not found",
			Request: &operatorservice.RemoveSearchAttributesRequest{
				SearchAttributes: []string{
					"ProductId",
				},
			},
		},
	}

	for _, testCase := range testCases {
		s.Run(testCase.Name, func() {
			saTypeMap := searchattribute.TestEsNameTypeMap()
			s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName})
			s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName)
			s.mockResource.SearchAttributesManager.EXPECT().
				GetSearchAttributes(testIndexName, true).
				Return(saTypeMap, nil)

			if testCase.SaveCalled {
				s.mockResource.SearchAttributesManager.EXPECT().
					UpdateSearchAttributes(gomock.Any(), testIndexName, nil, map[string]struct{}{"CustomKeywordField": {}}).
					Return(nil)
			}

			resp, err := s.handler.RemoveSearchAttributes(ctx, testCase.Request)
			s.Equal(testCase.Expected, err)
			if testCase.Expected != nil {
				s.Nil(resp)
			} else {
				s.NotNil(resp)
			}
		})
	}
}

func (s *operatorHandlerSuite) Test_RemoveSearchAttributes_SQL() {
	ctx := context.Background()

	type test struct {
		Name       string
		Request    *operatorservice.RemoveSearchAttributesRequest
		SaveCalled bool
		Expected   error
	}
	testCases := []test{
		{
			Name: "success",
			Request: &operatorservice.RemoveSearchAttributesRequest{
				SearchAttributes: []string{
					"CustomKeywordField",
				},
				Namespace: testNamespace,
			},
			SaveCalled: true,
		},
		{
			Name: "reserved search attribute",
			Request: &operatorservice.RemoveSearchAttributesRequest{
				SearchAttributes: []string{
					"WorkflowId",
				},
				Namespace: testNamespace,
			},
			Expected: &serviceerror.InvalidArgument{Message: "Unable to remove non-custom search attributes: WorkflowId."},
		},
		{
			Name: "search attribute not found",
			Request: &operatorservice.RemoveSearchAttributesRequest{
				SearchAttributes: []string{
					"ProductId",
				},
				Namespace: testNamespace,
			},
		},
	}

	for _, testCase := range testCases {
		s.Run(testCase.Name, func() {
			s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return([]string{mysql.PluginName})
			s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName)
			s.mockResource.SearchAttributesManager.EXPECT().
				GetSearchAttributes(testIndexName, true).
				Return(searchattribute.TestNameTypeMap(), nil)
			s.mockResource.ClientFactory.EXPECT().
				NewLocalFrontendClientWithTimeout(gomock.Any(), gomock.Any()).
				Return(nil, s.mockResource.GetFrontendClient(), nil).AnyTimes()
			s.mockResource.FrontendClient.EXPECT().
				DescribeNamespace(
					gomock.Any(),
					&workflowservice.DescribeNamespaceRequest{Namespace: testNamespace},
				).
				Return(
					&workflowservice.DescribeNamespaceResponse{
						Config: &namespacepb.NamespaceConfig{
							CustomSearchAttributeAliases: searchattribute.TestAliases,
						},
					},
					nil,
				)

			if testCase.SaveCalled {
				s.mockResource.FrontendClient.EXPECT().
					UpdateNamespace(
						gomock.Any(),
						&workflowservice.UpdateNamespaceRequest{
							Namespace: testNamespace,
							Config: &namespacepb.NamespaceConfig{
								CustomSearchAttributeAliases: map[string]string{
									"Keyword01": "",
								},
							},
						},
					).
					Return(&workflowservice.UpdateNamespaceResponse{}, nil)
			}

			resp, err := s.handler.RemoveSearchAttributes(ctx, testCase.Request)
			s.Equal(testCase.Expected, err)
			if testCase.Expected != nil {
				s.Nil(resp)
			} else {
				s.NotNil(resp)
			}
		})
	}
}

func (s *operatorHandlerSuite) Test_DeleteNamespace() {
	handler := s.handler
	ctx := context.Background()

	// Nil request.
	resp, err := handler.DeleteNamespace(ctx, nil)
	s.Equal(&serviceerror.InvalidArgument{Message: "Request is nil."}, err)
	s.Nil(resp)

	mockSdkClient := mocksdk.NewMockClient(s.controller)
	s.mockResource.SDKClientFactory.EXPECT().GetSystemClient().Return(mockSdkClient).AnyTimes()

	handler.config = &Config{
		DeleteNamespaceDeleteActivityRPS:                    dynamicconfig.GetIntPropertyFn(22),
		DeleteNamespacePageSize:                             dynamicconfig.GetIntPropertyFn(8),
		DeleteNamespacePagesPerExecution:                    dynamicconfig.GetIntPropertyFn(78),
		DeleteNamespaceConcurrentDeleteExecutionsActivities: dynamicconfig.GetIntPropertyFn(3),
		DeleteNamespaceNamespaceDeleteDelay:                 dynamicconfig.GetDurationPropertyFn(22 * time.Hour),
	}

	// Start workflow failed.
	mockSdkClient.EXPECT().ExecuteWorkflow(gomock.Any(), gomock.Any(), "temporal-sys-delete-namespace-workflow", gomock.Any()).Return(nil, errors.New("start failed"))
	resp, err = handler.DeleteNamespace(ctx, &operatorservice.DeleteNamespaceRequest{
		Namespace: "test-namespace",
	})
	s.Error(err)
	s.Equal("Unable to start temporal-sys-delete-namespace-workflow workflow: start failed.", err.Error())
	s.Nil(resp)

	// Workflow failed.
	mockRun := mocksdk.NewMockWorkflowRun(s.controller)
	mockRun.EXPECT().Get(gomock.Any(), gomock.Any()).Return(errors.New("workflow failed"))
	const RunId = "9a9f668a-58b1-427e-bed6-bf1401049f7d"
	mockRun.EXPECT().GetRunID().Return(RunId)
	mockRun.EXPECT().GetID().Return("test-workflow-id")
	mockSdkClient.EXPECT().ExecuteWorkflow(gomock.Any(), gomock.Any(), "temporal-sys-delete-namespace-workflow", gomock.Any()).Return(mockRun, nil)
	resp, err = handler.DeleteNamespace(ctx, &operatorservice.DeleteNamespaceRequest{
		Namespace: "test-namespace",
	})
	s.Error(err)
	var sysWfErr *serviceerror.SystemWorkflow
	s.ErrorAs(err, &sysWfErr)
	s.Equal(RunId, sysWfErr.WorkflowExecution.RunId)
	s.Equal(fmt.Sprintf("System Workflow with WorkflowId test-workflow-id and RunId %s returned an error: workflow failed", RunId), err.Error())
	s.Nil(resp)

	// Workflow failed because of validation error (an attempt to delete system namespace).
	mockRun2 := mocksdk.NewMockWorkflowRun(s.controller)
	mockRun2.EXPECT().Get(gomock.Any(), gomock.Any()).Return(delnserrors.NewFailedPrecondition("unable to delete system namespace", nil))
	mockRun2.EXPECT().GetRunID().Return(RunId)
	mockRun2.EXPECT().GetID().Return("test-workflow-id")
	mockSdkClient.EXPECT().ExecuteWorkflow(gomock.Any(), gomock.Any(), "temporal-sys-delete-namespace-workflow", gomock.Any()).Return(mockRun2, nil)
	resp, err = handler.DeleteNamespace(ctx, &operatorservice.DeleteNamespaceRequest{
		Namespace: "temporal-system",
	})
	s.Error(err)
	var failedPreconditionErr *serviceerror.FailedPrecondition
	s.ErrorAs(err, &failedPreconditionErr)
	s.Equal("unable to delete system namespace", failedPreconditionErr.Error())
	s.Nil(resp)

	// Workflow failed because of validation error (an attempt to delete system namespace).
	mockRun3 := mocksdk.NewMockWorkflowRun(s.controller)
	mockRun3.EXPECT().Get(gomock.Any(), gomock.Any()).Return(delnserrors.NewInvalidArgument("only one of namespace or namespace ID must be set", nil))
	mockRun3.EXPECT().GetRunID().Return(RunId)
	mockRun3.EXPECT().GetID().Return("test-workflow-id")
	mockSdkClient.EXPECT().ExecuteWorkflow(gomock.Any(), gomock.Any(), "temporal-sys-delete-namespace-workflow", gomock.Any()).Return(mockRun3, nil)
	resp, err = handler.DeleteNamespace(ctx, &operatorservice.DeleteNamespaceRequest{
		Namespace:   "temporal-system",
		NamespaceId: "c13c01a7-3887-4eda-ba4b-9a07a6359e7e",
	})
	s.Error(err)
	var invalidArgErr *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgErr)
	s.Equal("only one of namespace or namespace ID must be set", invalidArgErr.Error())
	s.Nil(resp)

	// Success case.
	mockRun.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, valuePtr any) error {
		wfResult := valuePtr.(*deletenamespace.DeleteNamespaceWorkflowResult)
		wfResult.DeletedNamespace = "test-namespace-deleted-ka2te"
		wfResult.DeletedNamespaceID = "c13c01a7-3887-4eda-ba4b-9a07a6359e7e"
		return nil
	})
	mockSdkClient.EXPECT().ExecuteWorkflow(gomock.Any(), gomock.Any(), "temporal-sys-delete-namespace-workflow", gomock.Any()).Return(mockRun, nil)

	resp, err = handler.DeleteNamespace(ctx, &operatorservice.DeleteNamespaceRequest{
		Namespace: "test-namespace",
	})
	s.NoError(err)
	s.NotNil(resp)
	s.Equal("test-namespace-deleted-ka2te", resp.DeletedNamespace)

	// Success case with id.
	mockRun.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, valuePtr any) error {
		wfResult := valuePtr.(*deletenamespace.DeleteNamespaceWorkflowResult)
		wfResult.DeletedNamespace = "test-namespace-deleted-ka2te"
		wfResult.DeletedNamespaceID = "c13c01a7-3887-4eda-ba4b-9a07a6359e7e"
		return nil
	})
	mockSdkClient.EXPECT().ExecuteWorkflow(gomock.Any(), gomock.Any(), "temporal-sys-delete-namespace-workflow", gomock.Any()).Return(mockRun, nil)

	resp, err = handler.DeleteNamespace(ctx, &operatorservice.DeleteNamespaceRequest{
		NamespaceId: "c13c01a7-3887-4eda-ba4b-9a07a6359e7e",
	})
	s.NoError(err)
	s.NotNil(resp)
	s.Equal("test-namespace-deleted-ka2te", resp.DeletedNamespace)
}

func (s *operatorHandlerSuite) Test_RemoveRemoteCluster_Success() {
	var clusterName = "cluster"
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{
		clusterName: {ClusterID: "cluster-id", Enabled: true, ReplicationEnabled: true},
	})
	s.mockResource.NamespaceCache.EXPECT().GetAllNamespaces().Return(nil)
	s.mockResource.ClusterMetadataMgr.EXPECT().DeleteClusterMetadata(
		gomock.Any(),
		&persistence.DeleteClusterMetadataRequest{ClusterName: clusterName},
	).Return(nil)

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &operatorservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	s.NoError(err)
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.Equal(remoteClusterOutcomeSucceeded, details["outcome"])
	s.Equal(remoteClusterMutationRemoved, details["mutation"])
	s.Equal("cluster-id", details["remote_cluster_id"])
}

func (s *operatorHandlerSuite) Test_RemoveRemoteCluster_Error() {
	var clusterName = "cluster"
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(false)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{clusterName: {}})
	s.mockResource.NamespaceCache.EXPECT().GetAllNamespaces().Return(nil)
	s.mockResource.ClusterMetadataMgr.EXPECT().DeleteClusterMetadata(
		gomock.Any(),
		&persistence.DeleteClusterMetadataRequest{ClusterName: clusterName},
	).Return(fmt.Errorf("test error"))

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &operatorservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	s.Error(err)
	s.Empty(eventLogger.records)
}

func (s *operatorHandlerSuite) Test_RemoveRemoteCluster_PanicEmitsFailure() {
	clusterName := "cluster"
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().DoAndReturn(func() map[string]cluster.ClusterInformation {
		panic("test panic")
	})

	_, err := s.handler.RemoveRemoteCluster(
		context.Background(),
		&operatorservice.RemoveRemoteClusterRequest{ClusterName: clusterName},
	)
	s.Require().Error(err)
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.Equal(remoteClusterOutcomeFailed, details["outcome"])
	s.Equal("Internal", details["error_code"])
}

func (s *operatorHandlerSuite) Test_RemoveRemoteCluster_EventEmissionPanicCaptured() {
	clusterName := "cluster"
	s.handler.eventLogger = &panicRemoteClusterEventLogger{}
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().DoAndReturn(func() map[string]cluster.ClusterInformation {
		panic("handler panic")
	})

	_, err := s.handler.RemoveRemoteCluster(
		context.Background(),
		&operatorservice.RemoveRemoteClusterRequest{ClusterName: clusterName},
	)
	s.Require().Error(err)
	s.Contains(err.Error(), "event logger panic")
}

func (s *operatorHandlerSuite) Test_RemoveRemoteCluster_BlockedByGlobalNamespace() {
	var clusterName = "cluster"
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	// The namespace lists both the current cluster and the cluster being
	// removed, so removing clusterName would sever a link the current cluster
	// relies on -> blocked.
	globalNS := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "global-ns"},
		nil,
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: s.currentClusterName,
			Clusters:          []string{s.currentClusterName, clusterName},
		},
		1,
	)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{clusterName: {}})
	s.mockResource.NamespaceCache.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{globalNS})

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &operatorservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	var failedPrecondition *serviceerror.FailedPrecondition
	s.Require().ErrorAs(err, &failedPrecondition)
	s.Contains(err.Error(), "global-ns")
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.Equal(remoteClusterOutcomeFailed, details["outcome"])
	s.NotNil(details["cached_before"])
	s.NotContains(details, "persistence_request")
}

// Test_RemoveRemoteCluster_OrphanedNamespaceDoesNotBlock covers the case that
// motivated adding the current-cluster membership check: the local registry
// holds a stale copy of a global namespace that references clusterName but that
// the current cluster is no longer a member of (e.g. left behind after a
// namespace migration re-homed the namespace). Removing clusterName cannot
// strand any replication the current cluster performs, so it must be allowed.
func (s *operatorHandlerSuite) Test_RemoveRemoteCluster_OrphanedNamespaceDoesNotBlock() {
	var clusterName = "cluster"
	orphanedNS := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "orphaned-ns"},
		nil,
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: "other",
			// References clusterName but NOT s.currentClusterName.
			Clusters: []string{"other", clusterName},
		},
		1,
	)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{clusterName: {}})
	s.mockResource.NamespaceCache.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{orphanedNS})
	s.mockResource.ClusterMetadataMgr.EXPECT().DeleteClusterMetadata(
		gomock.Any(),
		&persistence.DeleteClusterMetadataRequest{ClusterName: clusterName},
	).Return(nil)

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &operatorservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	s.NoError(err)
}

// Test_RemoveRemoteCluster_UnrelatedNamespaceDoesNotBlock covers the other half
// of the conjunction: the current cluster participates in a multi-cluster
// namespace, but that namespace does not involve the cluster being removed, so
// removing it endangers nothing.
func (s *operatorHandlerSuite) Test_RemoveRemoteCluster_UnrelatedNamespaceDoesNotBlock() {
	var clusterName = "cluster"
	unrelatedNS := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "unrelated-ns"},
		nil,
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: s.currentClusterName,
			// Includes the current cluster but NOT clusterName.
			Clusters: []string{s.currentClusterName, "another-cluster"},
		},
		1,
	)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{clusterName: {}})
	s.mockResource.NamespaceCache.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{unrelatedNS})
	s.mockResource.ClusterMetadataMgr.EXPECT().DeleteClusterMetadata(
		gomock.Any(),
		&persistence.DeleteClusterMetadataRequest{ClusterName: clusterName},
	).Return(nil)

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &operatorservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	s.NoError(err)
}

func (s *operatorHandlerSuite) Test_RemoveRemoteCluster_DeletedNamespaceDoesNotBlock() {
	var clusterName = "cluster"
	deletedNS := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{
			Name:  "deleted-ns",
			State: enumspb.NAMESPACE_STATE_DELETED,
		},
		nil,
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: "other",
			Clusters:          []string{"other", clusterName},
		},
		1,
	)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{clusterName: {}})
	s.mockResource.NamespaceCache.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{deletedNS})
	s.mockResource.ClusterMetadataMgr.EXPECT().DeleteClusterMetadata(
		gomock.Any(),
		&persistence.DeleteClusterMetadataRequest{ClusterName: clusterName},
	).Return(nil)

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &operatorservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	s.NoError(err)
}

func (s *operatorHandlerSuite) Test_RemoveRemoteCluster_LocalNamespaceDoesNotBlock() {
	var clusterName = "cluster"
	localNS := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "temporal-system"},
		nil,
		clusterName,
	)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{clusterName: {}})
	s.mockResource.NamespaceCache.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{localNS})
	s.mockResource.ClusterMetadataMgr.EXPECT().DeleteClusterMetadata(
		gomock.Any(),
		&persistence.DeleteClusterMetadataRequest{ClusterName: clusterName},
	).Return(nil)

	_, err := s.handler.RemoveRemoteCluster(context.Background(), &operatorservice.RemoveRemoteClusterRequest{ClusterName: clusterName})
	s.NoError(err)
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_RecordFound_Success() {
	var rpcAddress = uuid.NewString()
	var httpAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()
	var recordVersion int64 = 5

	s.mockResource.ClusterMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			HttpAddress:              httpAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	s.mockResource.ClusterMetadataMgr.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		&persistence.GetClusterMetadataResponse{
			Version: recordVersion,
		}, nil)
	s.mockResource.ClusterMetadataMgr.EXPECT().SaveClusterMetadata(gomock.Any(), &persistence.SaveClusterMetadataRequest{
		ClusterMetadata: &persistencespb.ClusterMetadata{
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			ClusterId:                clusterID,
			ClusterAddress:           rpcAddress,
			HttpAddress:              httpAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		},
		Version: recordVersion,
	}).Return(true, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{
		FrontendAddress: rpcAddress,
	})
	s.NoError(err)
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_RecordNotFound_Success() {
	var rpcAddress = uuid.NewString()
	var httpAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)

	s.mockResource.ClusterMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			HttpAddress:              httpAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	s.mockResource.ClusterMetadataMgr.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		nil,
		serviceerror.NewNotFound("expected empty result"),
	)
	s.mockResource.ClusterMetadataMgr.EXPECT().SaveClusterMetadata(gomock.Any(), &persistence.SaveClusterMetadataRequest{
		ClusterMetadata: &persistencespb.ClusterMetadata{
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			ClusterId:                clusterID,
			ClusterAddress:           rpcAddress,
			HttpAddress:              httpAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		},
		Version: 0,
	}).Return(true, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{
		FrontendAddress: rpcAddress,
	})
	s.NoError(err)
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.Equal(remoteClusterOutcomeSucceeded, details["outcome"])
	s.Equal(remoteClusterMutationCreated, details["mutation"])
	s.Equal(remoteClusterTransitionInitializedDisabled, details["requested_connection_transition"])
	s.Equal(remoteClusterTransitionInitializedDisabled, details["requested_replication_transition"])
	s.Nil(details["persisted_before"])
	s.NotNil(details["persistence_request"])
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_ClusterNameConflict() {
	var rpcAddress = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              s.mockResource.ClusterMetadata.GetCurrentClusterName(),
			HistoryShardCount:        0,
			FailoverVersionIncrement: 0,
			InitialFailoverVersion:   0,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_FailoverVersionIncrementMismatch() {
	var rpcAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockResource.ClusterMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(1))
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        0,
			FailoverVersionIncrement: 0,
			InitialFailoverVersion:   0,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_ShardCount_Invalid() {
	var rpcAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockResource.ClusterMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(0))
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        5,
			FailoverVersionIncrement: 0,
			InitialFailoverVersion:   0,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_ShardCount_Multiple() {
	var rpcAddress = uuid.NewString()
	var httpAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()
	var recordVersion int64 = 5

	s.mockResource.ClusterMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        16,
			HttpAddress:              httpAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	s.mockResource.ClusterMetadataMgr.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		&persistence.GetClusterMetadataResponse{
			Version: recordVersion,
		}, nil)
	s.mockResource.ClusterMetadataMgr.EXPECT().SaveClusterMetadata(gomock.Any(), &persistence.SaveClusterMetadataRequest{
		ClusterMetadata: &persistencespb.ClusterMetadata{
			ClusterName:              clusterName,
			HistoryShardCount:        16,
			ClusterId:                clusterID,
			ClusterAddress:           rpcAddress,
			HttpAddress:              httpAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		},
		Version: recordVersion,
	}).Return(true, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{
		FrontendAddress: rpcAddress,
	})
	s.NoError(err)
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_GlobalNamespaceDisabled() {
	var rpcAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockResource.ClusterMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(0))
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			FailoverVersionIncrement: 0,
			InitialFailoverVersion:   0,
			IsGlobalNamespaceEnabled: false,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_InitialFailoverVersionConflict() {
	var rpcAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockResource.ClusterMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(0))
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{
		uuid.NewString(): {InitialFailoverVersion: 0},
	})
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			FailoverVersionIncrement: 0,
			InitialFailoverVersion:   0,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_ShardCountZero() {
	var rpcAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockResource.ClusterMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10))
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        0,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Require().Error(err)
	var invalidArg *serviceerror.InvalidArgument
	s.Require().ErrorAs(err, &invalidArg)
	s.Contains(err.Error(), "HistoryShardCount must be positive")
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_ValidationError_EmptyRPCAddressWhenEnabled() {
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockResource.ClusterMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout("", gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{
		FrontendAddress:               "",
		EnableRemoteClusterConnection: true,
	})
	s.Require().Error(err)
	var invalidArg *serviceerror.InvalidArgument
	s.Require().ErrorAs(err, &invalidArg)
	s.Contains(err.Error(), "RPCAddress must not be empty when Enabled=true")
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_DescribeCluster_Error() {
	var rpcAddress = uuid.NewString()
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)

	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		nil,
		fmt.Errorf("test error"),
	)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.Equal(remoteClusterOutcomeFailed, details["outcome"])
	s.Equal("Unavailable", details["error_code"])
	s.NotContains(details, "persisted_before")
	s.NotContains(details, "persistence_request")
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_PanicEmitsFailure() {
	rpcAddress := uuid.NewString()
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(
		gomock.Any(),
		&adminservice.DescribeClusterRequest{},
	).DoAndReturn(func(context.Context, *adminservice.DescribeClusterRequest, ...grpc.CallOption) (*adminservice.DescribeClusterResponse, error) {
		panic("test panic")
	})

	_, err := s.handler.AddOrUpdateRemoteCluster(
		context.Background(),
		&operatorservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress},
	)
	s.Require().Error(err)
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.Equal(remoteClusterOutcomeFailed, details["outcome"])
	s.Equal("Internal", details["error_code"])
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_EventEmissionPanicCaptured() {
	rpcAddress := uuid.NewString()
	s.handler.eventLogger = &panicRemoteClusterEventLogger{}
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(
		gomock.Any(),
		&adminservice.DescribeClusterRequest{},
	).DoAndReturn(func(context.Context, *adminservice.DescribeClusterRequest, ...grpc.CallOption) (*adminservice.DescribeClusterResponse, error) {
		panic("handler panic")
	})

	_, err := s.handler.AddOrUpdateRemoteCluster(
		context.Background(),
		&operatorservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress},
	)
	s.Require().Error(err)
	s.Contains(err.Error(), "event logger panic")
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_GetClusterMetadata_Error() {
	var rpcAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)

	s.mockResource.ClusterMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	s.mockResource.ClusterMetadataMgr.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		nil,
		fmt.Errorf("test error"),
	)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: rpcAddress})
	s.Error(err)
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.NotContains(details, "persisted_before")
	s.NotContains(details, "persistence_request")
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_SaveClusterMetadata_Error() {
	var rpcAddress = uuid.NewString()
	var httpAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()

	s.mockResource.ClusterMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			HttpAddress:              httpAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	s.mockResource.ClusterMetadataMgr.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		nil,
		serviceerror.NewNotFound("expected empty result"),
	)
	s.mockResource.ClusterMetadataMgr.EXPECT().SaveClusterMetadata(gomock.Any(), &persistence.SaveClusterMetadataRequest{
		ClusterMetadata: &persistencespb.ClusterMetadata{
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			ClusterId:                clusterID,
			ClusterAddress:           rpcAddress,
			HttpAddress:              httpAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		},
		Version: 0,
	}).Return(false, fmt.Errorf("test error"))
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{
		FrontendAddress: rpcAddress,
	})
	s.Error(err)
}

func (s *operatorHandlerSuite) Test_AddOrUpdateRemoteCluster_SaveClusterMetadata_NotApplied_Error() {
	var rpcAddress = uuid.NewString()
	var httpAddress = uuid.NewString()
	var clusterName = uuid.NewString()
	var clusterID = uuid.NewString()
	eventLogger := &captureRemoteClusterEventLogger{}
	s.handler.eventLogger = eventLogger
	s.handler.config.EmitNamespaceLifecycleEvents = dynamicconfig.GetBoolPropertyFn(true)

	s.mockResource.ClusterMetadata.EXPECT().GetFailoverVersionIncrement().Return(int64(10)).Times(2)
	s.mockResource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(make(map[string]cluster.ClusterInformation))
	s.mockResource.ClientFactory.EXPECT().NewRemoteAdminClientWithTimeout(rpcAddress, gomock.Any(), gomock.Any()).Return(
		s.mockResource.RemoteAdminClient,
	)
	s.mockResource.RemoteAdminClient.EXPECT().DescribeCluster(gomock.Any(), &adminservice.DescribeClusterRequest{}).Return(
		&adminservice.DescribeClusterResponse{
			ClusterId:                clusterID,
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			HttpAddress:              httpAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		}, nil)
	s.mockResource.ClusterMetadataMgr.EXPECT().GetClusterMetadata(gomock.Any(), &persistence.GetClusterMetadataRequest{ClusterName: clusterName}).Return(
		nil,
		serviceerror.NewNotFound("expected empty result"),
	)
	s.mockResource.ClusterMetadataMgr.EXPECT().SaveClusterMetadata(gomock.Any(), &persistence.SaveClusterMetadataRequest{
		ClusterMetadata: &persistencespb.ClusterMetadata{
			ClusterName:              clusterName,
			HistoryShardCount:        4,
			ClusterId:                clusterID,
			ClusterAddress:           rpcAddress,
			HttpAddress:              httpAddress,
			FailoverVersionIncrement: 10,
			InitialFailoverVersion:   1,
			IsGlobalNamespaceEnabled: true,
		},
		Version: 0,
	}).Return(false, nil)
	_, err := s.handler.AddOrUpdateRemoteCluster(context.Background(), &operatorservice.AddOrUpdateRemoteClusterRequest{
		FrontendAddress: rpcAddress,
	})
	s.Error(err)
	s.IsType(&serviceerror.InvalidArgument{}, err)
	_, details := remoteClusterEventValues(s.T(), eventLogger.records)
	s.Equal(remoteClusterMutationCreated, details["mutation"])
	s.NotNil(details["persistence_request"])
}

func (s *operatorHandlerSuite) TestSoftDeleteNamespace_NilRequest() {
	_, err := s.handler.SoftDeleteNamespace(context.Background(), nil)
	s.ErrorIs(err, errRequestNotSet)
}

func (s *operatorHandlerSuite) TestSoftDeleteNamespace_Disabled() {
	s.handler.config.EnableNamespaceSoftDelete = dynamicconfig.GetBoolPropertyFn(false)

	_, err := s.handler.SoftDeleteNamespace(context.Background(), &operatorservice.SoftDeleteNamespaceRequest{Namespace: "ns"})
	s.ErrorIs(err, errNamespaceSoftDeleteNotAllowed)
}

func (s *operatorHandlerSuite) TestSoftDeleteNamespace_ReturnsHandlerError() {
	s.handler.config.EnableNamespaceSoftDelete = dynamicconfig.GetBoolPropertyFn(true)
	s.mockResource.MetadataMgr.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{}, nil)
	s.mockResource.MetadataMgr.EXPECT().GetNamespace(gomock.Any(), &persistence.GetNamespaceRequest{Name: "ns"}).
		Return(nil, serviceerror.NewNamespaceNotFound("ns"))

	_, err := s.handler.SoftDeleteNamespace(context.Background(), &operatorservice.SoftDeleteNamespaceRequest{Namespace: "ns"})
	var notFound *serviceerror.NamespaceNotFound
	s.ErrorAs(err, &notFound)
}

func (s *operatorHandlerSuite) newAuthInterceptor(authorizer authorization.Authorizer) *authorization.Interceptor {
	return authorization.NewInterceptor(
		nil,
		authorizer,
		metrics.NoopMetricsHandler,
		s.mockResource.Logger,
		nil,
		nil,
		"",
		"",
		dynamicconfig.GetBoolPropertyFn(false),
		nil,
		nil,
		nil,
	)
}

func contextWithClaims(claims *authorization.Claims) context.Context {
	return context.WithValue(context.Background(), authorization.MappedClaims, claims)
}

var (
	testNamespaceAdminClaims = &authorization.Claims{
		Namespaces: map[string]authorization.Role{testNamespace: authorization.RoleAdmin},
	}
	testSystemAdminClaims = &authorization.Claims{System: authorization.RoleAdmin}
)

func (s *operatorHandlerSuite) Test_AddSearchAttributes_ElasticsearchClusterLevelAuthorization() {
	// Each subtest gets a new handler (see Run), so the default authorizer is set in each of them.
	useDefaultAuthorizer := func() {
		s.handler.authInterceptor = s.newAuthInterceptor(authorization.NewDefaultAuthorizer())
	}
	request := &operatorservice.AddSearchAttributesRequest{
		SearchAttributes: map[string]enumspb.IndexedValueType{"CustomAttr": enumspb.INDEXED_VALUE_TYPE_KEYWORD},
		Namespace:        testNamespace,
	}

	for name, ctx := range map[string]context.Context{
		"namespace admin": contextWithClaims(testNamespaceAdminClaims),
		"no claims":       context.Background(),
	} {
		s.Run(name+" cannot add search attributes to the whole cluster", func() {
			useDefaultAuthorizer()
			s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName})
			// Nothing else is called: the request is rejected before any change.
			resp, err := s.handler.AddSearchAttributes(ctx, request)
			s.Nil(resp)
			var permissionDeniedErr *serviceerror.PermissionDenied
			s.Require().ErrorAs(err, &permissionDeniedErr)
		})
	}

	s.Run("system admin can add search attributes to the whole cluster", func() {
		useDefaultAuthorizer()
		saTypeMap := searchattribute.TestEsNameTypeMap()
		s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName})
		s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName)
		s.mockResource.SearchAttributesManager.EXPECT().
			GetSearchAttributes(testIndexName, true).
			Return(saTypeMap, nil)
		s.mockResource.ClientFactory.EXPECT().
			NewLocalFrontendClientWithTimeout(gomock.Any(), gomock.Any()).
			Return(nil, s.mockResource.GetFrontendClient(), nil)
		s.mockResource.FrontendClient.EXPECT().
			DescribeNamespace(gomock.Any(), &workflowservice.DescribeNamespaceRequest{Namespace: testNamespace}).
			Return(&workflowservice.DescribeNamespaceResponse{Config: &namespacepb.NamespaceConfig{}}, nil)
		s.mockResource.VisibilityManager.EXPECT().
			AddSearchAttributes(gomock.Any(), &manager.AddSearchAttributesRequest{
				SearchAttributes: request.GetSearchAttributes(),
			}).
			Return(nil)
		expectedCustomSearchAttributes := util.CloneMapNonNil(saTypeMap.Custom())
		maps.Copy(expectedCustomSearchAttributes, request.GetSearchAttributes())
		s.mockResource.SearchAttributesManager.EXPECT().
			SaveSearchAttributes(gomock.Any(), testIndexName, expectedCustomSearchAttributes).
			Return(nil)

		_, err := s.handler.AddSearchAttributes(contextWithClaims(testSystemAdminClaims), request)
		s.Require().NoError(err)
	})

	s.Run("namespace admin can add namespace aliases", func() {
		useDefaultAuthorizer()
		s.handler.config.EnableElasticsearchNamespaceSearchAttributeAliases = func() bool { return true }
		s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName})
		s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName)
		s.mockResource.SearchAttributesManager.EXPECT().
			GetSearchAttributes(testIndexName, true).
			Return(esTypeMapWithPreallocatedFields(), nil)
		s.mockResource.ClientFactory.EXPECT().
			NewLocalFrontendClientWithTimeout(gomock.Any(), gomock.Any()).
			Return(nil, s.mockResource.GetFrontendClient(), nil).AnyTimes()
		s.mockResource.FrontendClient.EXPECT().
			DescribeNamespace(gomock.Any(), &workflowservice.DescribeNamespaceRequest{Namespace: testNamespace}).
			Return(&workflowservice.DescribeNamespaceResponse{Config: &namespacepb.NamespaceConfig{}}, nil)
		s.mockResource.FrontendClient.EXPECT().
			UpdateNamespace(gomock.Any(), gomock.Any()).
			Return(&workflowservice.UpdateNamespaceResponse{}, nil)

		_, err := s.handler.AddSearchAttributes(contextWithClaims(testNamespaceAdminClaims), request)
		s.Require().NoError(err)
	})
}

func (s *operatorHandlerSuite) Test_RemoveSearchAttributes_ElasticsearchClusterLevelAuthorization() {
	saTypeMap := esTypeMapWithPreallocatedFields()
	// Each subtest gets a new handler (see Run), so the default authorizer is set in each of them.
	useDefaultAuthorizer := func() {
		s.handler.authInterceptor = s.newAuthInterceptor(authorization.NewDefaultAuthorizer())
	}
	var permissionDeniedErr *serviceerror.PermissionDenied

	s.Run("namespace admin cannot remove search attributes from the whole cluster without a namespace", func() {
		useDefaultAuthorizer()
		s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName})
		// Nothing else is called: the request is rejected before any change.
		resp, err := s.handler.RemoveSearchAttributes(
			contextWithClaims(testNamespaceAdminClaims),
			&operatorservice.RemoveSearchAttributesRequest{SearchAttributes: []string{"CustomKeywordField"}},
		)
		s.Nil(resp)
		s.Require().ErrorAs(err, &permissionDeniedErr)
	})

	s.Run("namespace admin cannot remove search attributes from the whole cluster with a namespace", func() {
		useDefaultAuthorizer()
		s.expectNamespaceAliasesForRemove(saTypeMap)
		// Nothing is changed: neither the alias nor cluster metadata.
		resp, err := s.handler.RemoveSearchAttributes(
			contextWithClaims(testNamespaceAdminClaims),
			&operatorservice.RemoveSearchAttributesRequest{
				SearchAttributes: []string{"NewAttr", "CustomKeywordField"},
				Namespace:        testNamespace,
			},
		)
		s.Nil(resp)
		s.Require().ErrorAs(err, &permissionDeniedErr)
	})

	s.Run("namespace admin can remove namespace aliases", func() {
		useDefaultAuthorizer()
		s.expectNamespaceAliasesForRemove(saTypeMap)
		s.expectRemoveNewAttrAlias()
		_, err := s.handler.RemoveSearchAttributes(
			contextWithClaims(testNamespaceAdminClaims),
			&operatorservice.RemoveSearchAttributesRequest{
				SearchAttributes: []string{"NewAttr"},
				Namespace:        testNamespace,
			},
		)
		s.Require().NoError(err)
	})

	s.Run("system admin can remove search attributes from the whole cluster with a namespace", func() {
		useDefaultAuthorizer()
		s.expectNamespaceAliasesForRemove(saTypeMap)
		s.expectRemoveNewAttrAlias()
		s.expectRemoveClusterLevelCustomKeywordField(saTypeMap)
		_, err := s.handler.RemoveSearchAttributes(
			contextWithClaims(testSystemAdminClaims),
			&operatorservice.RemoveSearchAttributesRequest{
				SearchAttributes: []string{"NewAttr", "CustomKeywordField"},
				Namespace:        testNamespace,
			},
		)
		s.Require().NoError(err)
	})

	s.Run("system admin can remove search attributes from the whole cluster without a namespace", func() {
		useDefaultAuthorizer()
		s.mockResource.VisibilityManager.EXPECT().GetStoreNames().Return([]string{esconfig.PersistenceName})
		s.mockResource.VisibilityManager.EXPECT().GetIndexName().Return(testIndexName).AnyTimes()
		s.mockResource.SearchAttributesManager.EXPECT().
			GetSearchAttributes(testIndexName, true).
			Return(saTypeMap, nil)
		s.expectRemoveClusterLevelCustomKeywordField(saTypeMap)
		_, err := s.handler.RemoveSearchAttributes(
			contextWithClaims(testSystemAdminClaims),
			&operatorservice.RemoveSearchAttributesRequest{SearchAttributes: []string{"CustomKeywordField"}},
		)
		s.Require().NoError(err)
	})
}
