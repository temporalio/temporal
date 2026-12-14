package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/olivere/elastic/v7"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/debug"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/client"
	"go.temporal.io/server/common/persistence/visibility/store/query"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/testing/protorequire"
	"go.uber.org/mock/gomock"
)

type (
	ESVisibilitySuite struct {
		suite.Suite
		// override suite.Suite.Assertions with require.Assertions; this means that s.NotNil(nil) will stop the test, not merely log an error
		*require.Assertions
		protorequire.ProtoAssertions
		controller                         *gomock.Controller
		visibilityStore                    *VisibilityStore
		mockESClient                       *client.MockClient
		mockProcessor                      *MockProcessor
		mockMetricsHandler                 *metrics.MockHandler
		mockSearchAttributesMapperProvider *searchattribute.MockMapperProvider
		mockNamespaceRegistry              *namespace.MockRegistry
		chasmRegistry                      *chasm.Registry
	}

	// Test component for CHASM visibility tests
	testChasmComponent struct {
		chasm.UnimplementedComponent
	}
)

var (
	testIndex        = "test-index"
	testNamespace    = namespace.Name("test-namespace")
	testNamespaceID  = namespace.ID("bfd5c907-f899-4baf-a7b2-2ab85e623ebd")
	testNSDivision   = "hidden-stuff"
	testPageSize     = 5
	testEarliestTime = time.Unix(0, 1547596872371000000).UTC()
	testLatestTime   = time.Unix(0, 2547596872371000000).UTC()
	testWorkflowType = "test-wf-type"
	testWorkflowID   = "test-wid"
	testRunID        = "test-rid"
	testStatus       = enumspb.WORKFLOW_EXECUTION_STATUS_FAILED

	testSearchResult = &elastic.SearchResult{
		Hits: &elastic.SearchHits{},
	}
	errTestESSearch = errors.New("ES error")

	filterOpen              = fmt.Sprintf("map[term:map[ExecutionStatus:%s]", enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)
	filterCloseRE           = fmt.Sprintf(`must_not:\[?map\[term:map\[ExecutionStatus:%s\]\]`, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)
	filterByType            = fmt.Sprintf("map[term:map[WorkflowType:%s]", testWorkflowType)
	filterByWID             = fmt.Sprintf("map[term:map[WorkflowId:%s]", testWorkflowID)
	filterByExecutionStatus = fmt.Sprintf("map[term:map[ExecutionStatus:%s]", testStatus.String())
	filterByNSDivision      = fmt.Sprintf("map[term:map[TemporalNamespaceDivision:%s]", testNSDivision)

	namespaceDivisionExists = elastic.NewExistsQuery(sadefs.TemporalNamespaceDivision)
	namespaceDivisionIsNull = newBoolQuery().MustNot(
		elastic.NewExistsQuery(sadefs.TemporalNamespaceDivision),
	)
)

func mustEncodeValue(val any, valueType enumspb.IndexedValueType) *commonpb.Payload {
	p, err := sadefs.EncodeValue(val, valueType)
	if err != nil {
		panic(fmt.Sprintf("failed to encode value %v: %v", val, err))
	}
	return p
}

func createTestRequest() *manager.ListWorkflowExecutionsRequest {
	return &manager.ListWorkflowExecutionsRequest{
		NamespaceID:       testNamespaceID,
		Namespace:         testNamespace,
		PageSize:          testPageSize,
		EarliestStartTime: testEarliestTime,
		LatestStartTime:   testLatestTime,
	}
}

func createTestRequestWithNSDivision() *manager.ListWorkflowExecutionsRequestV2 {
	return &manager.ListWorkflowExecutionsRequestV2{
		NamespaceID: testNamespaceID,
		Namespace:   testNamespace,
		PageSize:    testPageSize,
		Query: fmt.Sprintf("%s = '%s' AND %s = '%s'",
			sadefs.ExecutionStatus,
			enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			sadefs.TemporalNamespaceDivision,
			testNSDivision,
		),
	}
}

func TestESVisibilitySuite(t *testing.T) {
	suite.Run(t, new(ESVisibilitySuite))
}

func (s *ESVisibilitySuite) SetupTest() {
	// Have to define our overridden assertions in the test setup. If we did it earlier, s.T() will return nil
	s.Assertions = require.New(s.T())
	s.ProtoAssertions = protorequire.New(s.T())

	esProcessorAckTimeout := dynamicconfig.GetDurationPropertyFn(1 * time.Minute * debug.TimeoutMultiplier)
	visibilityDisableOrderByClause := dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
	visibilityEnableManualPagination := dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)

	s.controller = gomock.NewController(s.T())
	s.mockMetricsHandler = metrics.NewMockHandler(s.controller)
	s.mockMetricsHandler.EXPECT().WithTags(metrics.OperationTag(metrics.ElasticsearchVisibility)).Return(s.mockMetricsHandler).AnyTimes()
	s.mockMetricsHandler.EXPECT().WithTags(metrics.NamespaceTag(testNamespace.String())).Return(s.mockMetricsHandler).AnyTimes()
	s.mockProcessor = NewMockProcessor(s.controller)
	s.mockESClient = client.NewMockClient(s.controller)
	s.mockSearchAttributesMapperProvider = searchattribute.NewMockMapperProvider(s.controller)
	s.mockNamespaceRegistry = namespace.NewMockRegistry(s.controller)

	// Setup CHASM registry for tests
	library := chasm.NewMockLibrary(s.controller)
	library.EXPECT().Name().Return("TestLibrary").AnyTimes()
	rc := chasm.NewRegistrableComponent[*testChasmComponent](
		"TestComponent",
		chasm.WithSearchAttributes(
			chasm.NewSearchAttributeBool("ChasmCompleted", chasm.SearchAttributeFieldBool01),
			chasm.NewSearchAttributeKeyword("ChasmStatus", chasm.SearchAttributeFieldKeyword01),
			chasm.NewSearchAttributeInt("ChasmCount", chasm.SearchAttributeFieldInt01),
			chasm.NewSearchAttributeDouble("ChasmScore", chasm.SearchAttributeFieldDouble01),
			chasm.NewSearchAttributeDateTime("ChasmStartTime", chasm.SearchAttributeFieldDateTime01),
		),
	)
	library.EXPECT().Components().Return([]*chasm.RegistrableComponent{rc}).AnyTimes()
	library.EXPECT().Tasks().Return(nil).AnyTimes()
	library.EXPECT().NexusServices().Return(nil).AnyTimes()
	library.EXPECT().NexusServiceProcessors().Return(nil).AnyTimes()
	s.chasmRegistry = chasm.NewRegistry(log.NewNoopLogger())
	err := s.chasmRegistry.Register(library)
	s.NoError(err)

	s.visibilityStore = &VisibilityStore{
		esClient:                       s.mockESClient,
		index:                          testIndex,
		searchAttributesProvider:       searchattribute.NewTestEsProvider(),
		searchAttributesMapperProvider: s.mockSearchAttributesMapperProvider,
		namespaceRegistry:              s.mockNamespaceRegistry,
		chasmRegistry:                  s.chasmRegistry,
		processor:                      s.mockProcessor,
		processorAckTimeout:            esProcessorAckTimeout,
		disableOrderByClause:           visibilityDisableOrderByClause,
		enableManualPagination:         visibilityEnableManualPagination,
		metricsHandler:                 s.mockMetricsHandler,
		logger:                         log.NewNoopLogger(),
	}

	s.mockSearchAttributesMapperProvider.EXPECT().GetMapper(testNamespace).
		Return(&searchattribute.TestMapper{}, nil).AnyTimes()
}

func (s *ESVisibilitySuite) TearDownTest() {
	s.controller.Finish()
}

func (tc *testChasmComponent) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
}

func (s *ESVisibilitySuite) TestGetListFieldSorter() {

	// test defaultSorter is returned when fieldSorts is empty
	fieldSorts := make([]elastic.Sorter, 0)
	sorter, err := s.visibilityStore.GetListFieldSorter(fieldSorts)
	s.NoError(err)
	s.Equal(defaultSorter, sorter)

	// test passing non-empty fieldSorts
	testFieldSorts := []elastic.Sorter{elastic.NewFieldSort("_test"), elastic.NewFieldSort("_second_tes")}
	sorter, err = s.visibilityStore.GetListFieldSorter(testFieldSorts[:])
	expectedSorter := make([]elastic.Sorter, len(testFieldSorts)+1)
	expectedSorter[0] = testFieldSorts[0]
	expectedSorter[1] = testFieldSorts[1]
	expectedSorter[2] = elastic.NewFieldSort(sadefs.RunID).Desc()
	s.NoError(err)
	s.Equal(expectedSorter, sorter)

}

func (s *ESVisibilitySuite) TestBuildSearchParametersInternal() {
	request := &searchParametersInternal{
		NamespaceID:   testNamespaceID,
		NamespaceName: testNamespace,
		PageSize:      testPageSize,
	}

	matchNamespaceQuery := elastic.NewTermQuery(sadefs.NamespaceID, request.NamespaceID.String())
	matchNSDivision := newTermQuery(sadefs.TemporalNamespaceDivision, "hidden-stuff")

	var filterQuery elastic.Query

	// test for open
	request.Query = `WorkflowId="guid-2208"`
	filterQuery = newTermQuery(sadefs.WorkflowID, "guid-2208")
	boolQuery := newBoolQuery().Filter(
		matchNamespaceQuery,
		newBoolQuery().Filter(filterQuery).MustNot(namespaceDivisionExists),
	)
	queryConverter, err := s.visibilityStore.newQueryConverter(
		testNamespace,
		nil, // chasmMapper
		chasm.UnspecifiedArchetypeID,
	)
	s.NoError(err)
	p, err := s.visibilityStore.buildSearchParametersInternal(request, queryConverter)
	s.NoError(err)
	s.False(p.QueryTime.IsZero())
	p.QueryTime = time.Time{}
	s.Equal(&client.SearchParameters{
		Index:       testIndex,
		Query:       boolQuery,
		SearchAfter: nil,
		PageSize:    testPageSize,
		Sorter:      defaultSorter,
	}, p)
	request.Query = ""

	// test for open with namespace division
	request.Query = `WorkflowId="guid-2208" and TemporalNamespaceDivision="hidden-stuff"`
	// note namespace division appears in the filterQuery, not the boolQuery like the negative version
	filterQuery = newBoolQuery().Filter(newTermQuery(sadefs.WorkflowID, "guid-2208"), matchNSDivision)
	boolQuery = newBoolQuery().Filter(matchNamespaceQuery, filterQuery)
	queryConverter, err = s.visibilityStore.newQueryConverter(
		testNamespace,
		nil, // chasmMapper
		chasm.UnspecifiedArchetypeID,
	)
	s.NoError(err)
	p, err = s.visibilityStore.buildSearchParametersInternal(request, queryConverter)
	s.NoError(err)
	s.False(p.QueryTime.IsZero())
	p.QueryTime = time.Time{}
	s.Equal(&client.SearchParameters{
		Index:       testIndex,
		Query:       boolQuery,
		SearchAfter: nil,
		PageSize:    testPageSize,
		Sorter:      defaultSorter,
	}, p)
	request.Query = ""

	// test custom sort
	request.Query = `Order bY WorkflowId`
	boolQuery = newBoolQuery().Filter(matchNamespaceQuery, namespaceDivisionIsNull)
	s.mockMetricsHandler.EXPECT().WithTags(metrics.NamespaceTag(request.NamespaceName.String())).
		Return(s.mockMetricsHandler).AnyTimes()
	s.mockMetricsHandler.EXPECT().Counter(metrics.ElasticsearchCustomOrderByClauseCount.Name()).
		Return(metrics.NoopCounterMetricFunc)
	queryConverter, err = s.visibilityStore.newQueryConverter(
		testNamespace,
		nil, // chasmMapper
		chasm.UnspecifiedArchetypeID,
	)
	s.NoError(err)
	p, err = s.visibilityStore.buildSearchParametersInternal(request, queryConverter)
	s.NoError(err)
	s.False(p.QueryTime.IsZero())
	p.QueryTime = time.Time{}
	s.Equal(&client.SearchParameters{
		Index:       testIndex,
		Query:       boolQuery,
		SearchAfter: nil,
		PageSize:    testPageSize,
		Sorter: []elastic.Sorter{
			elastic.NewFieldSort(sadefs.WorkflowID).Asc().Missing("_last"),
			elastic.NewFieldSort(sadefs.RunID).Desc(),
		},
	}, p)
	request.Query = ""

	// test for wrong query
	request.Query = "invalid query"
	queryConverter, err = s.visibilityStore.newQueryConverter(
		testNamespace,
		nil, // chasmMapper
		chasm.UnspecifiedArchetypeID,
	)
	s.NoError(err)
	p, err = s.visibilityStore.buildSearchParametersInternal(request, queryConverter)
	s.Nil(p)
	s.Error(err)
	request.Query = ""
}

func (s *ESVisibilitySuite) TestBuildSearchParametersInternal_DisableOrderByClause() {
	request := &searchParametersInternal{
		NamespaceID:   testNamespaceID,
		NamespaceName: testNamespace,
		PageSize:      testPageSize,
	}

	matchNamespaceQuery := elastic.NewTermQuery(sadefs.NamespaceID, request.NamespaceID.String())

	// disable ORDER BY clause
	s.visibilityStore.disableOrderByClause = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)

	// test valid query
	request.Query = `WorkflowId="guid-2208"`
	filterQuery := newTermQuery(sadefs.WorkflowID, "guid-2208")
	boolQuery := newBoolQuery().Filter(
		matchNamespaceQuery,
		newBoolQuery().Filter(filterQuery).MustNot(namespaceDivisionExists),
	)
	queryConverter, err := s.visibilityStore.newQueryConverter(
		testNamespace,
		nil, // chasmMapper
		chasm.UnspecifiedArchetypeID,
	)
	s.NoError(err)
	p, err := s.visibilityStore.buildSearchParametersInternal(request, queryConverter)
	s.NoError(err)
	s.False(p.QueryTime.IsZero())
	p.QueryTime = time.Time{}
	s.Equal(&client.SearchParameters{
		Index:       testIndex,
		Query:       boolQuery,
		SearchAfter: nil,
		PageSize:    testPageSize,
		Sorter:      defaultSorter,
	}, p)
	request.Query = ""

	// test invalid query with ORDER BY
	request.Query = `ORDER BY WorkflowId`
	queryConverter, err = s.visibilityStore.newQueryConverter(
		testNamespace,
		nil, // chasmMapper
		chasm.UnspecifiedArchetypeID,
	)
	s.NoError(err)
	p, err = s.visibilityStore.buildSearchParametersInternal(request, queryConverter)
	s.Nil(p)
	s.Error(err)
	var invalidArgumentErr *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgumentErr)
	s.EqualError(err, "ORDER BY clause is not supported")
	request.Query = ""
}

func (s *ESVisibilitySuite) queryToJSON(q elastic.Query) string {
	m, err := q.Source()
	s.NoError(err)
	b, err := json.Marshal(m)
	s.NoError(err)
	return string(b)
}

func (s *ESVisibilitySuite) sorterToJSON(sorters []elastic.Sorter) string {
	var ms []any
	for _, sorter := range sorters {
		m, err := sorter.Source()
		s.NoError(err)
		ms = append(ms, m)
	}
	b, err := json.Marshal(ms)
	s.NoError(err)
	return string(b)
}

func (s *ESVisibilitySuite) Test_convertQuery() {
	namespaceIDQuery := elastic.NewTermQuery(sadefs.NamespaceID, testNamespaceID.String())

	testCases := []struct {
		name  string
		query string
		want  *esQueryParams
		err   string
	}{
		{
			name:  "empty",
			query: "",
			want: &esQueryParams{
				Query: newBoolQuery().Filter(
					namespaceIDQuery,
					namespaceDivisionIsNull,
				),
				Sorter:  []elastic.Sorter{},
				GroupBy: []string{},
			},
		},
		{
			name:  "one comparison",
			query: "WorkflowId = 'wid'",
			want: &esQueryParams{
				Query: newBoolQuery().Filter(
					namespaceIDQuery,
					newBoolQuery().
						Filter(newTermQuery(sadefs.WorkflowID, "wid")).
						MustNot(namespaceDivisionExists),
				),
				Sorter:  []elastic.Sorter{},
				GroupBy: []string{},
			},
		},
		{
			name:  "custom order by",
			query: "WorkflowId = 'wid' ORDER BY WorkflowId",
			want: &esQueryParams{
				Query: newBoolQuery().Filter(
					namespaceIDQuery,
					newBoolQuery().
						Filter(newTermQuery(sadefs.WorkflowID, "wid")).
						MustNot(namespaceDivisionExists),
				),
				Sorter:  []elastic.Sorter{elastic.NewFieldSort(sadefs.WorkflowID).Missing("_last")},
				GroupBy: []string{},
			},
		},
		{
			name:  "group by",
			query: "WorkflowId = 'wid' GROUP BY ExecutionStatus",
			want: &esQueryParams{
				Query: newBoolQuery().Filter(
					namespaceIDQuery,
					newBoolQuery().
						Filter(newTermQuery(sadefs.WorkflowID, "wid")).
						MustNot(namespaceDivisionExists),
				),
				Sorter:  []elastic.Sorter{},
				GroupBy: []string{sadefs.ExecutionStatus},
			},
		},
		{
			name:  "custom search attributes",
			query: "WorkflowId = 'wid' AND AliasForCustomKeywordField = 'foo' OR AliasForCustomIntField = 123 ORDER BY AliasForCustomKeywordField",
			want: &esQueryParams{
				Query: newBoolQuery().Filter(
					namespaceIDQuery,
					newBoolQuery().
						Filter(
							newBoolQuery().
								Should(
									newBoolQuery().Filter(
										newTermQuery(sadefs.WorkflowID, "wid"),
										newTermQuery("CustomKeywordField", "foo"),
									),
									newTermQuery("CustomIntField", int64(123)),
								),
						).
						MustNot(namespaceDivisionExists),
				),
				Sorter:  []elastic.Sorter{elastic.NewFieldSort("CustomKeywordField").Missing("_last")},
				GroupBy: []string{},
			},
		},
		{
			name:  "invalid query",
			query: "WorkflowId LIKE 'wid'",
			err:   query.NotSupportedErrMessage,
		},
		{
			name:  "invalid custom search attributes",
			query: "WorkflowId = 'wid' AND InvalidField = 'foo'",
			err:   query.InvalidSearchAttribute,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			queryConverter, err := s.visibilityStore.newQueryConverter(
				testNamespace,
				nil, // chasmMapper
				chasm.UnspecifiedArchetypeID,
			)
			s.NoError(err)

			got, err := s.visibilityStore.convertQuery(testNamespaceID, queryConverter, tc.query)
			if tc.err != "" {
				s.Error(err)
				s.ErrorContains(err, tc.err)
				var invalidArgumentErr *serviceerror.InvalidArgument
				s.ErrorAs(err, &invalidArgumentErr)
			} else {
				s.NoError(err)
				s.Equal(tc.want, got)
			}
		})
	}
}

// TestBuildSearchParametersInternal_QueryTimeFromPageToken verifies that NOW() is resolved against
// the query time stored in the page token, so that all pages of the same query use the same time.
func (s *ESVisibilitySuite) TestBuildSearchParametersInternal_QueryTimeFromPageToken() {
	queryTime := time.Date(2026, 3, 31, 17, 0, 0, 0, time.UTC)
	pageToken, err := s.visibilityStore.serializePageToken(&visibilityPageToken{QueryTime: &queryTime})
	s.NoError(err)

	buildParams := func(queryString string, nextPageToken []byte) *client.SearchParameters {
		queryConverter, err := s.visibilityStore.newQueryConverter(
			testNamespace,
			nil, // chasmMapper
			chasm.UnspecifiedArchetypeID,
		)
		s.NoError(err)
		p, err := s.visibilityStore.buildSearchParametersInternal(
			&searchParametersInternal{
				NamespaceID:   testNamespaceID,
				NamespaceName: testNamespace,
				PageSize:      testPageSize,
				Query:         queryString,
				NextPageToken: nextPageToken,
			},
			queryConverter,
		)
		s.NoError(err)
		return p
	}

	p := buildParams("StartTime > NOW() - '5h'", pageToken)
	s.Equal(queryTime, p.QueryTime)

	expected := buildParams("StartTime > '2026-03-31T12:00:00Z'", nil)
	s.Equal(expected.Query, p.Query)
}

func (s *ESVisibilitySuite) TestGetListWorkflowExecutionsResponse() {
	// test for empty hits
	searchResult := &elastic.SearchResult{
		Hits: &elastic.SearchHits{
			TotalHits: &elastic.TotalHits{},
		}}
	queryTime := time.Date(2026, 3, 31, 17, 0, 0, 0, time.UTC)
	resp, err := s.visibilityStore.GetListWorkflowExecutionsResponse(searchResult, 1, nil, queryTime, nil)
	s.NoError(err)
	s.Equal(0, len(resp.NextPageToken))
	s.Equal(0, len(resp.Executions))

	// test for one hits
	data := []byte(`{"ExecutionStatus": "Running",
          "CloseTime": "2021-06-11T16:04:07.980-07:00",
          "NamespaceId": "bfd5c907-f899-4baf-a7b2-2ab85e623ebd",
          "HistoryLength": 29,
          "StateTransitionCount": 22,
          "VisibilityTaskKey": "7-619",
          "RunId": "e481009e-14b3-45ae-91af-dce6e2a88365",
          "StartTime": "2021-06-11T15:04:07.980-07:00",
          "WorkflowId": "6bfbc1e5-6ce4-4e22-bbfb-e0faa9a7a604-1-2256",
          "WorkflowType": "basic.stressWorkflowExecute"}`)
	source := json.RawMessage(data)
	searchHit := &elastic.SearchHit{
		Source: source,
		Sort:   []any{1547596872371234567, "e481009e-14b3-45ae-91af-dce6e2a88365"},
	}
	searchResult.Hits.Hits = []*elastic.SearchHit{searchHit}
	searchResult.Hits.TotalHits.Value = 1
	resp, err = s.visibilityStore.GetListWorkflowExecutionsResponse(searchResult, 1, nil, queryTime, nil)
	s.NoError(err)
	serializedToken, _ := s.visibilityStore.serializePageToken(&visibilityPageToken{
		SearchAfter: []any{1547596872371234567, "e481009e-14b3-45ae-91af-dce6e2a88365"},
		QueryTime:   &queryTime,
	})
	s.Equal(serializedToken, resp.NextPageToken)
	s.Equal(1, len(resp.Executions))

	// test page size > number of results
	resp, err = s.visibilityStore.GetListWorkflowExecutionsResponse(searchResult, 2, nil, queryTime, nil)
	s.NoError(err)
	s.Empty(resp.NextPageToken)
	s.Equal(1, len(resp.Executions))

	// test for search after
	searchResult.Hits.Hits = []*elastic.SearchHit{}
	for i := int64(0); i < searchResult.Hits.TotalHits.Value; i++ {
		searchResult.Hits.Hits = append(searchResult.Hits.Hits, searchHit)
	}
	numOfHits := len(searchResult.Hits.Hits)
	resp, err = s.visibilityStore.GetListWorkflowExecutionsResponse(searchResult, numOfHits, nil, queryTime, nil)
	s.NoError(err)
	s.Equal(numOfHits, len(resp.Executions))
	nextPageToken, err := s.visibilityStore.deserializePageToken(resp.NextPageToken)
	s.NoError(err)
	resultSortValue, err := nextPageToken.SearchAfter[0].(json.Number).Int64()
	s.NoError(err)
	s.Equal(int64(1547596872371234567), resultSortValue)
	s.Equal("e481009e-14b3-45ae-91af-dce6e2a88365", nextPageToken.SearchAfter[1])
	s.Equal(&queryTime, nextPageToken.QueryTime)
	// test page size > number of results
	resp, err = s.visibilityStore.GetListWorkflowExecutionsResponse(searchResult, numOfHits+1, nil, queryTime, nil)
	s.NoError(err)
	s.Empty(resp.NextPageToken)
	s.Equal(numOfHits, len(resp.Executions))

	// test that the default sorter keeps the RunId out of SearchAfter
	runID := "e481009e-14b3-45ae-91af-dce6e2a88365"
	searchResult.Hits.Hits = []*elastic.SearchHit{{
		Source: source,
		Sort:   []any{json.Number("1547596872371234567"), json.Number("1547596872371234000"), runID},
	}}
	resp, err = s.visibilityStore.GetListWorkflowExecutionsResponse(searchResult, 1, nil, queryTime, defaultSorter)
	s.NoError(err)
	nextPageToken, err = s.visibilityStore.deserializePageToken(resp.NextPageToken)
	s.NoError(err)
	s.Equal([]any{json.Number("1547596872371234567"), json.Number("1547596872371234000")}, nextPageToken.SearchAfter)
	s.Equal(runID, nextPageToken.RunIDTiebreaker)
}

func (s *ESVisibilitySuite) TestDeserializePageToken() {
	badInput := []byte("bad input")
	result, err := s.visibilityStore.deserializePageToken(badInput)
	s.Error(err)
	s.Nil(result)
	err, ok := err.(*serviceerror.InvalidArgument)
	s.True(ok)
	s.Contains(err.Error(), "unable to deserialize page token")

	result, err = s.visibilityStore.deserializePageToken(nil)
	s.NoError(err)
	s.Nil(result)

	tokenQueryTime := time.Date(2026, 3, 31, 17, 0, 0, 0, time.UTC)
	token := &visibilityPageToken{
		SearchAfter: []any{int64(1629936710090695939), "unique"},
		QueryTime:   &tokenQueryTime,
	}
	data, err := s.visibilityStore.serializePageToken(token)
	s.NoError(err)
	result, err = s.visibilityStore.deserializePageToken(data)
	s.NoError(err)
	resultSortValue, err := result.SearchAfter[0].(json.Number).Int64()
	s.NoError(err)
	s.Equal(token.SearchAfter[0].(int64), resultSortValue)
	s.Equal(token.QueryTime, result.QueryTime)
}

func (s *ESVisibilitySuite) TestSerializePageToken() {
	data, err := s.visibilityStore.serializePageToken(nil)
	s.NoError(err)
	s.Nil(data)
	token, err := s.visibilityStore.deserializePageToken(data)
	s.NoError(err)
	s.Nil(token)

	sortTime := int64(123)
	tieBreaker := "unique"
	newTokenQueryTime := time.Date(2026, 3, 31, 17, 0, 0, 0, time.UTC)
	newToken := &visibilityPageToken{
		SearchAfter: []any{sortTime, tieBreaker},
		QueryTime:   &newTokenQueryTime,
	}
	data, err = s.visibilityStore.serializePageToken(newToken)
	s.NoError(err)
	s.True(len(data) > 0)
	token, err = s.visibilityStore.deserializePageToken(data)
	s.NoError(err)
	resultSortValue, err := token.SearchAfter[0].(json.Number).Int64()
	s.NoError(err)
	s.Equal(newToken.SearchAfter[0], resultSortValue)
	s.Equal(newToken.SearchAfter[1], token.SearchAfter[1])
	s.Equal(newToken.QueryTime, token.QueryTime)
}

func (s *ESVisibilitySuite) TestParseESDoc() {
	saTypeMap := searchattribute.TestEsNameTypeMap()

	startTime, err := time.Parse(time.RFC3339Nano, "2021-06-11T15:04:07.980-07:00")
	s.NoError(err)
	closeTime, err := time.Parse(time.RFC3339Nano, "2021-06-11T16:04:07Z")
	s.NoError(err)

	testCases := []struct {
		name      string
		docSource string
		want      *store.InternalExecutionInfo
		// wantParseFailure is true when the document parse failure metric is expected.
		wantParseFailure bool
		err              string
	}{
		{
			name: "running execution",
			docSource: `{"ExecutionStatus": "Running",
              "NamespaceId": "bfd5c907-f899-4baf-a7b2-2ab85e623ebd",
              "HistoryLength": 29,
              "StateTransitionCount": 10,
              "VisibilityTaskKey": "7-619",
              "RunId": "e481009e-14b3-45ae-91af-dce6e2a88365",
              "StartTime": "2021-06-11T15:04:07.980-07:00",
              "WorkflowId": "6bfbc1e5-6ce4-4e22-bbfb-e0faa9a7a604-1-2256",
              "WorkflowType": "TestWorkflowExecute"}`,
			want: &store.InternalExecutionInfo{
				NamespaceID:          "bfd5c907-f899-4baf-a7b2-2ab85e623ebd",
				WorkflowID:           "6bfbc1e5-6ce4-4e22-bbfb-e0faa9a7a604-1-2256",
				RunID:                "e481009e-14b3-45ae-91af-dce6e2a88365",
				TypeName:             "TestWorkflowExecute",
				StartTime:            startTime,
				Status:               enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				HistoryLength:        29,
				StateTransitionCount: 10,
			},
		},

		{
			name: "closed execution",
			docSource: `{"ExecutionStatus": "Completed",
              "CloseTime": "2021-06-11T16:04:07Z",
              "NamespaceId": "bfd5c907-f899-4baf-a7b2-2ab85e623ebd",
              "HistoryLength": 29,
              "StateTransitionCount": 20,
              "VisibilityTaskKey": "7-619",
              "RunId": "e481009e-14b3-45ae-91af-dce6e2a88365",
              "StartTime": "2021-06-11T15:04:07.980-07:00",
              "WorkflowId": "6bfbc1e5-6ce4-4e22-bbfb-e0faa9a7a604-1-2256",
              "WorkflowType": "TestWorkflowExecute"}`,
			want: &store.InternalExecutionInfo{
				NamespaceID:          "bfd5c907-f899-4baf-a7b2-2ab85e623ebd",
				WorkflowID:           "6bfbc1e5-6ce4-4e22-bbfb-e0faa9a7a604-1-2256",
				RunID:                "e481009e-14b3-45ae-91af-dce6e2a88365",
				TypeName:             "TestWorkflowExecute",
				StartTime:            startTime,
				CloseTime:            closeTime,
				Status:               enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				HistoryLength:        29,
				StateTransitionCount: 20,
			},
		},

		{
			// NamespaceId is a reserved field name rather than a search attribute, so it
			// is not in the search attribute type map. The admin visibility APIs need it
			// to resolve the namespace of each execution.
			name:      "namespace id is not a search attribute",
			docSource: `{"NamespaceId": "bfd5c907-f899-4baf-a7b2-2ab85e623ebd"}`,
			want: &store.InternalExecutionInfo{
				NamespaceID: "bfd5c907-f899-4baf-a7b2-2ab85e623ebd",
			},
		},

		{
			name:      "without namespace id",
			docSource: `{"WorkflowId": "test-workflow-id"}`,
			want:      &store.InternalExecutionInfo{WorkflowID: "test-workflow-id"},
		},

		{
			name:             "fail namespace id of unexpected type",
			docSource:        `{"NamespaceId": 123}`,
			wantParseFailure: true,
			err:              "unexpected JSON field type",
		},

		{
			name:             "fail corrupted document",
			docSource:        `corrupted data`,
			wantParseFailure: true,
			err:              "unable to unmarshal JSON",
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			if tc.wantParseFailure {
				s.mockMetricsHandler.EXPECT().
					Counter(metrics.ElasticsearchDocumentParseFailuresCount.Name()).
					Return(metrics.NoopCounterMetricFunc)
			}

			info, err := s.visibilityStore.ParseESDoc("", []byte(tc.docSource), saTypeMap, nil)
			if tc.err != "" {
				s.ErrorContains(err, tc.err)
				s.Nil(info)
			} else {
				s.NoError(err)
				s.Equal(tc.want, info)
			}
		})
	}
}

func (s *ESVisibilitySuite) TestParseESDoc_SearchAttributes() {
	s.visibilityStore.searchAttributesMapperProvider = searchattribute.NewTestMapperProvider(nil)

	saTypeMap := searchattribute.TestEsNameTypeMap()
	docSource := []byte(`{"ExecutionStatus": "Completed",
          "TemporalChangeVersion": ["ver1", "ver2"],
          "CustomKeywordField": "bfd5c907-f899-4baf-a7b2-2ab85e623ebd",
          "CustomTextField": "text text",
          "CustomDatetimeField": ["2014-08-28T03:15:00.000-07:00", "2016-04-21T05:00:00.000-07:00"],
          "CustomDoubleField": [1234.1234,5678.5678],
          "CustomIntField": [111,222],
          "CustomBoolField": true,
          "UnknownField": "random"}`)
	info, err := s.visibilityStore.ParseESDoc("", docSource, saTypeMap, nil)
	s.NoError(err)
	s.NotNil(info)
	customSearchAttributes, err := searchattribute.Decode(info.SearchAttributes, &saTypeMap, true)
	s.NoError(err)

	s.Len(customSearchAttributes, 7)

	s.Equal([]string{"ver1", "ver2"}, customSearchAttributes["TemporalChangeVersion"])

	s.Equal("bfd5c907-f899-4baf-a7b2-2ab85e623ebd", customSearchAttributes["CustomKeywordField"])

	s.Equal("text text", customSearchAttributes["CustomTextField"])

	date1, err := time.Parse(time.RFC3339Nano, "2014-08-28T03:15:00.000-07:00")
	s.NoError(err)
	date2, err := time.Parse(time.RFC3339Nano, "2016-04-21T05:00:00.000-07:00")
	s.NoError(err)
	s.Equal([]time.Time{date1, date2}, customSearchAttributes["CustomDatetimeField"])

	s.Equal([]float64{1234.1234, 5678.5678}, customSearchAttributes["CustomDoubleField"])

	s.Equal(true, customSearchAttributes["CustomBoolField"])

	s.Equal([]int64{int64(111), int64(222)}, customSearchAttributes["CustomIntField"])

	_, ok := customSearchAttributes["UnknownField"]
	s.False(ok)

	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, info.Status)
}

func (s *ESVisibilitySuite) TestParseESDoc_SearchAttributes_WithMapper() {
	saTypeMap := searchattribute.TestEsNameTypeMap()
	docSource := []byte(`{"ExecutionStatus": "Completed",
          "TemporalChangeVersion": ["ver1", "ver2"],
          "CustomKeywordField": "bfd5c907-f899-4baf-a7b2-2ab85e623ebd",
          "CustomTextField": "text text",
          "CustomDatetimeField": ["2014-08-28T03:15:00.000-07:00", "2016-04-21T05:00:00.000-07:00"],
          "CustomDoubleField": [1234.1234,5678.5678],
          "CustomIntField": [111,222],
          "CustomBoolField": true,
          "UnknownField": "random"}`)

	info, err := s.visibilityStore.ParseESDoc("", docSource, saTypeMap, nil)
	s.NoError(err)
	s.NotNil(info)

	// Visibility store returns DB column names (not aliased). Aliasing is done at visibility manager layer.
	s.Len(info.SearchAttributes.GetIndexedFields(), 7)
	s.Contains(info.SearchAttributes.GetIndexedFields(), "TemporalChangeVersion")
	s.Contains(info.SearchAttributes.GetIndexedFields(), "CustomKeywordField")
	s.Contains(info.SearchAttributes.GetIndexedFields(), "CustomTextField")
	s.Contains(info.SearchAttributes.GetIndexedFields(), "CustomDatetimeField")
	s.Contains(info.SearchAttributes.GetIndexedFields(), "CustomDoubleField")
	s.Contains(info.SearchAttributes.GetIndexedFields(), "CustomBoolField")
	s.Contains(info.SearchAttributes.GetIndexedFields(), "CustomIntField")
	s.NotContains(info.SearchAttributes.GetIndexedFields(), "UnknownField")
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, info.Status)
}

func (s *ESVisibilitySuite) TestListWorkflowExecutions() {
	s.mockESClient.EXPECT().Search(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, p *client.SearchParameters) (*elastic.SearchResult, error) {
			s.Equal(testIndex, p.Index)
			s.Equal(
				newBoolQuery().Filter(
					elastic.NewTermQuery(sadefs.NamespaceID, testNamespaceID.String()),
					newBoolQuery().
						Filter(newTermQuery("ExecutionStatus", "Terminated")).
						MustNot(namespaceDivisionExists),
				),
				p.Query,
			)
			return testSearchResult, nil
		})

	request := &manager.ListWorkflowExecutionsRequestV2{
		NamespaceID: testNamespaceID,
		Namespace:   testNamespace,
		PageSize:    10,
		Query:       `ExecutionStatus = "Terminated"`,
	}
	_, err := s.visibilityStore.ListWorkflowExecutions(context.Background(), request)
	s.NoError(err)

	s.mockESClient.EXPECT().Search(gomock.Any(), gomock.Any()).Return(nil, errTestESSearch)
	_, err = s.visibilityStore.ListWorkflowExecutions(context.Background(), request)
	s.Error(err)
	_, ok := err.(*serviceerror.Unavailable)
	s.True(ok)
	s.Contains(err.Error(), "ListWorkflowExecutions failed")

	request.Query = `invalid query`
	_, err = s.visibilityStore.ListWorkflowExecutions(context.Background(), request)
	s.Error(err)
	_, ok = err.(*serviceerror.InvalidArgument)
	s.True(ok)
	s.True(strings.HasPrefix(err.Error(), "invalid query"))
}

func (s *ESVisibilitySuite) TestListWorkflowExecutions_Error() {
	s.mockESClient.EXPECT().Search(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, p *client.SearchParameters) (*elastic.SearchResult, error) {
			return nil, &elastic.Error{
				Status: 400,
				Details: &elastic.ErrorDetails{
					Reason: "error reason",
				},
			}
		})

	request := &manager.ListWorkflowExecutionsRequestV2{
		NamespaceID: testNamespaceID,
		Namespace:   testNamespace,
		PageSize:    10,
		Query:       `ExecutionStatus = "Terminated"`,
	}
	_, err := s.visibilityStore.ListWorkflowExecutions(context.Background(), request)
	s.Error(err)
	var invalidArgErr *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgErr)
	s.Equal("ListWorkflowExecutions failed: VisibilityStore: Error 400 (Bad Request): error reason [type=]", invalidArgErr.Message)

	s.mockESClient.EXPECT().Search(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, p *client.SearchParameters) (*elastic.SearchResult, error) {
			return nil, &elastic.Error{
				Status: 500,
				Details: &elastic.ErrorDetails{
					Reason: "error reason",
				},
			}
		})
	_, err = s.visibilityStore.ListWorkflowExecutions(context.Background(), request)
	var unavailableErr *serviceerror.Unavailable
	s.ErrorAs(err, &unavailableErr)
	s.Equal("ListWorkflowExecutions failed: VisibilityStore: Error 500 (Internal Server Error)", unavailableErr.Message)

	s.mockESClient.EXPECT().Search(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, p *client.SearchParameters) (*elastic.SearchResult, error) {
			return nil, &elastic.Error{
				Status: 429,
				Details: &elastic.ErrorDetails{
					Reason: "error reason",
				},
			}
		})
	_, err = s.visibilityStore.ListWorkflowExecutions(context.Background(), request)
	var resourceExhaustedErr *serviceerror.ResourceExhausted
	s.ErrorAs(err, &resourceExhaustedErr)
	s.Equal("ListWorkflowExecutions failed: VisibilityStore: Error 429 (Too Many Requests)", resourceExhaustedErr.Message)
}

func (s *ESVisibilitySuite) TestListOpenWorkflowExecutionsWithNamespaceDivision() {
	s.mockESClient.EXPECT().Search(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, input *client.SearchParameters) (*elastic.SearchResult, error) {
			source, _ := input.Query.Source()
			s.Contains(fmt.Sprintf("%v", source), filterOpen)
			s.Contains(fmt.Sprintf("%v", source), filterByNSDivision)
			return testSearchResult, nil
		})
	_, err := s.visibilityStore.ListWorkflowExecutions(context.Background(), createTestRequestWithNSDivision())
	s.NoError(err)
}

func (s *ESVisibilitySuite) TestCountWorkflowExecutions() {
	s.mockESClient.EXPECT().Count(gomock.Any(), testIndex, gomock.Any()).DoAndReturn(
		func(ctx context.Context, index string, query elastic.Query) (int64, error) {
			s.Equal(
				newBoolQuery().Filter(
					elastic.NewTermQuery(sadefs.NamespaceID, testNamespaceID.String()),
					newBoolQuery().
						Filter(newTermQuery("ExecutionStatus", "Terminated")).
						MustNot(namespaceDivisionExists),
				),
				query,
			)
			return int64(1), nil
		})

	request := &manager.CountWorkflowExecutionsRequest{
		NamespaceID: testNamespaceID,
		Namespace:   testNamespace,
		Query:       `ExecutionStatus = "Terminated"`,
	}
	resp, err := s.visibilityStore.CountWorkflowExecutions(context.Background(), request)
	s.NoError(err)
	s.Equal(int64(1), resp.Count)

	// test unavailable error
	s.mockESClient.EXPECT().Count(gomock.Any(), testIndex, gomock.Any()).DoAndReturn(
		func(ctx context.Context, index string, query elastic.Query) (int64, error) {
			s.Equal(
				newBoolQuery().Filter(
					elastic.NewTermQuery(sadefs.NamespaceID, testNamespaceID.String()),
					newBoolQuery().
						Filter(newTermQuery("ExecutionStatus", "Terminated")).
						MustNot(namespaceDivisionExists),
				),
				query,
			)
			return int64(0), errTestESSearch
		})

	_, err = s.visibilityStore.CountWorkflowExecutions(context.Background(), request)
	s.Error(err)
	_, ok := err.(*serviceerror.Unavailable)
	s.True(ok)
	s.Contains(err.Error(), "CountWorkflowExecutions failed")

	// test bad request
	request.Query = `invalid query`
	_, err = s.visibilityStore.CountWorkflowExecutions(context.Background(), request)
	s.Error(err)
	_, ok = err.(*serviceerror.InvalidArgument)
	s.True(ok)
	s.True(strings.HasPrefix(err.Error(), "invalid query"), err.Error())
}

func (s *ESVisibilitySuite) TestCountWorkflowExecutions_GroupBy() {
	request := &manager.CountWorkflowExecutionsRequest{
		NamespaceID: testNamespaceID,
		Namespace:   testNamespace,
		Query:       "GROUP BY ExecutionStatus",
	}
	s.mockESClient.EXPECT().
		CountGroupBy(
			gomock.Any(),
			testIndex,
			newBoolQuery().
				Filter(
					elastic.NewTermQuery(sadefs.NamespaceID, testNamespaceID.String()),
					namespaceDivisionIsNull,
				),
			sadefs.ExecutionStatus,
			elastic.NewTermsAggregation().Field(sadefs.ExecutionStatus),
		).
		Return(
			&elastic.SearchResult{
				Aggregations: map[string]json.RawMessage{
					sadefs.ExecutionStatus: json.RawMessage(
						`{"buckets":[{"key":"Completed","doc_count":100},{"key":"Running","doc_count":10}]}`,
					),
				},
			},
			nil,
		)
	resp, err := s.visibilityStore.CountWorkflowExecutions(context.Background(), request)
	s.NoError(err)
	expectedResp := &store.InternalCountExecutionsResponse{
		Count: 110,
		Groups: []store.InternalAggregationGroup{
			{
				GroupValues: []*commonpb.Payload{
					mustEncodeValue("Completed", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
				},
				Count: 100,
			},
			{
				GroupValues: []*commonpb.Payload{
					mustEncodeValue("Running", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
				},
				Count: 10,
			},
		},
	}
	s.DeepEqual(expectedResp, resp)

	// Grouping by TemporalNamespaceDivision suppresses the default namespace
	// division filter (no "must not exist" clause) so results span all divisions.
	request.Query = "GROUP BY TemporalNamespaceDivision"
	s.mockESClient.EXPECT().
		CountGroupBy(
			gomock.Any(),
			testIndex,
			newBoolQuery().
				Filter(
					elastic.NewTermQuery(sadefs.NamespaceID, testNamespaceID.String()),
				),
			sadefs.TemporalNamespaceDivision,
			elastic.NewTermsAggregation().Field(sadefs.TemporalNamespaceDivision).Missing(""),
		).
		Return(
			&elastic.SearchResult{
				Aggregations: map[string]json.RawMessage{
					// The empty-string bucket comes from Missing("") and
					// represents default-division (NULL) workflows.
					sadefs.TemporalNamespaceDivision: json.RawMessage(
						`{"buckets":[{"key":"","doc_count":50},{"key":"divisionA","doc_count":100},{"key":"divisionB","doc_count":10}]}`,
					),
				},
			},
			nil,
		)
	resp, err = s.visibilityStore.CountWorkflowExecutions(context.Background(), request)
	s.NoError(err)
	expectedResp = &store.InternalCountExecutionsResponse{
		Count: 160,
		Groups: []store.InternalAggregationGroup{
			{
				GroupValues: []*commonpb.Payload{
					mustEncodeValue("", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
				},
				Count: 50,
			},
			{
				GroupValues: []*commonpb.Payload{
					mustEncodeValue("divisionA", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
				},
				Count: 100,
			},
			{
				GroupValues: []*commonpb.Payload{
					mustEncodeValue("divisionB", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
				},
				Count: 10,
			},
		},
	}
	s.DeepEqual(expectedResp, resp)

	// test only allowed to group by a single field
	request.Query = "GROUP BY ExecutionStatus, WorkflowType"
	resp, err = s.visibilityStore.CountWorkflowExecutions(context.Background(), request)
	s.ErrorContains(err, "'GROUP BY' clause supports only a single field")
	s.Nil(resp)

	// test only allowed to group by ExecutionStatus, TemporalNamespaceDivision,
	// and LowCardinalityKeyword fields
	request.Query = "GROUP BY WorkflowType"
	resp, err = s.visibilityStore.CountWorkflowExecutions(context.Background(), request)
	s.ErrorContains(err, "'GROUP BY' clause is not supported for search attribute WorkflowType")
	s.Nil(resp)
}

func (s *ESVisibilitySuite) TestCountGroupByWorkflowExecutions() {
	testCases := []struct {
		name         string
		groupBy      []string
		aggName      string
		agg          elastic.Aggregation
		mockResponse *elastic.SearchResult
		response     *store.InternalCountExecutionsResponse
	}{
		{
			name:    "group by one field",
			groupBy: []string{sadefs.ExecutionStatus},
			aggName: sadefs.ExecutionStatus,
			agg:     elastic.NewTermsAggregation().Field(sadefs.ExecutionStatus),
			mockResponse: &elastic.SearchResult{
				Aggregations: map[string]json.RawMessage{
					sadefs.ExecutionStatus: json.RawMessage(
						`{
							"buckets":[
								{
									"key": "Completed",
									"doc_count": 100
								},
								{
									"key": "Running",
									"doc_count": 10
								}
							]
						}`,
					),
				},
			},
			response: &store.InternalCountExecutionsResponse{
				Count: 110,
				Groups: []store.InternalAggregationGroup{
					{
						GroupValues: []*commonpb.Payload{
							mustEncodeValue("Completed", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						},
						Count: 100,
					},
					{
						GroupValues: []*commonpb.Payload{
							mustEncodeValue("Running", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						},
						Count: 10,
					},
				},
			},
		},

		{
			name:    "group by two fields",
			groupBy: []string{sadefs.ExecutionStatus, sadefs.WorkflowType},
			aggName: sadefs.ExecutionStatus,
			agg: elastic.NewTermsAggregation().Field(sadefs.ExecutionStatus).SubAggregation(
				sadefs.WorkflowType,
				elastic.NewTermsAggregation().Field(sadefs.WorkflowType),
			),
			mockResponse: &elastic.SearchResult{
				Aggregations: map[string]json.RawMessage{
					sadefs.ExecutionStatus: json.RawMessage(
						`{
							"buckets":[
								{
									"key": "Completed",
									"doc_count": 100,
									"WorkflowType": {
										"buckets": [
											{
												"key": "wf-type-1",
												"doc_count": 75
											},
											{
												"key": "wf-type-2",
												"doc_count": 25
											}
										]
									}
								},
								{
									"key": "Running",
									"doc_count": 10,
									"WorkflowType": {
										"buckets": [
											{
												"key": "wf-type-1",
												"doc_count": 7
											},
											{
												"key": "wf-type-2",
												"doc_count": 3
											}
										]
									}
								}
							]
						}`,
					),
				},
			},
			response: &store.InternalCountExecutionsResponse{
				Count: 110,
				Groups: []store.InternalAggregationGroup{
					{
						GroupValues: []*commonpb.Payload{
							mustEncodeValue("Completed", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-type-1", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						},
						Count: 75,
					},
					{
						GroupValues: []*commonpb.Payload{
							mustEncodeValue("Completed", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-type-2", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						},
						Count: 25,
					},
					{
						GroupValues: []*commonpb.Payload{
							mustEncodeValue("Running", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-type-1", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						},
						Count: 7,
					},
					{
						GroupValues: []*commonpb.Payload{
							mustEncodeValue("Running", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-type-2", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						},
						Count: 3,
					},
				},
			},
		},

		{
			name: "group by three fields",
			groupBy: []string{
				sadefs.ExecutionStatus,
				sadefs.WorkflowType,
				sadefs.WorkflowID,
			},
			aggName: sadefs.ExecutionStatus,
			agg: elastic.NewTermsAggregation().Field(sadefs.ExecutionStatus).SubAggregation(
				sadefs.WorkflowType,
				elastic.NewTermsAggregation().Field(sadefs.WorkflowType).SubAggregation(
					sadefs.WorkflowID,
					elastic.NewTermsAggregation().Field(sadefs.WorkflowID),
				),
			),
			mockResponse: &elastic.SearchResult{
				Aggregations: map[string]json.RawMessage{
					sadefs.ExecutionStatus: json.RawMessage(
						`{
							"buckets":[
								{
									"key": "Completed",
									"doc_count": 100,
									"WorkflowType": {
										"buckets": [
											{
												"key": "wf-type-1",
												"doc_count": 75,
												"WorkflowId": {
													"buckets": [
														{
															"key": "wf-id-1",
															"doc_count": 75
														}
													]
												}
											},
											{
												"key": "wf-type-2",
												"doc_count": 25,
												"WorkflowId": {
													"buckets": [
														{
															"key": "wf-id-2",
															"doc_count": 20
														},
														{
															"key": "wf-id-3",
															"doc_count": 5
														}
													]
												}
											}
										]
									}
								},
								{
									"key": "Running",
									"doc_count": 10,
									"WorkflowType": {
										"buckets": [
											{
												"key": "wf-type-1",
												"doc_count": 7,
												"WorkflowId": {
													"buckets": [
														{
															"key": "wf-id-4",
															"doc_count": 7
														}
													]
												}
											},
											{
												"key": "wf-type-2",
												"doc_count": 3,
												"WorkflowId": {
													"buckets": [
														{
															"key": "wf-id-5",
															"doc_count": 3
														}
													]
												}
											}
										]
									}
								}
							]
						}`,
					),
				},
			},
			response: &store.InternalCountExecutionsResponse{
				Count: 110,
				Groups: []store.InternalAggregationGroup{
					{
						GroupValues: []*commonpb.Payload{
							mustEncodeValue("Completed", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-type-1", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-id-1", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						},
						Count: 75,
					},
					{
						GroupValues: []*commonpb.Payload{
							mustEncodeValue("Completed", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-type-2", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-id-2", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						},
						Count: 20,
					},
					{
						GroupValues: []*commonpb.Payload{
							mustEncodeValue("Completed", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-type-2", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-id-3", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						},
						Count: 5,
					},
					{
						GroupValues: []*commonpb.Payload{
							mustEncodeValue("Running", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-type-1", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-id-4", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						},
						Count: 7,
					},
					{
						GroupValues: []*commonpb.Payload{
							mustEncodeValue("Running", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-type-2", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
							mustEncodeValue("wf-id-5", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
						},
						Count: 3,
					},
				},
			},
		},
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			searchParams := &esQueryParams{
				Query: newBoolQuery().
					Filter(
						elastic.NewTermQuery(sadefs.NamespaceID, testNamespaceID.String()),
						namespaceDivisionIsNull,
					),
				GroupBy: tc.groupBy,
			}
			s.mockESClient.EXPECT().
				CountGroupBy(
					gomock.Any(),
					testIndex,
					newBoolQuery().
						Filter(
							elastic.NewTermQuery(sadefs.NamespaceID, testNamespaceID.String()),
							namespaceDivisionIsNull,
						),
					tc.aggName,
					tc.agg,
				).
				Return(tc.mockResponse, nil)
			resp, err := s.visibilityStore.countGroupByExecutions(context.Background(), searchParams, nil, "")
			s.NoError(err)
			protorequire.DeepEqual(t, tc.response, resp)
		})
	}
}

func (s *ESVisibilitySuite) TestGetWorkflowExecution() {
	s.mockESClient.EXPECT().Get(gomock.Any(), testIndex, gomock.Any()).DoAndReturn(
		func(ctx context.Context, index string, docID string) (*elastic.GetResult, error) {
			s.Equal(testIndex, index)
			s.Equal(testWorkflowID+delimiter+testRunID, docID)
			data := map[string]any{
				"ExecutionStatus":      "Running",
				"NamespaceId":          testNamespaceID.String(),
				"StateTransitionCount": 22,
				"VisibilityTaskKey":    "7-619",
				"RunId":                testRunID,
				"StartTime":            "2021-06-11T15:04:07.980-07:00",
				"WorkflowId":           testWorkflowID,
				"WorkflowType":         "basic.stressWorkflowExecute",
			}
			source, _ := json.Marshal(data)
			return &elastic.GetResult{Found: true, Source: source}, nil
		})

	request := &manager.GetWorkflowExecutionRequest{
		NamespaceID: testNamespaceID,
		Namespace:   testNamespace,
		WorkflowID:  testWorkflowID,
		RunID:       testRunID,
	}
	_, err := s.visibilityStore.GetWorkflowExecution(context.Background(), request)
	s.NoError(err)

	// test unavailable error
	s.mockESClient.EXPECT().Get(gomock.Any(), testIndex, gomock.Any()).DoAndReturn(
		func(ctx context.Context, index string, docID string) (*elastic.GetResult, error) {
			s.Equal(testIndex, index)
			s.Equal(testWorkflowID+delimiter+testRunID, docID)
			return nil, errTestESSearch
		})

	_, err = s.visibilityStore.GetWorkflowExecution(context.Background(), request)
	s.Error(err)
	_, ok := err.(*serviceerror.Unavailable)
	s.True(ok)
	s.Contains(err.Error(), "GetWorkflowExecution failed")
}

func (s *ESVisibilitySuite) TestProcessPageToken() {
	closeTime := time.Now().UTC()
	startTime := closeTime.Add(-1 * time.Minute)
	runID := "random-run-id"
	// A fresh query per use: processPageToken mutates the query in place, so sharing one
	// instance between the input and the expectation would make the comparison vacuous.
	baseQuery := func() *boolQuery {
		return newBoolQuery().
			Filter(elastic.NewTermQuery(sadefs.NamespaceID, testNamespace.String()))
	}
	// Pagination clauses appended for a legacy page token at closeTime/startTime.
	legacyPaginationClauses := []elastic.Query{
		elastic.NewBoolQuery().Filter(
			elastic.NewRangeQuery(sadefs.CloseTime).Lt(closeTime.Format(paginationDatetimeFormat)),
		),
		elastic.NewBoolQuery().Filter(
			elastic.NewTermQuery(sadefs.CloseTime, closeTime.Format(paginationDatetimeFormat)),
			elastic.NewRangeQuery(sadefs.StartTime).Lt(startTime.Format(paginationDatetimeFormat)),
		),
	}
	// Pagination clauses appended for a page token at closeTime/startTime/runID.
	paginationClauses := append(
		slices.Clone(legacyPaginationClauses),
		elastic.NewBoolQuery().Filter(
			elastic.NewTermQuery(sadefs.CloseTime, closeTime.Format(paginationDatetimeFormat)),
			elastic.NewTermQuery(sadefs.StartTime, startTime.Format(paginationDatetimeFormat)),
			elastic.NewRangeQuery(sadefs.RunID).Lt(runID),
		),
	)
	// A query whose top level is a disjunction, e.g. `WorkflowId = "a" OR WorkflowId = "b"`,
	// converts to a bool query that already carries `should` clauses.
	orQuery := func() *boolQuery {
		return newBoolQuery().
			Should(
				elastic.NewTermQuery(sadefs.WorkflowID, "wid-1"),
				elastic.NewTermQuery(sadefs.WorkflowID, "wid-2"),
			)
	}
	defaultSorterPageToken := func() *visibilityPageToken {
		return &visibilityPageToken{
			SearchAfter: []any{
				json.Number(fmt.Sprintf("%d", closeTime.UnixNano())),
				json.Number(fmt.Sprintf("%d", startTime.UnixNano())),
			},
			RunIDTiebreaker: runID,
		}
	}
	// The search_after a defaultSorterPageToken resumes from.
	defaultSearchAfter := []any{
		json.Number(fmt.Sprintf("%d", closeTime.UnixNano())),
		json.Number(fmt.Sprintf("%d", startTime.UnixNano())),
		runID,
	}
	// A page token issued before RunId was added to the default sorter.
	legacyPageToken := func() *visibilityPageToken {
		return &visibilityPageToken{
			SearchAfter: []any{
				json.Number(fmt.Sprintf("%d", closeTime.UnixNano())),
				json.Number(fmt.Sprintf("%d", startTime.UnixNano())),
			},
		}
	}

	testCases := []struct {
		name             string
		manualPagination bool
		sorter           []elastic.Sorter
		// query is the query processPageToken starts from. A nil query means match-all,
		// which is what the admin APIs produce for a request with no namespace and no
		// query to filter on.
		query          elastic.Query
		pageToken      *visibilityPageToken
		resSearchAfter []any
		resQuery       elastic.Query
		// resSorter is the sorter after processPageToken; nil means sorter is unchanged.
		resSorter []elastic.Sorter
		resError  error
	}{
		{
			name:             "nil page token",
			manualPagination: false,
			sorter:           docSorter,
			query:            baseQuery(),
			pageToken:        nil,
			resSearchAfter:   nil,
			resQuery:         baseQuery(),
			resError:         nil,
		},
		{
			name:             "empty page token",
			manualPagination: false,
			sorter:           docSorter,
			query:            baseQuery(),
			pageToken:        &visibilityPageToken{SearchAfter: []any{}},
			resSearchAfter:   nil,
			resQuery:         baseQuery(),
			resError:         nil,
		},
		{
			name:             "page token doesn't match sorter size",
			manualPagination: false,
			sorter:           docSorter,
			query:            baseQuery(),
			pageToken:        &visibilityPageToken{SearchAfter: []any{"foo", "bar"}},
			resSearchAfter:   nil,
			resQuery:         baseQuery(),
			resError:         serviceerror.NewInvalidArgument("invalid page token for given sort fields: expected 1 fields, got 2"),
		},
		{
			name:             "page token doesn't match default sorter size",
			manualPagination: true,
			sorter:           defaultSorter,
			query:            baseQuery(),
			pageToken:        &visibilityPageToken{SearchAfter: []any{json.Number("1")}},
			resSearchAfter:   nil,
			resQuery:         baseQuery(),
			resError:         serviceerror.NewInvalidArgument("invalid page token for given sort fields: expected 3 fields, got 1"),
		},
		{
			name:             "not using default sorter",
			manualPagination: false,
			sorter:           docSorter,
			query:            baseQuery(),
			pageToken:        &visibilityPageToken{SearchAfter: []any{123}},
			resSearchAfter:   []any{123},
			resQuery:         baseQuery(),
			resError:         nil,
		},
		{
			name:             "default sorter without manual pagination",
			manualPagination: false,
			sorter:           defaultSorter,
			query:            baseQuery(),
			pageToken:        defaultSorterPageToken(),
			resSearchAfter:   defaultSearchAfter,
			resQuery:         baseQuery(),
			resError:         nil,
		},
		{
			name:             "default sorter with manual pagination",
			manualPagination: true,
			sorter:           defaultSorter,
			query:            baseQuery(),
			pageToken:        defaultSorterPageToken(),
			resSearchAfter:   nil,
			resQuery:         baseQuery().Should(paginationClauses...),
			resError:         nil,
		},
		{
			// A legacy token is resumed from its two values. Executions tied with the
			// last row on both times are skipped once, as before the upgrade, and the
			// next page token has all three values.
			name:             "legacy page token with manual pagination",
			manualPagination: true,
			sorter:           defaultSorter,
			query:            baseQuery(),
			pageToken:        legacyPageToken(),
			resSearchAfter:   nil,
			resQuery:         baseQuery().Should(legacyPaginationClauses...),
			resError:         nil,
		},
		{
			// search_after needs one value per sort field, so a legacy token is
			// resumed with the legacy sorter.
			name:             "legacy page token without manual pagination",
			manualPagination: false,
			sorter:           defaultSorter,
			query:            baseQuery(),
			pageToken:        legacyPageToken(),
			resSearchAfter:   legacyPageToken().SearchAfter,
			resQuery:         baseQuery(),
			resSorter:        legacyDefaultSorter,
			resError:         nil,
		},
		{
			// A two-value token is only legacy for the default sorter.
			name:             "two-value page token with custom sorter",
			manualPagination: true,
			sorter: []elastic.Sorter{
				elastic.NewFieldSort(sadefs.WorkflowID).Asc().Missing("_last"),
				elastic.NewFieldSort(sadefs.RunID).Desc(),
				elastic.NewFieldSort(sadefs.StartTime).Desc(),
			},
			query:          baseQuery(),
			pageToken:      legacyPageToken(),
			resSearchAfter: nil,
			resQuery:       baseQuery(),
			resError:       serviceerror.NewInvalidArgument("invalid page token for given sort fields: expected 3 fields, got 2"),
		},
		{
			// A request with no namespace and no query converts to a nil (match-all)
			// query. Manual pagination must still have a bool query to append its
			// clauses to, so processPageToken creates one.
			name:             "no query with manual pagination",
			manualPagination: true,
			sorter:           defaultSorter,
			query:            nil,
			pageToken:        defaultSorterPageToken(),
			resSearchAfter:   nil,
			resQuery:         newBoolQuery().Should(paginationClauses...),
			resError:         nil,
		},
		{
			// Without manual pagination the page token is passed to Elasticsearch as
			// search_after, so a nil query must be left as match-all.
			name:             "no query without manual pagination",
			manualPagination: false,
			sorter:           defaultSorter,
			query:            nil,
			pageToken:        defaultSorterPageToken(),
			resSearchAfter:   defaultSearchAfter,
			resQuery:         nil,
			resError:         nil,
		},
		{
			// The pagination clauses must not join the query's own `should` clauses:
			// `minimum_should_match` would then be satisfied by a pagination clause
			// alone, matching executions the query excludes. The query is nested as a
			// filter instead, so both conditions must hold.
			name:             "query with should clauses and manual pagination",
			manualPagination: true,
			sorter:           defaultSorter,
			query:            orQuery(),
			pageToken:        defaultSorterPageToken(),
			resSearchAfter:   nil,
			resQuery: newBoolQuery().
				Filter(orQuery()).
				Should(paginationClauses...),
			resError: nil,
		},
		{
			// The same query without manual pagination is left untouched: the page token
			// is passed to Elasticsearch as search_after instead.
			name:             "query with should clauses without manual pagination",
			manualPagination: false,
			sorter:           defaultSorter,
			query:            orQuery(),
			pageToken:        defaultSorterPageToken(),
			resSearchAfter:   defaultSearchAfter,
			resQuery:         orQuery(),
			resError:         nil,
		},
		{
			// Only a nil query is created on demand; any other non-bool query is a bug
			// in the caller, since the pagination clauses cannot be attached to it.
			name:             "non-bool query with manual pagination",
			manualPagination: true,
			sorter:           defaultSorter,
			query:            elastic.NewTermQuery(sadefs.NamespaceID, testNamespace.String()),
			pageToken:        defaultSorterPageToken(),
			resSearchAfter:   nil,
			resQuery:         elastic.NewTermQuery(sadefs.NamespaceID, testNamespace.String()),
			resError: serviceerror.NewInternal(
				"unexpected query type: expected *elasticsearch.boolQuery, got *elastic.TermQuery",
			),
		},
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			visibilityStore := &VisibilityStore{
				esClient:                       s.mockESClient,
				index:                          testIndex,
				searchAttributesProvider:       searchattribute.NewTestProvider(),
				searchAttributesMapperProvider: searchattribute.NewTestMapperProvider(nil),
				processor:                      s.mockProcessor,
				processorAckTimeout:            dynamicconfig.GetDurationPropertyFn(1 * time.Minute * debug.TimeoutMultiplier),
				disableOrderByClause:           dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
				enableManualPagination:         dynamicconfig.GetBoolPropertyFnFilteredByNamespace(tc.manualPagination),
				metricsHandler:                 s.mockMetricsHandler,
				logger:                         log.NewNoopLogger(),
			}
			params := &client.SearchParameters{
				Index:  testIndex,
				Query:  tc.query,
				Sorter: tc.sorter,
			}
			err := visibilityStore.processPageToken(params, tc.pageToken, testNamespace)
			s.Equal(tc.resSearchAfter, params.SearchAfter)
			s.Equal(tc.resQuery, params.Query)
			resSorter := tc.resSorter
			if resSorter == nil {
				resSorter = tc.sorter
			}
			s.Equal(resSorter, params.Sorter)
			s.Equal(tc.resError, err)
		})
	}
}

// TestPageTokenMixedVersions pages through a List with the default sorter, alternating between
// servers from before RunId was added to the default sorter and current servers, as happens
// during a rollout or after a revert. Neither may reject the other's page token.
func (s *ESVisibilitySuite) TestPageTokenMixedVersions() {
	// oldPageToken and oldResumeFromPageToken copy the page token and the default-sorter
	// checks of a server from before RunId was added to the default sorter.
	type oldPageToken struct {
		SearchAfter []any
		QueryTime   *time.Time
	}
	oldResumeFromPageToken := func(data []byte) error {
		var token *oldPageToken
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		if err := dec.Decode(&token); err != nil {
			return err
		}
		if len(token.SearchAfter) != len(legacyDefaultSorterFields) {
			return serviceerror.NewInvalidArgumentf(
				"invalid page token for given sort fields: expected %d fields, got %d",
				len(legacyDefaultSorterFields),
				len(token.SearchAfter),
			)
		}
		_, err := buildPaginationQuery(legacyDefaultSorterFields, token.SearchAfter, searchattribute.TestEsNameTypeMap())
		return err
	}

	queryTime := time.Now().UTC()
	closeTime := queryTime.Add(-1 * time.Minute)
	startTime := closeTime.Add(-1 * time.Minute)
	runID := "e481009e-14b3-45ae-91af-dce6e2a88365"
	source := json.RawMessage(`{"ExecutionStatus": "Completed",
		"NamespaceId": "bfd5c907-f899-4baf-a7b2-2ab85e623ebd",
		"RunId": "e481009e-14b3-45ae-91af-dce6e2a88365",
		"WorkflowId": "wid",
		"WorkflowType": "wtype"}`)
	newPage := func() []byte {
		searchResult := &elastic.SearchResult{Hits: &elastic.SearchHits{
			TotalHits: &elastic.TotalHits{Value: 1},
			Hits: []*elastic.SearchHit{{
				Source: source,
				Sort: []any{
					json.Number(fmt.Sprintf("%d", closeTime.UnixNano())),
					json.Number(fmt.Sprintf("%d", startTime.UnixNano())),
					runID,
				},
			}},
		}}
		resp, err := s.visibilityStore.GetListWorkflowExecutionsResponse(searchResult, 1, nil, queryTime, defaultSorter)
		s.NoError(err)
		s.NotEmpty(resp.NextPageToken)
		return resp.NextPageToken
	}
	oldPage := func() []byte {
		data, err := json.Marshal(&oldPageToken{
			SearchAfter: []any{closeTime.UnixNano(), startTime.UnixNano()},
			QueryTime:   &queryTime,
		})
		s.NoError(err)
		return data
	}

	for _, manualPagination := range []bool{true, false} {
		s.Run(fmt.Sprintf("manual pagination %t", manualPagination), func() {
			s.visibilityStore.enableManualPagination = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(manualPagination)
			newResumeFromPageToken := func(data []byte) *client.SearchParameters {
				token, err := s.visibilityStore.deserializePageToken(data)
				s.NoError(err)
				params := &client.SearchParameters{Query: newBoolQuery(), Sorter: defaultSorter}
				s.NoError(s.visibilityStore.processPageToken(params, token, testNamespace))
				return params
			}

			// A token from a current server resumes on an old server.
			s.NoError(oldResumeFromPageToken(newPage()))

			// A token from an old server resumes on a current server with the old sort.
			params := newResumeFromPageToken(oldPage())
			if manualPagination {
				s.Len(params.Query.(*boolQuery).shouldClauses, len(legacyDefaultSorterFields))
			} else {
				s.Equal(legacyDefaultSorter, params.Sorter)
				s.Len(params.SearchAfter, len(legacyDefaultSorterFields))
			}

			// A token from a current server resumes on a current server with RunId.
			params = newResumeFromPageToken(newPage())
			if manualPagination {
				s.Len(params.Query.(*boolQuery).shouldClauses, len(defaultSorterFields))
			} else {
				s.Equal(defaultSorter, params.Sorter)
				s.Equal(runID, params.SearchAfter[len(params.SearchAfter)-1])
			}
		})
	}
}

func (s *ESVisibilitySuite) Test_buildPaginationQuery() {
	startTime := time.Now().UTC()
	closeTime := startTime.Add(1 * time.Minute)
	datetimeNull := json.Number(fmt.Sprintf("%d", math.MaxInt64))
	saTypeMap := searchattribute.TestEsNameTypeMap()

	testCases := []struct {
		name         string
		sorterFields []fieldSort
		searchAfter  []any
		res          []elastic.Query
		err          error
	}{
		{
			name:         "one field",
			sorterFields: []fieldSort{{sadefs.StartTime, true, true}},
			searchAfter:  []any{json.Number(fmt.Sprintf("%d", startTime.UnixNano()))},
			res: []elastic.Query{
				elastic.NewBoolQuery().Filter(
					elastic.NewRangeQuery(sadefs.StartTime).Lt(startTime.Format(paginationDatetimeFormat)),
				),
			},
			err: nil,
		},
		{
			name: "two fields one null",
			sorterFields: []fieldSort{
				{sadefs.CloseTime, true, true},
				{sadefs.StartTime, true, true},
			},
			searchAfter: []any{
				datetimeNull,
				json.Number(fmt.Sprintf("%d", startTime.UnixNano())),
			},
			res: []elastic.Query{
				elastic.NewBoolQuery().Filter(elastic.NewExistsQuery(sadefs.CloseTime)),
				elastic.NewBoolQuery().
					MustNot(elastic.NewExistsQuery(sadefs.CloseTime)).
					Filter(
						elastic.NewRangeQuery(sadefs.StartTime).Lt(startTime.Format(paginationDatetimeFormat)),
					),
			},
			err: nil,
		},
		{
			name: "two fields no null",
			sorterFields: []fieldSort{
				{sadefs.CloseTime, true, true},
				{sadefs.StartTime, true, true},
			},
			searchAfter: []any{
				json.Number(fmt.Sprintf("%d", closeTime.UnixNano())),
				json.Number(fmt.Sprintf("%d", startTime.UnixNano())),
			},
			res: []elastic.Query{
				elastic.NewBoolQuery().Filter(
					elastic.NewRangeQuery(sadefs.CloseTime).Lt(closeTime.Format(paginationDatetimeFormat)),
				),
				elastic.NewBoolQuery().
					Filter(
						elastic.NewTermQuery(sadefs.CloseTime, closeTime.Format(paginationDatetimeFormat)),
						elastic.NewRangeQuery(sadefs.StartTime).Lt(startTime.Format(paginationDatetimeFormat)),
					),
			},
			err: nil,
		},
		{
			name: "three fields",
			sorterFields: []fieldSort{
				{sadefs.CloseTime, true, true},
				{sadefs.StartTime, true, true},
				{sadefs.RunID, false, true},
			},
			searchAfter: []any{
				json.Number(fmt.Sprintf("%d", closeTime.UnixNano())),
				json.Number(fmt.Sprintf("%d", startTime.UnixNano())),
				"random-run-id",
			},
			res: []elastic.Query{
				elastic.NewBoolQuery().Filter(
					elastic.NewRangeQuery(sadefs.CloseTime).Lt(closeTime.Format(paginationDatetimeFormat)),
				),
				elastic.NewBoolQuery().
					Filter(
						elastic.NewTermQuery(sadefs.CloseTime, closeTime.Format(paginationDatetimeFormat)),
						elastic.NewRangeQuery(sadefs.StartTime).Lt(startTime.Format(paginationDatetimeFormat)),
					),
				elastic.NewBoolQuery().
					Filter(
						elastic.NewTermQuery(sadefs.CloseTime, closeTime.Format(paginationDatetimeFormat)),
						elastic.NewTermQuery(sadefs.StartTime, startTime.Format(paginationDatetimeFormat)),
						elastic.NewRangeQuery(sadefs.RunID).Gt("random-run-id"),
					),
			},
			err: nil,
		},
		{
			name: "invalid token: wrong size",
			sorterFields: []fieldSort{
				{sadefs.CloseTime, true, true},
				{sadefs.StartTime, true, true},
				{sadefs.RunID, false, true},
			},
			searchAfter: []any{
				json.Number(fmt.Sprintf("%d", closeTime.UnixNano())),
				json.Number(fmt.Sprintf("%d", startTime.UnixNano())),
			},
			res: nil,
			err: serviceerror.NewInvalidArgument("invalid page token for given sort fields: expected 3 fields, got 2"),
		},
		{
			name: "invalid token: last value null",
			sorterFields: []fieldSort{
				{sadefs.CloseTime, true, true},
			},
			searchAfter: []any{datetimeNull},
			res:         nil,
			err:         serviceerror.NewInternal("last field of sorter cannot be a nullable field: \"CloseTime\" has null values"),
		},
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			res, err := buildPaginationQuery(tc.sorterFields, tc.searchAfter, saTypeMap)
			s.Equal(tc.err, err)
			s.Equal(tc.res, res)
		})
	}
}

func (s *ESVisibilitySuite) Test_parsePageTokenValue() {
	testCases := []struct {
		name  string
		value any
		tp    enumspb.IndexedValueType
		res   any
		err   error
	}{
		{
			name:  "IntField",
			value: 123,
			tp:    enumspb.INDEXED_VALUE_TYPE_INT,
			res:   int64(123),
			err:   nil,
		},
		{
			name:  "NullMaxIntField",
			value: math.MaxInt64,
			tp:    enumspb.INDEXED_VALUE_TYPE_INT,
			res:   nil,
			err:   nil,
		},
		{
			name:  "NullMinIntField",
			value: math.MinInt64,
			tp:    enumspb.INDEXED_VALUE_TYPE_INT,
			res:   nil,
			err:   nil,
		},
		{
			name:  "BoolFieldTrue",
			value: 1,
			tp:    enumspb.INDEXED_VALUE_TYPE_BOOL,
			res:   true,
			err:   nil,
		},
		{
			name:  "BoolFieldFalse",
			value: 0,
			tp:    enumspb.INDEXED_VALUE_TYPE_BOOL,
			res:   false,
			err:   nil,
		},
		{
			name:  "NullMaxBoolField",
			value: math.MaxInt64,
			tp:    enumspb.INDEXED_VALUE_TYPE_BOOL,
			res:   nil,
			err:   nil,
		},
		{
			name:  "NullMinBoolField",
			value: math.MinInt64,
			tp:    enumspb.INDEXED_VALUE_TYPE_BOOL,
			res:   nil,
			err:   nil,
		},
		{
			name:  "DatetimeField",
			value: 1683221689123456789,
			tp:    enumspb.INDEXED_VALUE_TYPE_DATETIME,
			res:   "2023-05-04T17:34:49.123456789Z",
			err:   nil,
		},
		{
			name:  "NullMaxDatetimeField",
			value: math.MaxInt64,
			tp:    enumspb.INDEXED_VALUE_TYPE_DATETIME,
			res:   nil,
			err:   nil,
		},
		{
			name:  "NullMinDatetimeField",
			value: math.MinInt64,
			tp:    enumspb.INDEXED_VALUE_TYPE_DATETIME,
			res:   nil,
			err:   nil,
		},
		{
			name:  "DoubleField",
			value: 3.14,
			tp:    enumspb.INDEXED_VALUE_TYPE_DOUBLE,
			res:   float64(3.14),
			err:   nil,
		},
		{
			name:  "NullMaxDoubleField",
			value: "Infinity",
			tp:    enumspb.INDEXED_VALUE_TYPE_DOUBLE,
			res:   nil,
			err:   nil,
		},
		{
			name:  "NullMinDoubleField",
			value: "-Infinity",
			tp:    enumspb.INDEXED_VALUE_TYPE_DOUBLE,
			res:   nil,
			err:   nil,
		},
		{
			name:  "KeywordField",
			value: "foo",
			tp:    enumspb.INDEXED_VALUE_TYPE_KEYWORD,
			res:   "foo",
			err:   nil,
		},
		{
			name:  "NullKeywordField",
			value: nil,
			tp:    enumspb.INDEXED_VALUE_TYPE_KEYWORD,
			res:   nil,
			err:   nil,
		},
		{
			name:  "IntFieldError",
			value: "123",
			tp:    enumspb.INDEXED_VALUE_TYPE_INT,
			res:   nil,
			err:   serviceerror.NewInvalidArgument("invalid page token: expected interger type, got \"123\""),
		},
		{
			name:  "DoubleFieldError",
			value: "foo",
			tp:    enumspb.INDEXED_VALUE_TYPE_DOUBLE,
			res:   nil,
			err:   serviceerror.NewInvalidArgument("invalid page token: expected float type, got \"foo\""),
		},
		{
			name:  "KeywordFieldError",
			value: 123,
			tp:    enumspb.INDEXED_VALUE_TYPE_KEYWORD,
			res:   nil,
			err:   serviceerror.NewInvalidArgument("invalid page token: expected string type, got 123"),
		},
		{
			name:  "TextFieldError",
			value: "foo",
			tp:    enumspb.INDEXED_VALUE_TYPE_TEXT,
			res:   nil,
			err:   serviceerror.NewInvalidArgument("invalid field type in sorter: cannot order by \"TextFieldError\""),
		},
	}

	pageToken := &visibilityPageToken{}
	for _, tc := range testCases {
		pageToken.SearchAfter = append(pageToken.SearchAfter, tc.value)
	}
	jsonToken, _ := json.Marshal(pageToken)
	pageToken, err := s.visibilityStore.deserializePageToken(jsonToken)
	s.NoError(err)
	s.Equal(len(testCases), len(pageToken.SearchAfter))
	for i, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			res, err := parsePageTokenValue(tc.name, pageToken.SearchAfter[i], tc.tp)
			s.Equal(tc.err, err)
			s.Equal(tc.res, res)
		})
	}
}

func (s *ESVisibilitySuite) Test_convertQuery_ChasmMapper() {
	chasmMapper := chasm.NewTestVisibilitySearchAttributesMapper(
		map[string]string{
			"TemporalBool01":    "ChasmCompleted",
			"TemporalKeyword01": "ChasmStatus",
			"TemporalInt01":     "ChasmCount",
		},
		map[string]enumspb.IndexedValueType{
			"TemporalBool01":    enumspb.INDEXED_VALUE_TYPE_BOOL,
			"TemporalKeyword01": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
			"TemporalInt01":     enumspb.INDEXED_VALUE_TYPE_INT,
		},
	)

	namespaceIDQuery := elastic.NewTermQuery(sadefs.NamespaceID, testNamespaceID.String())

	testCases := []struct {
		name  string
		query string
		want  *esQueryParams
		err   string
	}{
		{
			name:  "chasm bool attribute",
			query: "ChasmCompleted = true",
			want: &esQueryParams{
				Query: newBoolQuery().Filter(
					namespaceIDQuery,
					newBoolQuery().
						Filter(newTermQuery("TemporalBool01", true)).
						MustNot(namespaceDivisionExists),
				),
				Sorter:  []elastic.Sorter{},
				GroupBy: []string{},
			},
		},
		{
			name:  "chasm keyword attribute",
			query: "ChasmStatus = 'active'",
			want: &esQueryParams{
				Query: newBoolQuery().Filter(
					namespaceIDQuery,
					newBoolQuery().
						Filter(newTermQuery("TemporalKeyword01", "active")).
						MustNot(namespaceDivisionExists),
				),
				Sorter:  []elastic.Sorter{},
				GroupBy: []string{},
			},
		},
		{
			name:  "chasm int attribute",
			query: "ChasmCount = 42",
			want: &esQueryParams{
				Query: newBoolQuery().Filter(
					namespaceIDQuery,
					newBoolQuery().
						Filter(newTermQuery("TemporalInt01", int64(42))).
						MustNot(namespaceDivisionExists),
				),
				Sorter:  []elastic.Sorter{},
				GroupBy: []string{},
			},
		},
		{
			name:  "chasm attribute with order by",
			query: "ChasmCompleted = true ORDER BY ChasmStatus",
			want: &esQueryParams{
				Query: newBoolQuery().Filter(
					namespaceIDQuery,
					newBoolQuery().
						Filter(newTermQuery("TemporalBool01", true)).
						MustNot(namespaceDivisionExists),
				),
				Sorter:  []elastic.Sorter{elastic.NewFieldSort("TemporalKeyword01").Missing("_last")},
				GroupBy: []string{},
			},
		},
		{
			name:  "chasm and regular attribute",
			query: "ChasmStatus = 'active' AND WorkflowId = 'wid'",
			want: &esQueryParams{
				Query: newBoolQuery().Filter(
					namespaceIDQuery,
					newBoolQuery().
						Filter(
							newTermQuery("TemporalKeyword01", "active"),
							newTermQuery(sadefs.WorkflowID, "wid"),
						).
						MustNot(namespaceDivisionExists),
				),
				Sorter:  []elastic.Sorter{},
				GroupBy: []string{},
			},
		},
		{
			name:  "invalid chasm attribute",
			query: "UnknownChasmField = 'value'",
			err:   query.InvalidSearchAttribute,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			queryConverter, err := s.visibilityStore.newQueryConverter(
				testNamespace,
				chasmMapper,
				chasm.UnspecifiedArchetypeID,
			)
			s.NoError(err)

			got, err := s.visibilityStore.convertQuery(testNamespaceID, queryConverter, tc.query)
			if tc.err != "" {
				s.Error(err)
				s.ErrorContains(err, tc.err)
				var invalidArgumentErr *serviceerror.InvalidArgument
				s.ErrorAs(err, &invalidArgumentErr)
			} else {
				s.NoError(err)
				s.Equal(tc.want, got)
			}
		})
	}
}

func (s *ESVisibilitySuite) TestBuildSearchParametersInternal_ChasmMapper() {
	chasmMapper := chasm.NewTestVisibilitySearchAttributesMapper(
		map[string]string{
			"TemporalBool01":    "ChasmCompleted",
			"TemporalKeyword01": "ChasmStatus",
		},
		map[string]enumspb.IndexedValueType{
			"TemporalBool01":    enumspb.INDEXED_VALUE_TYPE_BOOL,
			"TemporalKeyword01": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		},
	)

	request := &searchParametersInternal{
		NamespaceID:   testNamespaceID,
		NamespaceName: testNamespace,
		PageSize:      testPageSize,
	}

	matchNamespaceQuery := elastic.NewTermQuery(sadefs.NamespaceID, request.NamespaceID.String())

	request.Query = `ChasmCompleted = true`
	filterQuery := newTermQuery("TemporalBool01", true)
	boolQuery := newBoolQuery().Filter(
		matchNamespaceQuery,
		newBoolQuery().Filter(filterQuery).MustNot(namespaceDivisionExists),
	)
	queryConverter, err := s.visibilityStore.newQueryConverter(
		testNamespace,
		chasmMapper,
		chasm.UnspecifiedArchetypeID,
	)
	s.NoError(err)
	p, err := s.visibilityStore.buildSearchParametersInternal(request, queryConverter)
	s.NoError(err)
	s.False(p.QueryTime.IsZero())
	p.QueryTime = time.Time{}
	s.Equal(&client.SearchParameters{
		Index:       testIndex,
		Query:       boolQuery,
		SearchAfter: nil,
		PageSize:    testPageSize,
		Sorter:      defaultSorter,
	}, p)

	request.Query = `ChasmStatus = 'active' ORDER BY ChasmStatus`
	filterQuery = newTermQuery("TemporalKeyword01", "active")
	boolQuery = newBoolQuery().Filter(
		matchNamespaceQuery,
		newBoolQuery().Filter(filterQuery).MustNot(namespaceDivisionExists),
	)
	s.mockMetricsHandler.EXPECT().WithTags(metrics.NamespaceTag(request.NamespaceName.String())).
		Return(s.mockMetricsHandler).AnyTimes()
	s.mockMetricsHandler.EXPECT().Counter(metrics.ElasticsearchCustomOrderByClauseCount.Name()).
		Return(metrics.NoopCounterMetricFunc)
	queryConverter, err = s.visibilityStore.newQueryConverter(
		testNamespace,
		chasmMapper,
		chasm.UnspecifiedArchetypeID,
	)
	s.NoError(err)
	p, err = s.visibilityStore.buildSearchParametersInternal(request, queryConverter)
	s.NoError(err)
	s.False(p.QueryTime.IsZero())
	p.QueryTime = time.Time{}
	s.Equal(&client.SearchParameters{
		Index:       testIndex,
		Query:       boolQuery,
		SearchAfter: nil,
		PageSize:    testPageSize,
		Sorter: []elastic.Sorter{
			elastic.NewFieldSort("TemporalKeyword01").Asc().Missing("_last"),
			elastic.NewFieldSort(sadefs.RunID).Desc(),
		},
	}, p)
}

func (s *ESVisibilitySuite) TestParseESDoc_ChasmSearchAttributes() {
	chasmMapper := chasm.NewTestVisibilitySearchAttributesMapper(
		map[string]string{
			"TemporalBool01":     "ChasmCompleted",
			"TemporalKeyword01":  "ChasmStatus",
			"TemporalInt01":      "ChasmCount",
			"TemporalDouble01":   "ChasmScore",
			"TemporalDatetime01": "ChasmStartTime",
		},
		map[string]enumspb.IndexedValueType{
			"TemporalBool01":     enumspb.INDEXED_VALUE_TYPE_BOOL,
			"TemporalKeyword01":  enumspb.INDEXED_VALUE_TYPE_KEYWORD,
			"TemporalInt01":      enumspb.INDEXED_VALUE_TYPE_INT,
			"TemporalDouble01":   enumspb.INDEXED_VALUE_TYPE_DOUBLE,
			"TemporalDatetime01": enumspb.INDEXED_VALUE_TYPE_DATETIME,
		},
	)

	saTypeMap := searchattribute.TestEsNameTypeMap()
	docSource := []byte(`{
		"ExecutionStatus": "Completed",
		"NamespaceId": "bfd5c907-f899-4baf-a7b2-2ab85e623ebd",
		"RunId": "e481009e-14b3-45ae-91af-dce6e2a88365",
		"StartTime": "2021-06-11T15:04:07.980-07:00",
		"WorkflowId": "6bfbc1e5-6ce4-4e22-bbfb-e0faa9a7a604-1-2256",
		"WorkflowType": "TestWorkflowExecute",
		"TemporalBool01": true,
		"TemporalKeyword01": "active",
		"TemporalInt01": 42,
		"TemporalDouble01": 3.14,
		"TemporalDatetime01": "2018-06-07T15:04:05.123456789-08:00"
	}`)

	info, err := s.visibilityStore.ParseESDoc("", docSource, saTypeMap, chasmMapper)
	s.NoError(err)
	s.NotNil(info)
	s.Equal("6bfbc1e5-6ce4-4e22-bbfb-e0faa9a7a604-1-2256", info.WorkflowID)
	s.Equal("e481009e-14b3-45ae-91af-dce6e2a88365", info.RunID)
	s.Equal("TestWorkflowExecute", info.TypeName)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, info.Status)

	// Search attributes are now combined (CHASM + custom) in encoded form
	s.NotNil(info.SearchAttributes)
	s.NotNil(info.SearchAttributes.GetIndexedFields())
	// Verify CHASM search attributes are present in encoded form
	s.Contains(info.SearchAttributes.GetIndexedFields(), "TemporalBool01")
	s.Contains(info.SearchAttributes.GetIndexedFields(), "TemporalKeyword01")
	s.Contains(info.SearchAttributes.GetIndexedFields(), "TemporalInt01")
	s.Contains(info.SearchAttributes.GetIndexedFields(), "TemporalDouble01")
	s.Contains(info.SearchAttributes.GetIndexedFields(), "TemporalDatetime01")
}

func (s *ESVisibilitySuite) TestParseESDoc_ChasmSearchAttributes_NoMapper() {
	saTypeMap := searchattribute.TestEsNameTypeMap()
	docSource := []byte(`{
		"ExecutionStatus": "Completed",
		"NamespaceId": "bfd5c907-f899-4baf-a7b2-2ab85e623ebd",
		"RunId": "e481009e-14b3-45ae-91af-dce6e2a88365",
		"StartTime": "2021-06-11T15:04:07.980-07:00",
		"WorkflowId": "6bfbc1e5-6ce4-4e22-bbfb-e0faa9a7a604-1-2256",
		"WorkflowType": "TestWorkflowExecute",
		"TemporalBool01": true,
		"TemporalKeyword01": "active"
	}`)

	info, err := s.visibilityStore.ParseESDoc("", docSource, saTypeMap, nil)
	s.NoError(err)
	s.NotNil(info)
	// Without a chasmMapper, CHASM attributes (TemporalBool01, TemporalKeyword01) are not registered
	// in the type map, so they are ignored as unknown fields. Only system fields are parsed.
	// Search attributes should be nil or empty since there are no custom search attributes in this doc.
	if info.SearchAttributes != nil {
		s.Empty(info.SearchAttributes.GetIndexedFields())
	}
}

func TestPaginationDatetimeFormat(t *testing.T) {
	testCases := []struct {
		name string
		in   time.Time
		out  string
	}{
		{
			name: "zero nanos",
			in:   time.Date(2023, 4, 5, 6, 7, 8, 0, time.UTC),
			out:  "2023-04-05T06:07:08.000000000Z",
		},
		{
			name: "full nanos",
			in:   time.Date(2023, 4, 5, 6, 7, 8, 123456789, time.UTC),
			out:  "2023-04-05T06:07:08.123456789Z",
		},
		{
			name: "trailing zeros in nanos",
			in:   time.Date(2023, 4, 5, 6, 7, 8, 123000000, time.UTC),
			out:  "2023-04-05T06:07:08.123000000Z",
		},
		{
			name: "leading zeros in nanos",
			in:   time.Date(2023, 4, 5, 6, 7, 8, 42, time.UTC),
			out:  "2023-04-05T06:07:08.000000042Z",
		},
		{
			name: "unix epoch",
			in:   time.Unix(0, 0).UTC(),
			out:  "1970-01-01T00:00:00.000000000Z",
		},
		{
			name: "positive timezone offset",
			in:   time.Date(2023, 4, 5, 6, 7, 8, 0, time.FixedZone("", 2*60*60+30*60)),
			out:  "2023-04-05T06:07:08.000000000+02:30",
		},
		{
			name: "negative timezone offset",
			in:   time.Date(2023, 4, 5, 6, 7, 8, 123456789, time.FixedZone("", -5*60*60)),
			out:  "2023-04-05T06:07:08.123456789-05:00",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			out := tc.in.Format(paginationDatetimeFormat)
			r.Equal(tc.out, out)
			// The formatted value must remain a valid RFC3339 datetime, and parsing it back must
			// return the original instant.
			parsed, err := time.Parse(time.RFC3339Nano, out)
			r.NoError(err)
			r.True(tc.in.Equal(parsed), "expected %v, got %v", tc.in, parsed)
		})
	}
}
