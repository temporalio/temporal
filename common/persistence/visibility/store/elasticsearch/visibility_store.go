package elasticsearch

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/olivere/elastic/v7"
	"github.com/temporalio/sqlparser"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/visibilityservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/client"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/esconfig"
	"go.temporal.io/server/common/persistence/visibility/store/query"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/util"
)

const (
	delimiter = "~"

	// paginationDatetimeFormat is a copy from time.RFC3339Nano, but always writes
	// the nanos component.
	// Used only for formatting time.Time in the pagination filter.
	paginationDatetimeFormat = "2006-01-02T15:04:05.000000000Z07:00"
)

type (
	VisibilityStore struct {
		esClient                       client.Client
		index                          string
		searchAttributesProvider       searchattribute.Provider
		searchAttributesMapperProvider searchattribute.MapperProvider
		namespaceRegistry              namespace.Registry
		chasmRegistry                  *chasm.Registry
		processor                      Processor
		processorAckTimeout            dynamicconfig.DurationPropertyFn
		disableOrderByClause           dynamicconfig.BoolPropertyFnWithNamespaceFilter
		enableManualPagination         dynamicconfig.BoolPropertyFnWithNamespaceFilter
		enableNamespaceFirstListSort   dynamicconfig.BoolPropertyFn
		metricsHandler                 metrics.Handler
		logger                         log.Logger

		// The index sort can't change once the index exists, so the first List that reads it caches the result.
		indexSortMu        sync.Mutex
		indexSortKnown     atomic.Bool
		namespaceFirstSort bool
	}

	visibilityPageToken struct {
		SearchAfter []any
		// QueryTime is the reference time used to resolve NOW() in the query. It is set on the
		// first page so that all pages of the same query use the same time.
		QueryTime *time.Time
	}

	esQueryParams struct {
		Query   elastic.Query
		Sorter  []elastic.Sorter
		GroupBy []string
	}

	fieldSort struct {
		name          string
		desc          bool
		missing_first bool
	}

	searchParametersInternal struct {
		NamespaceName namespace.Name
		NamespaceID   namespace.ID
		Query         string
		PageSize      int
		NextPageToken []byte
	}

	// VisibilityStoreOption sets an optional part of the store's configuration in NewVisibilityStore.
	VisibilityStoreOption func(*VisibilityStore)
)

var _ store.VisibilityStore = (*VisibilityStore)(nil)
var _ store.AdminVisibilityStore = (*VisibilityStore)(nil)

var (
	errUnexpectedJSONFieldType = errors.New("unexpected JSON field type")

	minTime         = time.Unix(0, 0).UTC()
	maxTime         = time.Unix(0, math.MaxInt64).UTC()
	maxStringLength = 32766

	// Default sorter uses the sorting order defined in the index template.
	// It is indirectly built so buildPaginationQuery can have access to
	// the field names to build the page query from the token.
	defaultSorterFields = []fieldSort{
		{sadefs.CloseTime, true, true},
		{sadefs.StartTime, true, true},
	}

	defaultSorter = func() []elastic.Sorter {
		ret := make([]elastic.Sorter, 0, len(defaultSorterFields))
		for _, item := range defaultSorterFields {
			fs := elastic.NewFieldSort(item.name)
			if item.desc {
				fs.Desc()
			}
			if item.missing_first {
				fs.Missing("_first")
			} else {
				fs.Missing("_last")
			}
			ret = append(ret, fs)
		}
		return ret
	}()

	// namespaceFirstSorter replaces defaultSorter on an index sorted by NamespaceId first. ES can stop a sorted
	// search early only when the query sort is a prefix of the index sort, and every List filters on one namespace, so
	// the extra field doesn't change the order of results.
	namespaceFirstSorter = append(
		[]elastic.Sorter{elastic.NewFieldSort(sadefs.NamespaceID).Asc().Missing("_last")},
		defaultSorter...,
	)

	docSorter = []elastic.Sorter{
		elastic.SortByDoc{},
	}
)

// NewVisibilityStore create a visibility store connecting to ElasticSearch
func NewVisibilityStore(
	cfg *esconfig.Config,
	processorConfig *esconfig.ProcessorConfig,
	searchAttributesProvider searchattribute.Provider,
	searchAttributesMapperProvider searchattribute.MapperProvider,
	namespaceRegistry namespace.Registry,
	chasmRegistry *chasm.Registry,
	disableOrderByClause dynamicconfig.BoolPropertyFnWithNamespaceFilter,
	enableManualPagination dynamicconfig.BoolPropertyFnWithNamespaceFilter,
	metricsHandler metrics.Handler,
	logger log.Logger,
	opts ...VisibilityStoreOption,
) (*VisibilityStore, error) {
	esClient, err := client.NewClient(cfg, nil, logger)
	if err != nil {
		return nil, fmt.Errorf("unable to create Elasticsearch client (URL = %v, username = %q): %w",
			cfg.URL.Redacted(), cfg.Username, err)
	}
	var (
		processor           Processor
		processorAckTimeout dynamicconfig.DurationPropertyFn
	)
	if processorConfig != nil {
		processor = NewProcessor(processorConfig, esClient, logger, metricsHandler)
		processor.Start()
		processorAckTimeout = processorConfig.ESProcessorAckTimeout
	}
	s := &VisibilityStore{
		esClient:                       esClient,
		index:                          cfg.GetVisibilityIndex(),
		searchAttributesProvider:       searchAttributesProvider,
		searchAttributesMapperProvider: searchAttributesMapperProvider,
		namespaceRegistry:              namespaceRegistry,
		chasmRegistry:                  chasmRegistry,
		processor:                      processor,
		processorAckTimeout:            processorAckTimeout,
		disableOrderByClause:           disableOrderByClause,
		enableManualPagination:         enableManualPagination,
		enableNamespaceFirstListSort:   dynamicconfig.GetBoolPropertyFn(false),
		metricsHandler:                 metricsHandler.WithTags(metrics.OperationTag(metrics.ElasticsearchVisibility)),
		logger:                         logger,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

// WithNamespaceFirstListSort sets the switch for sorting List by NamespaceId first on an index sorted by NamespaceId
// first. Without this option the store never does.
func WithNamespaceFirstListSort(enabled dynamicconfig.BoolPropertyFn) VisibilityStoreOption {
	return func(s *VisibilityStore) {
		s.enableNamespaceFirstListSort = enabled
	}
}

func (s *VisibilityStore) Close() {
	if s.processor != nil {
		s.processor.Stop()
	}
}

func (s *VisibilityStore) GetName() string {
	return esconfig.PersistenceName
}

func (s *VisibilityStore) GetIndexName() string {
	return s.index
}

func (s *VisibilityStore) GetEsClient() client.Client {
	return s.esClient
}

func (s *VisibilityStore) GetSearchAttributesProvider() searchattribute.Provider {
	return s.searchAttributesProvider
}

func (s *VisibilityStore) ValidateCustomSearchAttributes(
	searchAttributes map[string]any,
) (map[string]any, error) {
	validatedSearchAttributes := make(map[string]any, len(searchAttributes))
	var invalidValueErrs []error
	for saName, saValue := range searchAttributes {
		var err error
		switch value := saValue.(type) {
		case time.Time:
			err = validateDatetime(value)
		case []time.Time:
			for _, item := range value {
				if err = validateDatetime(item); err != nil {
					break
				}
			}
		case string:
			err = validateString(value)
		case []string:
			for _, item := range value {
				if err = validateString(item); err != nil {
					break
				}
			}
		}
		if err != nil {
			invalidValueErrs = append(invalidValueErrs, err)
			continue
		}
		validatedSearchAttributes[saName] = saValue
	}
	var retError error
	if len(invalidValueErrs) > 0 {
		retError = store.NewVisibilityStoreInvalidValuesError(invalidValueErrs)
	}
	return validatedSearchAttributes, retError
}

func (s *VisibilityStore) RecordWorkflowExecutionStarted(
	ctx context.Context,
	request *store.InternalRecordWorkflowExecutionStartedRequest,
) error {
	visibilityTaskKey := GetVisibilityTaskKey(request.ShardID, request.TaskID)
	doc, err := s.GenerateESDoc(request.InternalVisibilityRequestBase, visibilityTaskKey)
	if err != nil {
		return err
	}

	return s.addBulkIndexRequestAndWait(ctx, request.InternalVisibilityRequestBase, doc, visibilityTaskKey)
}

func (s *VisibilityStore) RecordWorkflowExecutionClosed(
	ctx context.Context,
	request *store.InternalRecordWorkflowExecutionClosedRequest,
) error {
	visibilityTaskKey := GetVisibilityTaskKey(request.ShardID, request.TaskID)
	doc, err := s.GenerateClosedESDoc(request, visibilityTaskKey)
	if err != nil {
		return err
	}

	return s.addBulkIndexRequestAndWait(ctx, request.InternalVisibilityRequestBase, doc, visibilityTaskKey)
}

func (s *VisibilityStore) UpsertWorkflowExecution(
	ctx context.Context,
	request *store.InternalUpsertWorkflowExecutionRequest,
) error {
	visibilityTaskKey := GetVisibilityTaskKey(request.ShardID, request.TaskID)
	doc, err := s.GenerateESDoc(request.InternalVisibilityRequestBase, visibilityTaskKey)
	if err != nil {
		return err
	}

	return s.addBulkIndexRequestAndWait(ctx, request.InternalVisibilityRequestBase, doc, visibilityTaskKey)
}

func (s *VisibilityStore) DeleteWorkflowExecution(
	ctx context.Context,
	request *manager.VisibilityDeleteWorkflowExecutionRequest,
) error {
	docID := GetDocID(request.WorkflowID, request.RunID)

	bulkDeleteRequest := &client.BulkableRequest{
		Index:       s.index,
		ID:          docID,
		Version:     request.TaskID,
		RequestType: client.BulkableRequestTypeDelete,
	}

	return s.AddBulkRequestAndWait(ctx, bulkDeleteRequest, docID)
}

func GetDocID(workflowID string, runID string) string {
	// From Elasticsearch doc: _id is limited to 512 bytes in size and larger values will be rejected.
	const maxDocIDLength = 512
	// Generally runID is guid and this should never be the case.
	if len(runID)+len(delimiter) >= maxDocIDLength {
		return util.TruncateUTF8(runID, maxDocIDLength)
	}

	if len(workflowID)+len(runID)+len(delimiter) > maxDocIDLength {
		workflowID = util.TruncateUTF8(workflowID, maxDocIDLength-len(runID)-len(delimiter))
	}

	return workflowID + delimiter + runID
}

func GetVisibilityTaskKey(shardID int32, taskID int64) string {
	return strconv.FormatInt(int64(shardID), 10) + delimiter + strconv.FormatInt(taskID, 10)
}

func (s *VisibilityStore) addBulkIndexRequestAndWait(
	ctx context.Context,
	request *store.InternalVisibilityRequestBase,
	esDoc map[string]any,
	visibilityTaskKey string,
) error {
	bulkIndexRequest := &client.BulkableRequest{
		Index:       s.index,
		ID:          GetDocID(request.WorkflowID, request.RunID),
		Version:     request.TaskID,
		RequestType: client.BulkableRequestTypeIndex,
		Doc:         esDoc,
	}

	return s.AddBulkRequestAndWait(ctx, bulkIndexRequest, visibilityTaskKey)
}

func (s *VisibilityStore) AddBulkRequestAndWait(
	_ context.Context,
	bulkRequest *client.BulkableRequest,
	visibilityTaskKey string,
) error {
	s.checkProcessor()

	// Add method is blocking. If bulk processor is busy flushing previous bulk, request will wait here.
	ackF := s.processor.Add(bulkRequest, visibilityTaskKey)

	// processorAckTimeout is a maximum duration for bulk processor to commit the bulk and unblock the `ackF`.
	// The default value is 30s, and this timeout should never have happened,
	// because Elasticsearch must process a bulk within the 30s.
	// Parent context is not respected here because it has shorter timeout (3s),
	// which might already expired here due to wait at Add method above.
	ctx, cancel := context.WithTimeout(context.Background(), s.processorAckTimeout())
	defer cancel()
	ack, err := ackF.Get(ctx)

	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return &persistence.TimeoutError{Msg: fmt.Sprintf("visibility task timed out waiting for ACK after %v", s.processorAckTimeout())}
		}
		// Returns non-retryable Internal error here because these errors are unexpected.
		// Visibility task processor retries all errors though; therefore, new request will be generated for the same visibility task.
		return serviceerror.NewInternalf("visibility task received error: %v", err)
	}

	if !ack {
		// Returns retryable Unavailable error here because NACK from bulk processor
		// means that this request wasn't processed successfully and needs to be retried.
		// Visibility task processor retries all errors anyway, therefore, new request will be generated for the same visibility task.
		return serviceerror.NewUnavailable("visibility task received NACK")
	}
	return nil
}

func (s *VisibilityStore) checkProcessor() {
	if s.processor == nil {
		// must be a bug, check history setup
		panic("Elasticsearch processor is nil")
	}
	if s.processorAckTimeout == nil {
		// must be a bug, check history setup
		panic("config.ESProcessorAckTimeout is nil")
	}
}

func (s *VisibilityStore) ListWorkflowExecutions(
	ctx context.Context,
	request *manager.ListWorkflowExecutionsRequestV2,
) (*store.InternalListExecutionsResponse, error) {
	queryConverter, err := s.newQueryConverter(
		request.Namespace,
		nil, // chasmMapper
		chasm.UnspecifiedArchetypeID,
	)
	if err != nil {
		return nil, err
	}

	p, err := s.buildSearchParametersInternal(
		&searchParametersInternal{
			NamespaceName: request.Namespace,
			NamespaceID:   request.NamespaceID,
			Query:         request.Query,
			PageSize:      request.PageSize,
			NextPageToken: request.NextPageToken,
		},
		queryConverter,
	)
	if err != nil {
		return nil, err
	}

	searchResult, err := s.searchList(ctx, p, request.NamespaceID)
	if err != nil {
		return nil, ConvertElasticsearchClientError(
			metrics.VisibilityPersistenceListWorkflowExecutionsScope,
			err,
			s.logger,
		)
	}

	return s.GetListWorkflowExecutionsResponse(searchResult, request.PageSize, nil, p.QueryTime)
}

func (s *VisibilityStore) ListChasmExecutions(
	ctx context.Context,
	request *visibilityservice.ListChasmExecutionsRequest,
) (*store.InternalListExecutionsResponse, error) {
	rc, ok := s.chasmRegistry.ComponentByID(request.ArchetypeId)
	if !ok {
		return nil, serviceerror.NewInvalidArgumentf("unknown archetype ID: %d", request.ArchetypeId)
	}
	chasmMapper := rc.SearchAttributesMapper()

	queryConverter, err := s.newQueryConverter(
		namespace.Name(request.Namespace),
		chasmMapper,
		request.ArchetypeId,
	)
	if err != nil {
		return nil, err
	}

	p, err := s.buildSearchParametersInternal(
		&searchParametersInternal{
			NamespaceName: namespace.Name(request.Namespace),
			NamespaceID:   namespace.ID(request.NamespaceId),
			Query:         request.Query,
			PageSize:      int(request.PageSize),
			NextPageToken: request.NextPageToken,
		},
		queryConverter,
	)
	if err != nil {
		return nil, err
	}

	searchResult, err := s.searchList(ctx, p, namespace.ID(request.NamespaceId))
	if err != nil {
		return nil, ConvertElasticsearchClientError(
			metrics.VisibilityPersistenceListChasmExecutionsScope,
			err,
			s.logger,
		)
	}

	return s.GetListWorkflowExecutionsResponse(searchResult, int(request.PageSize), chasmMapper, p.QueryTime)
}

func (s *VisibilityStore) CountChasmExecutions(
	ctx context.Context,
	request *visibilityservice.CountChasmExecutionsRequest,
) (*store.InternalCountExecutionsResponse, error) {
	rc, ok := s.chasmRegistry.ComponentByID(request.ArchetypeId)
	if !ok {
		return nil, serviceerror.NewInvalidArgumentf("unknown archetype ID: %d", request.ArchetypeId)
	}
	chasmMapper := rc.SearchAttributesMapper()

	queryConverter, err := s.newQueryConverter(
		namespace.Name(request.Namespace),
		chasmMapper,
		request.ArchetypeId,
	)
	if err != nil {
		return nil, err
	}

	queryParams, err := s.convertQuery(
		namespace.ID(request.NamespaceId),
		queryConverter,
		request.Query,
	)
	if err != nil {
		return nil, err
	}

	if len(queryParams.GroupBy) > 0 {
		return s.countGroupByExecutions(
			ctx,
			queryParams,
			chasmMapper,
			metrics.VisibilityPersistenceCountChasmExecutionsScope,
		)
	}

	count, err := s.esClient.Count(ctx, s.index, queryParams.Query)
	if err != nil {
		return nil, ConvertElasticsearchClientError(
			metrics.VisibilityPersistenceCountChasmExecutionsScope,
			err,
			s.logger,
		)
	}

	return &store.InternalCountExecutionsResponse{Count: count}, nil
}

func (s *VisibilityStore) CountWorkflowExecutions(
	ctx context.Context,
	request *manager.CountWorkflowExecutionsRequest,
) (*store.InternalCountExecutionsResponse, error) {
	queryConverter, err := s.newQueryConverter(
		request.Namespace,
		nil, // chasmMapper
		chasm.UnspecifiedArchetypeID,
	)
	if err != nil {
		return nil, err
	}

	queryParams, err := s.convertQuery(request.NamespaceID, queryConverter, request.Query)
	if err != nil {
		return nil, err
	}

	if len(queryParams.GroupBy) > 0 {
		return s.countGroupByExecutions(
			ctx,
			queryParams,
			nil, // chasmMapper
			metrics.VisibilityPersistenceCountWorkflowExecutionsScope,
		)
	}

	count, err := s.esClient.Count(ctx, s.index, queryParams.Query)
	if err != nil {
		return nil, ConvertElasticsearchClientError(
			metrics.VisibilityPersistenceCountWorkflowExecutionsScope,
			err,
			s.logger,
		)
	}

	return &store.InternalCountExecutionsResponse{Count: count}, nil
}

// newGroupByTermsAgg builds a terms aggregation for a GROUP BY field. For
// TemporalNamespaceDivision, default-division workflows are indexed without the
// field, so a plain terms aggregation would silently drop them. Missing("")
// buckets those documents under the empty string so they are counted as the
// default division.
func newGroupByTermsAgg(field string) *elastic.TermsAggregation {
	agg := elastic.NewTermsAggregation().Field(field)
	if field == sadefs.TemporalNamespaceDivision {
		agg = agg.Missing("")
	}
	return agg
}

func (s *VisibilityStore) countGroupByExecutions(
	ctx context.Context,
	queryParams *esQueryParams,
	chasmMapper *chasm.VisibilitySearchAttributesMapper,
	operation string,
) (*store.InternalCountExecutionsResponse, error) {
	groupByFields := queryParams.GroupBy

	// Elasticsearch aggregation is nested. so need to loop backwards to build it.
	// Example: when grouping by (field1, field2), the object looks like
	// {
	//   "aggs": {
	//     "field1": {
	//       "terms": {
	//         "field": "field1"
	//       },
	//       "aggs": {
	//         "field2": {
	//           "terms": {
	//             "field": "field2"
	//           }
	//         }
	//       }
	//     }
	//   }
	// }
	termsAgg := newGroupByTermsAgg(groupByFields[len(groupByFields)-1])
	for i := len(groupByFields) - 2; i >= 0; i-- {
		termsAgg = newGroupByTermsAgg(groupByFields[i]).
			SubAggregation(groupByFields[i+1], termsAgg)
	}
	esResponse, err := s.esClient.CountGroupBy(
		ctx,
		s.index,
		queryParams.Query,
		groupByFields[0],
		termsAgg,
	)
	if err != nil {
		return nil, ConvertElasticsearchClientError(operation, err, s.logger)
	}
	return s.parseCountGroupByResponse(esResponse, groupByFields, chasmMapper)
}

func (s *VisibilityStore) GetWorkflowExecution(
	ctx context.Context,
	request *manager.GetWorkflowExecutionRequest,
) (*store.InternalGetWorkflowExecutionResponse, error) {
	docID := GetDocID(request.WorkflowID, request.RunID)
	result, err := s.esClient.Get(ctx, s.index, docID)
	if err != nil {
		return nil, ConvertElasticsearchClientError(
			metrics.VisibilityPersistenceGetWorkflowExecutionScope,
			err,
			s.logger,
		)
	}

	typeMap, err := s.searchAttributesProvider.GetSearchAttributes(s.index, false)
	if err != nil {
		return nil, serviceerror.NewUnavailablef(
			"unable to read search attribute types: %v", err,
		)
	}

	if !result.Found {
		return nil, serviceerror.NewNotFoundf(
			"Workflow execution with RunId %s not found", request.RunID,
		)
	}

	workflowExecutionInfo, err := s.ParseESDoc(result.Id, result.Source, typeMap, nil)
	if err != nil {
		return nil, err
	}

	return &store.InternalGetWorkflowExecutionResponse{
		Execution: workflowExecutionInfo,
	}, nil
}

func (s *VisibilityStore) buildSearchParametersInternal(
	params *searchParametersInternal,
	queryConverter *query.QueryConverter[elastic.Query],
) (*client.SearchParameters, error) {
	pageToken, err := s.deserializePageToken(params.NextPageToken)
	if err != nil {
		return nil, err
	}
	queryTime := time.Now().UTC()
	if pageToken != nil && pageToken.QueryTime != nil {
		queryTime = pageToken.QueryTime.UTC()
	}
	queryConverter.WithQueryTime(queryTime)

	queryParams, err := s.convertQuery(params.NamespaceID, queryConverter, params.Query)
	if err != nil {
		return nil, err
	}

	searchParams := &client.SearchParameters{
		Index:     s.index,
		PageSize:  params.PageSize,
		Query:     queryParams.Query,
		QueryTime: queryTime,
	}

	if len(queryParams.GroupBy) > 0 {
		return nil, serviceerror.NewInvalidArgument("GROUP BY clause is not supported")
	}

	// TODO(rodrigozhou): investigate possible solutions to slow ORDER BY.
	// ORDER BY clause can be slow if there is a large number of documents and
	// using a field that was not indexed by ES. Since slow queries can block
	// writes for unreasonably long, this option forbids the usage of ORDER BY
	// clause to prevent slow down issues.
	if s.disableOrderByClause(params.NamespaceName.String()) && len(queryParams.Sorter) > 0 {
		return nil, serviceerror.NewInvalidArgument("ORDER BY clause is not supported")
	}

	if len(queryParams.Sorter) > 0 {
		// If params.Sorter is not empty, then it's using custom order by.
		s.metricsHandler.WithTags(metrics.NamespaceTag(params.NamespaceName.String())).
			Counter(metrics.ElasticsearchCustomOrderByClauseCount.Name()).Record(1)
	}

	searchParams.Sorter, err = s.GetListFieldSorter(queryParams.Sorter)
	if err != nil {
		return nil, err
	}

	err = s.processPageToken(searchParams, pageToken, params.NamespaceName)
	if err != nil {
		return nil, err
	}

	return searchParams, nil
}

// searchList runs a List search. With VisibilityEnableNamespaceFirstListSort on and an index sorted by NamespaceId
// first, it searches with namespaceFirstSorter instead of defaultSorter, and drops the NamespaceId sort value from each
// hit so page tokens keep the defaultSorter format. A token from either sort then works with the other, which matters
// while a dual visibility setup reads one store's tokens from the other.
func (s *VisibilityStore) searchList(
	ctx context.Context,
	p *client.SearchParameters,
	namespaceID namespace.ID,
) (*elastic.SearchResult, error) {
	// A search across namespaces, such as an admin List without one, would come back in a different order.
	if !s.enableNamespaceFirstListSort() || namespaceID == namespace.EmptyID || !isDefaultSorter(p.Sorter) {
		return s.esClient.Search(ctx, p)
	}
	namespaceFirst, err := s.isNamespaceFirstIndex(ctx)
	if err != nil {
		return nil, err
	}
	if !namespaceFirst {
		return s.esClient.Search(ctx, p)
	}

	nsp := *p
	nsp.Sorter = namespaceFirstSorter
	if len(p.SearchAfter) > 0 {
		nsp.SearchAfter = append([]any{namespaceID.String()}, p.SearchAfter...)
	}
	result, err := s.esClient.Search(ctx, &nsp)
	if err != nil || result == nil || result.Hits == nil {
		return result, err
	}
	for _, hit := range result.Hits.Hits {
		if len(hit.Sort) > 0 {
			hit.Sort = hit.Sort[1:]
		}
	}
	return result, nil
}

// isNamespaceFirstIndex reports whether the index sort starts with NamespaceId. Until a read of the index settings
// succeeds, every List that asks fails, the same as it would if it couldn't reach ES.
func (s *VisibilityStore) isNamespaceFirstIndex(ctx context.Context) (bool, error) {
	if s.indexSortKnown.Load() {
		return s.namespaceFirstSort, nil
	}
	s.indexSortMu.Lock()
	defer s.indexSortMu.Unlock()
	if s.indexSortKnown.Load() {
		return s.namespaceFirstSort, nil
	}
	settings, err := s.esClient.GetIndexSettings(ctx, s.index)
	if err != nil {
		return false, fmt.Errorf("unable to read the index sort of %s: %w", s.index, err)
	}
	s.namespaceFirstSort = isNamespaceFirstIndexSort(settings)
	s.indexSortKnown.Store(true)
	s.logger.Info("Read the visibility index sort",
		tag.ESIndex(s.index), tag.NewBoolTag("namespace-first", s.namespaceFirstSort))
	return s.namespaceFirstSort, nil
}

func (s *VisibilityStore) processPageToken(
	params *client.SearchParameters,
	pageToken *visibilityPageToken,
	namespaceName namespace.Name,
) error {
	if pageToken == nil {
		return nil
	}
	if len(pageToken.SearchAfter) == 0 {
		return nil
	}
	if len(pageToken.SearchAfter) != len(params.Sorter) {
		return serviceerror.NewInvalidArgumentf(
			"invalid page token for given sort fields: expected %d fields, got %d",
			len(params.Sorter),
			len(pageToken.SearchAfter),
		)
	}
	if !s.enableManualPagination(namespaceName.String()) || !isDefaultSorter(params.Sorter) {
		params.SearchAfter = pageToken.SearchAfter
		return nil
	}

	if params.Query == nil {
		params.Query = newBoolQuery()
	}

	bq, ok := params.Query.(*boolQuery)
	if !ok {
		return serviceerror.NewInternalf(
			"unexpected query type: expected %T, got %T",
			&boolQuery{},
			params.Query,
		)
	}

	saTypeMap, err := s.searchAttributesProvider.GetSearchAttributes(s.index, false)
	if err != nil {
		return serviceerror.NewUnavailablef(
			"unable to read search attribute types: %v", err,
		)
	}

	// Build a pagination search query for default sorter.
	shouldQueries, err := buildPaginationQuery(defaultSorterFields, pageToken.SearchAfter, saTypeMap)
	if err != nil {
		return err
	}

	if len(bq.shouldClauses) > 0 {
		params.Query = newBoolQuery().Filter(params.Query).Should(shouldQueries...)
	} else {
		bq.Should(shouldQueries...)
	}
	return nil
}

func (s *VisibilityStore) convertQuery(
	namespaceID namespace.ID,
	queryConverter *query.QueryConverter[elastic.Query],
	queryString string,
) (res *esQueryParams, err error) {
	defer func() {
		// Convert ConverterError to InvalidArgument and pass through all other errors (which should be
		// only mapper errors).
		if converterErr, ok := errors.AsType[*query.ConverterError](err); ok {
			err = converterErr.ToInvalidArgument()
		}
	}()

	queryParams, err := queryConverter.Convert(queryString)
	if err != nil {
		return nil, err
	}

	if namespaceID != namespace.EmptyID {
		// queryParams.QueryExpr may be nil (e.g. "GROUP BY TemporalNamespaceDivision"
		// with no other filter, which suppresses the default namespace division
		// filter). Avoid adding a nil clause to the bool query, which would panic on
		// serialization.
		namespaceFilter := newBoolQuery().Filter(
			elastic.NewTermQuery(sadefs.NamespaceID, namespaceID.String()),
		)
		if queryParams.QueryExpr != nil {
			namespaceFilter.Filter(queryParams.QueryExpr)
		}
		queryParams.QueryExpr = namespaceFilter
	}

	if _, ok := queryParams.QueryExpr.(*boolQuery); !ok && queryParams.QueryExpr != nil {
		queryParams.QueryExpr = newBoolQuery().Filter(queryParams.QueryExpr)
	}

	orderBy := make([]elastic.Sorter, 0, len(queryParams.OrderBy))
	for _, orderByExpr := range queryParams.OrderBy {
		// query converter is supposed to parse the expression and convert to SAColumn
		colName, ok := orderByExpr.Expr.(*query.SAColumn)
		if !ok {
			return nil, query.NewConverterError(
				"%s: unexpected field in 'ORDER BY' clause: %s",
				query.NotSupportedErrMessage,
				sqlparser.String(orderByExpr),
			)
		}
		fieldSort := elastic.NewFieldSort(colName.FieldName).Missing("_last")
		if orderByExpr.Direction == sqlparser.DescScr {
			fieldSort = fieldSort.Desc()
		}
		orderBy = append(orderBy, fieldSort)
	}

	groupBy := make([]string, 0, len(queryParams.GroupBy))
	for _, field := range queryParams.GroupBy {
		groupBy = append(groupBy, field.FieldName)
	}

	return &esQueryParams{
		Query:   queryParams.QueryExpr,
		Sorter:  orderBy,
		GroupBy: groupBy,
	}, nil
}

func (s *VisibilityStore) newQueryConverter(
	namespaceName namespace.Name,
	chasmMapper *chasm.VisibilitySearchAttributesMapper,
	archetypeID chasm.ArchetypeID,
) (*query.QueryConverter[elastic.Query], error) {
	saTypeMap, err := s.searchAttributesProvider.GetSearchAttributes(s.index, false)
	if err != nil {
		return nil, serviceerror.NewUnavailablef("unable to read search attribute types: %v", err)
	}

	var saMapper searchattribute.Mapper
	if namespaceName != namespace.EmptyName {
		saMapper, err = s.searchAttributesMapperProvider.GetMapper(namespaceName)
		if err != nil {
			return nil, err
		}
	}

	queryConverter := NewQueryConverter(
		namespaceName,
		saTypeMap,
		saMapper,
		s.metricsHandler,
		s.logger,
	).WithChasmMapper(chasmMapper).
		WithArchetypeID(archetypeID)

	return queryConverter, nil
}

func (s *VisibilityStore) GetListFieldSorter(fieldSorts []elastic.Sorter) ([]elastic.Sorter, error) {
	if len(fieldSorts) == 0 {
		return defaultSorter, nil
	}
	res := make([]elastic.Sorter, len(fieldSorts)+1)
	copy(res, fieldSorts)
	// RunID is explicit tiebreaker.
	res[len(res)-1] = elastic.NewFieldSort(sadefs.RunID).Desc()

	return res, nil
}

func (s *VisibilityStore) GetListWorkflowExecutionsResponse(
	searchResult *elastic.SearchResult,
	pageSize int,
	chasmMapper *chasm.VisibilitySearchAttributesMapper,
	queryTime time.Time,
) (*store.InternalListExecutionsResponse, error) {
	if searchResult.Hits == nil || len(searchResult.Hits.Hits) == 0 {
		return &store.InternalListExecutionsResponse{}, nil
	}

	typeMap, err := s.searchAttributesProvider.GetSearchAttributes(s.index, false)
	if err != nil {
		return nil, serviceerror.NewUnavailablef("unable to read search attribute types: %v", err)
	}

	response := &store.InternalListExecutionsResponse{
		Executions: make([]*store.InternalExecutionInfo, 0, len(searchResult.Hits.Hits)),
	}
	var lastHitSort []any
	for _, hit := range searchResult.Hits.Hits {
		workflowExecutionInfo, err := s.ParseESDoc(hit.Id, hit.Source, typeMap, chasmMapper)
		if err != nil {
			return nil, err
		}
		response.Executions = append(response.Executions, workflowExecutionInfo)
		lastHitSort = hit.Sort
	}

	if len(searchResult.Hits.Hits) == pageSize { // this means the response might not the last page
		response.NextPageToken, err = s.serializePageToken(&visibilityPageToken{
			SearchAfter: lastHitSort,
			QueryTime:   &queryTime,
		})
		if err != nil {
			return nil, err
		}
	}

	return response, nil
}

func (s *VisibilityStore) deserializePageToken(data []byte) (*visibilityPageToken, error) {
	if len(data) == 0 {
		return nil, nil
	}

	var token *visibilityPageToken
	dec := json.NewDecoder(bytes.NewReader(data))
	// UseNumber will not lose precision on big int64.
	dec.UseNumber()
	err := dec.Decode(&token)
	if err != nil {
		return nil, serviceerror.NewInvalidArgumentf("unable to deserialize page token: %v", err)
	}
	return token, nil
}

func (s *VisibilityStore) serializePageToken(token *visibilityPageToken) ([]byte, error) {
	if token == nil {
		return nil, nil
	}

	data, err := json.Marshal(token)
	if err != nil {
		return nil, serviceerror.NewInternalf("unable to serialize page token: %v", err)
	}
	return data, nil
}

func (s *VisibilityStore) GenerateESDoc(
	request *store.InternalVisibilityRequestBase,
	visibilityTaskKey string,
) (map[string]any, error) {
	doc := map[string]any{
		sadefs.VisibilityTaskKey: visibilityTaskKey,
		sadefs.NamespaceID:       request.NamespaceID,
		sadefs.WorkflowID:        request.WorkflowID,
		sadefs.RunID:             request.RunID,
		sadefs.WorkflowType:      request.WorkflowTypeName,
		sadefs.StartTime:         request.StartTime,
		sadefs.ExecutionTime:     request.ExecutionTime,
		sadefs.ExecutionStatus:   request.Status.String(),
		sadefs.TaskQueue:         request.TaskQueue,
		sadefs.RootWorkflowID:    request.RootWorkflowID,
		sadefs.RootRunID:         request.RootRunID,
	}

	if request.ParentWorkflowID != nil {
		doc[sadefs.ParentWorkflowID] = *request.ParentWorkflowID
	}
	if request.ParentRunID != nil {
		doc[sadefs.ParentRunID] = *request.ParentRunID
	}

	if len(request.Memo.GetData()) > 0 {
		doc[sadefs.Memo] = request.Memo.GetData()
		doc[sadefs.MemoEncoding] = request.Memo.GetEncodingType().String()
	}

	typeMap, err := s.searchAttributesProvider.GetSearchAttributes(s.index, false)
	if err != nil {
		metrics.ElasticsearchDocumentGenerateFailuresCount.With(s.metricsHandler).Record(1)
		return nil, serviceerror.NewUnavailablef("unable to read search attribute types: %v", err)
	}

	searchAttributes, err := searchattribute.Decode(request.SearchAttributes, &typeMap, true)
	if err != nil {
		metrics.ElasticsearchDocumentGenerateFailuresCount.With(s.metricsHandler).Record(1)
		return nil, serviceerror.NewInternalf("unable to decode search attributes: %v", err)
	}
	for name := range request.SearchAttributes.GetIndexedFields() {
		if _, ok := searchAttributes[name]; !ok {
			s.logger.Warn("Skipping unknown search attribute while generating visibility record", tag.String("search-attribute", name))
		}
	}
	// This is to prevent existing tasks to fail indefinitely.
	// If it's only invalid values error, then silently continue without them.
	searchAttributes, err = s.ValidateCustomSearchAttributes(searchAttributes)
	if err != nil {
		if _, ok := err.(*serviceerror.InvalidArgument); !ok {
			return nil, err
		}
	}
	for saName, saValue := range searchAttributes {
		if saValue == nil {
			// If the search attribute value is `nil`, it means that it shouldn't be added to the document.
			// Empty slices are converted to `nil` while decoding.
			continue
		}
		doc[saName] = saValue
	}

	return doc, nil
}

func (s *VisibilityStore) GenerateClosedESDoc(
	request *store.InternalRecordWorkflowExecutionClosedRequest,
	visibilityTaskKey string,
) (map[string]any, error) {
	doc, err := s.GenerateESDoc(request.InternalVisibilityRequestBase, visibilityTaskKey)
	if err != nil {
		return nil, err
	}

	doc[sadefs.CloseTime] = request.CloseTime
	doc[sadefs.ExecutionDuration] = request.ExecutionDuration
	doc[sadefs.HistoryLength] = request.HistoryLength
	doc[sadefs.StateTransitionCount] = request.StateTransitionCount
	doc[sadefs.HistorySizeBytes] = request.HistorySizeBytes

	return doc, nil
}

//nolint:revive // cyclomatic complexity
func (s *VisibilityStore) ParseESDoc(
	docID string,
	docSource json.RawMessage,
	saTypeMap searchattribute.NameTypeMap,
	chasmMapper *chasm.VisibilitySearchAttributesMapper,
) (*store.InternalExecutionInfo, error) {
	logParseError := func(fieldName string, fieldValue any, err error, docID string) error {
		metrics.ElasticsearchDocumentParseFailuresCount.With(s.metricsHandler).Record(1)
		return serviceerror.NewInternalf("unable to parse Elasticsearch document(%s) %q field value %q: %v", docID, fieldName, fieldValue, err)
	}

	var sourceMap map[string]any
	d := json.NewDecoder(bytes.NewReader(docSource))
	// Very important line. See finishParseJSONValue bellow.
	d.UseNumber()
	if err := d.Decode(&sourceMap); err != nil {
		metrics.ElasticsearchDocumentParseFailuresCount.With(s.metricsHandler).Record(1)
		return nil, serviceerror.NewInternalf("unable to unmarshal JSON from Elasticsearch document(%s): %v", docID, err)
	}

	combinedTypeMap := store.CombineTypeMaps(saTypeMap, chasmMapper)

	var (
		isValidType         bool
		memo                []byte
		memoEncoding        string
		allSearchAttributes map[string]any
	)
	record := &store.InternalExecutionInfo{}
	for fieldName, fieldValue := range sourceMap {
		var fieldType enumspb.IndexedValueType
		switch fieldName {
		case sadefs.VisibilityTaskKey:
			// Ignore these fields.
			continue
		case sadefs.NamespaceID:
			// NamespaceId is a reserved field name, so it is not in the search attribute
			// type map and field type must be set as Keyword to be parsed.
			fieldType = enumspb.INDEXED_VALUE_TYPE_KEYWORD
		case sadefs.Memo:
			var memoStr string
			if memoStr, isValidType = fieldValue.(string); !isValidType {
				return nil, logParseError(fieldName, fieldValue, fmt.Errorf("%w: expected string got %T", errUnexpectedJSONFieldType, fieldValue), docID)
			}
			var err error
			if memo, err = base64.StdEncoding.DecodeString(memoStr); err != nil {
				return nil, logParseError(fieldName, memoStr[:10], err, docID)
			}
			continue
		case sadefs.MemoEncoding:
			if memoEncoding, isValidType = fieldValue.(string); !isValidType {
				return nil, logParseError(fieldName, fieldValue, fmt.Errorf("%w: expected string got %T", errUnexpectedJSONFieldType, fieldValue), docID)
			}
			continue
		default:
			var err error
			fieldType, err = combinedTypeMap.GetType(fieldName)
			if err != nil {
				// Silently ignore ErrInvalidName because it indicates an unknown field in an Elasticsearch document.
				if errors.Is(err, sadefs.ErrInvalidName) {
					continue
				}
				metrics.ElasticsearchDocumentParseFailuresCount.With(s.metricsHandler).Record(1)
				return nil, serviceerror.NewInternalf("Unable to get type for Elasticsearch document(%s) field %q: %v", docID, fieldName, err)
			}
		}

		fieldValueParsed, err := finishParseJSONValue(fieldValue, fieldType)
		if err != nil {
			return nil, logParseError(fieldName, fieldValue, err, docID)
		}

		switch fieldName {
		case sadefs.NamespaceID:
			record.NamespaceID = fieldValueParsed.(string)
		case sadefs.WorkflowID:
			record.WorkflowID = fieldValueParsed.(string)
		case sadefs.RunID:
			record.RunID = fieldValueParsed.(string)
		case sadefs.WorkflowType:
			record.TypeName = fieldValue.(string)
		case sadefs.StartTime:
			record.StartTime = fieldValueParsed.(time.Time)
		case sadefs.ExecutionTime:
			record.ExecutionTime = fieldValueParsed.(time.Time)
		case sadefs.CloseTime:
			record.CloseTime = fieldValueParsed.(time.Time)
		case sadefs.ExecutionDuration:
			record.ExecutionDuration = time.Duration(fieldValueParsed.(int64))
		case sadefs.TaskQueue:
			record.TaskQueue = fieldValueParsed.(string)
		case sadefs.ExecutionStatus:
			status, err := enumspb.WorkflowExecutionStatusFromString(fieldValueParsed.(string))
			if err != nil {
				return nil, logParseError(fieldName, fieldValueParsed.(string), err, docID)
			}
			record.Status = status
		case sadefs.HistoryLength:
			record.HistoryLength = fieldValueParsed.(int64)
		case sadefs.StateTransitionCount:
			record.StateTransitionCount = fieldValueParsed.(int64)
		case sadefs.HistorySizeBytes:
			record.HistorySizeBytes = fieldValueParsed.(int64)
		case sadefs.ParentWorkflowID:
			record.ParentWorkflowID = fieldValueParsed.(string)
		case sadefs.ParentRunID:
			record.ParentRunID = fieldValueParsed.(string)
		case sadefs.RootWorkflowID:
			record.RootWorkflowID = fieldValueParsed.(string)
		case sadefs.RootRunID:
			record.RootRunID = fieldValueParsed.(string)
		default:
			if allSearchAttributes == nil {
				allSearchAttributes = map[string]any{}
			}
			allSearchAttributes[fieldName] = fieldValueParsed
		}
	}

	var err error
	record.SearchAttributes, err = searchattribute.Encode(allSearchAttributes, &combinedTypeMap)
	if err != nil {
		metrics.ElasticsearchDocumentParseFailuresCount.With(s.metricsHandler).Record(1)
		return nil, serviceerror.NewInternalf(
			"Unable to encode search attributes of Elasticsearch document(%s): %v",
			docID,
			err,
		)
	}

	if memoEncoding != "" {
		record.Memo = persistence.NewDataBlob(memo, memoEncoding)
	} else if memo != nil {
		metrics.ElasticsearchDocumentParseFailuresCount.With(s.metricsHandler).Record(1)
		return nil, serviceerror.NewInternalf(
			"%q field is missing in Elasticsearch document(%s)",
			sadefs.MemoEncoding,
			docID,
		)
	}

	return record, nil
}

// Elasticsearch aggregation groups are returned as a nested object.
// This function flattens the response into rows.
//
//nolint:revive // cognitive complexity 27 (> max enabled 25)
func (s *VisibilityStore) parseCountGroupByResponse(
	searchResult *elastic.SearchResult,
	groupByFields []string,
	chasmMapper *chasm.VisibilitySearchAttributesMapper,
) (*store.InternalCountExecutionsResponse, error) {
	response := &store.InternalCountExecutionsResponse{}
	saTypeMap, err := s.searchAttributesProvider.GetSearchAttributes(s.index, false)
	if err != nil {
		return nil, serviceerror.NewUnavailablef(
			"unable to read search attribute types: %v", err,
		)
	}

	combinedTypeMap := store.CombineTypeMaps(saTypeMap, chasmMapper)

	groupByTypes := make([]enumspb.IndexedValueType, len(groupByFields))
	for i, saName := range groupByFields {
		tp, err := combinedTypeMap.GetType(saName)
		if err != nil {
			return nil, err
		}
		groupByTypes[i] = tp
	}

	parseJsonNumber := func(val any) (int64, error) {
		numberVal, isNumber := val.(json.Number)
		if !isNumber {
			return 0, fmt.Errorf("%w: expected json.Number, got %T", errUnexpectedJSONFieldType, val)
		}
		return numberVal.Int64()
	}

	var parseInternal func(map[string]any, []*commonpb.Payload) error
	parseInternal = func(aggs map[string]any, bucketValues []*commonpb.Payload) error {
		if len(bucketValues) == len(groupByFields) {
			cnt, err := parseJsonNumber(aggs["doc_count"])
			if err != nil {
				return fmt.Errorf("unable to parse 'doc_count' field: %w", err)
			}
			groupValues := make([]*commonpb.Payload, len(groupByFields))
			copy(groupValues, bucketValues)
			response.Groups = append(
				response.Groups,
				store.InternalAggregationGroup{
					GroupValues: groupValues,
					Count:       cnt,
				},
			)
			response.Count += cnt
			return nil
		}

		index := len(bucketValues)
		fieldName := groupByFields[index]
		buckets := aggs[fieldName].(map[string]any)["buckets"].([]any)
		for i := range buckets {
			bucket := buckets[i].(map[string]any)
			value, err := finishParseJSONValue(bucket["key"], groupByTypes[index])
			if err != nil {
				return fmt.Errorf("unable to parse value %v: %w", bucket["key"], err)
			}
			payload, err := sadefs.EncodeValue(value, groupByTypes[index])
			if err != nil {
				return fmt.Errorf("unable to encode value %v: %w", value, err)
			}
			err = parseInternal(bucket, append(bucketValues, payload))
			if err != nil {
				return err
			}
		}
		return nil
	}

	var bucketsJson map[string]any
	dec := json.NewDecoder(bytes.NewReader(searchResult.Aggregations[groupByFields[0]]))
	dec.UseNumber()
	if err := dec.Decode(&bucketsJson); err != nil {
		return nil, serviceerror.NewInternalf("unable to unmarshal json response: %v", err)
	}
	if err := parseInternal(map[string]any{groupByFields[0]: bucketsJson}, nil); err != nil {
		return nil, err
	}
	return response, nil
}

// finishParseJSONValue finishes JSON parsing after json.Decode.
// json.Decode returns:
//
//	bool, for JSON booleans
//	json.Number, for JSON numbers (because of d.UseNumber())
//	string, for JSON strings
//	[]interface{}, for JSON arrays
//	map[string]interface{}, for JSON objects (should never be a case)
//	nil for JSON null
func finishParseJSONValue(val any, t enumspb.IndexedValueType) (any, error) {
	// Custom search attributes support array of a particular type.
	if arrayValue, isArray := val.([]any); isArray {
		retArray := make([]any, len(arrayValue))
		var lastErr error
		for i := range retArray {
			retArray[i], lastErr = finishParseJSONValue(arrayValue[i], t)
		}
		return retArray, lastErr
	}

	switch t {
	case enumspb.INDEXED_VALUE_TYPE_TEXT,
		enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST,
		enumspb.INDEXED_VALUE_TYPE_DATETIME:
		stringVal, isString := val.(string)
		if !isString {
			return nil, fmt.Errorf("%w: expected string got %T", errUnexpectedJSONFieldType, val)
		}
		if t == enumspb.INDEXED_VALUE_TYPE_DATETIME {
			return time.Parse(time.RFC3339Nano, stringVal)
		}
		return stringVal, nil
	case enumspb.INDEXED_VALUE_TYPE_INT, enumspb.INDEXED_VALUE_TYPE_DOUBLE:
		numberVal, isNumber := val.(json.Number)
		if !isNumber {
			return nil, fmt.Errorf("%w: expected json.Number got %T", errUnexpectedJSONFieldType, val)
		}
		if t == enumspb.INDEXED_VALUE_TYPE_INT {
			return numberVal.Int64()
		}
		return numberVal.Float64()
	case enumspb.INDEXED_VALUE_TYPE_BOOL:
		boolVal, isBool := val.(bool)
		if !isBool {
			return nil, fmt.Errorf("%w: expected bool got %T", errUnexpectedJSONFieldType, val)
		}
		return boolVal, nil
	}

	panic(fmt.Sprintf("Unknown field type: %v", t))
}

func ConvertElasticsearchClientError(operation string, err error, logger log.Logger) error {
	// This message is returned to client, avoiding including too much details.
	message := operation + " failed"
	errMessage := fmt.Sprintf("%s: %s", message, shortErrorMessage(err))
	var elasticErr *elastic.Error
	switch {
	case errors.As(err, &elasticErr):
		// Logging the full error message, useful for debugging.
		logger.Error(
			"Visibility operation failed",
			tag.Operation(operation),
			tag.ESResponseStatus(elasticErr.Status),
			tag.Error(err),
		)
		switch elasticErr.Status {
		case http.StatusBadRequest:
			// Returning InvalidArgument error will prevent retry on a caller side.
			return serviceerror.NewInvalidArgument(errMessage)
		case http.StatusTooManyRequests:
			return &serviceerror.ResourceExhausted{
				Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
				Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
				Message: errMessage,
			}
		}
		return serviceerror.NewUnavailable(errMessage)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%s: %w", message, err)
	}

	return serviceerror.NewUnavailable(errMessage)
}

func shortErrorMessage(err error) string {
	if elasticErr, ok := errors.AsType[*elastic.Error](err); ok {
		msg := fmt.Sprintf(
			"VisibilityStore: Error %d (%s)",
			elasticErr.Status,
			http.StatusText(elasticErr.Status),
		)
		if elasticErr.Status == http.StatusBadRequest && elasticErr.Details != nil &&
			elasticErr.Details.Reason != "" {
			msg += fmt.Sprintf(": %s [type=%s]", elasticErr.Details.Reason, elasticErr.Details.Type)
		}
		return msg
	}
	return err.Error()
}

// isNamespaceFirstIndexSort reports whether every index in settings sorts by NamespaceId ascending first, with missing
// values last, which is what namespaceFirstSorter needs to match. Indexes behind one alias that disagree get the
// default sort.
func isNamespaceFirstIndexSort(settings map[string]map[string]any) bool {
	if len(settings) == 0 {
		return false
	}
	for _, idx := range settings {
		fields := settingValues(idx["index.sort.field"])
		if len(fields) == 0 || fields[0] != sadefs.NamespaceID {
			return false
		}
		if order := settingValues(idx["index.sort.order"]); len(order) > 0 && order[0] != "asc" {
			return false
		}
		if missing := settingValues(idx["index.sort.missing"]); len(missing) > 0 && missing[0] != "_last" {
			return false
		}
	}
	return true
}

// settingValues reads a flat setting that ES returns as a string for one value and a list for several.
func settingValues(v any) []string {
	switch v := v.(type) {
	case string:
		return []string{v}
	case []any:
		values := make([]string, 0, len(v))
		for _, item := range v {
			if str, ok := item.(string); ok {
				values = append(values, str)
			}
		}
		return values
	default:
		return nil
	}
}

func isDefaultSorter(sorter []elastic.Sorter) bool {
	if len(sorter) != len(defaultSorter) {
		return false
	}
	for i := range defaultSorter {
		if &sorter[i] != &defaultSorter[i] {
			return false
		}
	}
	return true
}

// buildPaginationQuery builds the Elasticsearch conditions for the next page based on searchAfter.
//
// For example, if sorterFields = [A, B, C] and searchAfter = [lastA, lastB, lastC],
// it will build the following conditions (assuming all values are non-null and orders are desc):
// - k = 0: A < lastA
// - k = 1: A = lastA AND B < lastB
// - k = 2: A = lastA AND B = lastB AND C < lastC
//
//nolint:revive // cyclomatic complexity
func buildPaginationQuery(
	sorterFields []fieldSort,
	searchAfter []any,
	saTypeMap searchattribute.NameTypeMap,
) ([]elastic.Query, error) {
	n := len(sorterFields)
	if len(sorterFields) != len(searchAfter) {
		return nil, serviceerror.NewInvalidArgumentf(
			"invalid page token for given sort fields: expected %d fields, got %d",
			len(sorterFields),
			len(searchAfter),
		)
	}

	parsedSearchAfter := make([]any, n)
	for i := range n {
		tp, err := saTypeMap.GetType(sorterFields[i].name)
		if err != nil {
			return nil, err
		}
		parsedSearchAfter[i], err = parsePageTokenValue(sorterFields[i].name, searchAfter[i], tp)
		if err != nil {
			return nil, err
		}
	}

	// The last field of sorter must be a tiebreaker, and thus cannot contain null value.
	if parsedSearchAfter[len(parsedSearchAfter)-1] == nil {
		return nil, serviceerror.NewInternalf(
			"last field of sorter cannot be a nullable field: %q has null values",
			sorterFields[len(sorterFields)-1].name,
		)
	}

	shouldQueries := make([]elastic.Query, 0, len(sorterFields))
	for k := range sorterFields {
		bq := elastic.NewBoolQuery()
		for i := 0; i <= k; i++ {
			field := sorterFields[i]
			value := parsedSearchAfter[i]
			if i == k {
				if value == nil {
					bq.Filter(elastic.NewExistsQuery(field.name))
				} else if field.desc {
					// rangeQuery, not elastic.RangeQuery: olivere writes from/to, which Elasticsearch 9 rejects.
					bq.Filter(&rangeQuery{field: field.name, upper: &rangeQueryBound{value: value}})
				} else {
					bq.Filter(&rangeQuery{field: field.name, lower: &rangeQueryBound{value: value}})
				}
			} else {
				if value == nil {
					bq.MustNot(elastic.NewExistsQuery(field.name))
				} else {
					bq.Filter(elastic.NewTermQuery(field.name, value))
				}
			}
		}
		shouldQueries = append(shouldQueries, bq)
	}
	return shouldQueries, nil
}

// parsePageTokenValue parses the page token values to be used in the search query.
// The page token comes from the `sort` field from the previous response from Elasticsearch.
// Depending on the type of the field, the null value is represented differently:
//   - integer, bool, and datetime: MaxInt64 (desc) or MinInt64 (asc)
//   - double: "Infinity" (desc) or "-Infinity" (asc)
//   - keyword: nil
//
// Furthermore, for bool and datetime, they need to be converted to bool or string
// types respectively.
//
//nolint:revive // cyclomatic complexity
func parsePageTokenValue(
	fieldName string,
	jsonValue any,
	tp enumspb.IndexedValueType,
) (any, error) {
	switch tp {
	case enumspb.INDEXED_VALUE_TYPE_INT,
		enumspb.INDEXED_VALUE_TYPE_BOOL,
		enumspb.INDEXED_VALUE_TYPE_DATETIME:
		jsonNumber, ok := jsonValue.(json.Number)
		if !ok {
			return nil, serviceerror.NewInvalidArgumentf(
				"invalid page token: expected interger type, got %q", jsonValue)
		}
		num, err := jsonNumber.Int64()
		if err != nil {
			return nil, serviceerror.NewInvalidArgumentf(
				"invalid page token: expected interger type, got %v", jsonValue)
		}
		if num == math.MaxInt64 || num == math.MinInt64 {
			return nil, nil
		}
		if tp == enumspb.INDEXED_VALUE_TYPE_BOOL {
			return num != 0, nil
		}
		if tp == enumspb.INDEXED_VALUE_TYPE_DATETIME {
			return time.Unix(0, num).UTC().Format(paginationDatetimeFormat), nil
		}
		return num, nil

	case enumspb.INDEXED_VALUE_TYPE_DOUBLE:
		switch v := jsonValue.(type) {
		case json.Number:
			num, err := v.Float64()
			if err != nil {
				return nil, serviceerror.NewInvalidArgumentf(
					"invalid page token: expected float type, got %v", jsonValue)
			}
			return num, nil
		case string:
			// it can be the string representation of infinity
			if _, err := strconv.ParseFloat(v, 64); err != nil {
				return nil, serviceerror.NewInvalidArgumentf(
					"invalid page token: expected float type, got %q", jsonValue)
			}
			return nil, nil
		default:
			// it should never reach here
			return nil, serviceerror.NewInvalidArgumentf(
				"invalid page token: expected float type, got %#v", jsonValue)
		}

	case enumspb.INDEXED_VALUE_TYPE_KEYWORD:
		if jsonValue == nil {
			return nil, nil
		}
		if _, ok := jsonValue.(string); !ok {
			return nil, serviceerror.NewInvalidArgumentf(
				"invalid page token: expected string type, got %v", jsonValue)
		}
		return jsonValue, nil

	default:
		return nil, serviceerror.NewInvalidArgumentf(
			"invalid field type in sorter: cannot order by %q",
			fieldName,
		)
	}
}

func validateDatetime(value time.Time) error {
	if value.Before(minTime) || value.After(maxTime) {
		return serviceerror.NewInvalidArgumentf(
			"invalid search attribute date: %v, supported range: [%v, %v]", value, minTime, maxTime,
		)
	}
	return nil
}

func validateString(value string) error {
	if len(value) > maxStringLength {
		return serviceerror.NewInvalidArgumentf(
			"strings with more than %d bytes are not supported (got string of len %d)",
			maxStringLength,
			len(value),
		)
	}
	return nil
}

func (s *VisibilityStore) AddSearchAttributes(
	ctx context.Context,
	request *manager.AddSearchAttributesRequest,
) error {
	_, err := s.esClient.PutMapping(ctx, s.GetIndexName(), request.SearchAttributes)
	if err != nil {
		return err
	}
	_, err = s.esClient.WaitForYellowStatus(ctx, s.GetIndexName())
	return err
}

// AdminListExecutions implements [store.AdminVisibilityStore].
func (s *VisibilityStore) AdminListExecutions(
	ctx context.Context,
	request *adminservice.ListExecutionsRequest,
) (*store.InternalListExecutionsResponse, error) {
	nsName := namespace.Name(request.GetNamespace())
	namespaceID := namespace.EmptyID
	if nsName != namespace.EmptyName {
		var err error
		namespaceID, err = s.namespaceRegistry.GetNamespaceID(nsName)
		if err != nil {
			return nil, err
		}
	}

	queryConverter, err := s.newQueryConverter(
		nsName,
		nil, // chasmMapper
		chasm.UnspecifiedArchetypeID,
	)
	if err != nil {
		return nil, err
	}
	queryConverter.WithDisableDefaultNamespaceDivision()

	p, err := s.buildSearchParametersInternal(
		&searchParametersInternal{
			NamespaceName: nsName,
			NamespaceID:   namespaceID,
			Query:         request.GetQuery(),
			PageSize:      int(request.GetPageSize()),
			NextPageToken: request.GetNextPageToken(),
		},
		queryConverter,
	)
	if err != nil {
		return nil, err
	}

	searchResult, err := s.searchList(ctx, p, namespaceID)
	if err != nil {
		return nil, ConvertElasticsearchClientError(
			metrics.VisibilityPersistenceListExecutionsScope,
			err,
			s.logger,
		)
	}

	return s.GetListWorkflowExecutionsResponse(searchResult, int(request.GetPageSize()), nil, p.QueryTime)
}

// AdminCountExecutions implements [store.AdminVisibilityStore].
func (s *VisibilityStore) AdminCountExecutions(
	ctx context.Context,
	request *adminservice.CountExecutionsRequest,
) (*store.InternalCountExecutionsResponse, error) {
	nsName := namespace.Name(request.GetNamespace())
	namespaceID := namespace.EmptyID
	if nsName != namespace.EmptyName {
		var err error
		namespaceID, err = s.namespaceRegistry.GetNamespaceID(nsName)
		if err != nil {
			return nil, err
		}
	}

	queryConverter, err := s.newQueryConverter(
		nsName,
		nil, // chasmMapper
		chasm.UnspecifiedArchetypeID,
	)
	if err != nil {
		return nil, err
	}
	queryConverter.WithDisableDefaultNamespaceDivision()

	queryParams, err := s.convertQuery(namespaceID, queryConverter, request.GetQuery())
	if err != nil {
		return nil, err
	}

	if len(queryParams.GroupBy) > 0 {
		return s.countGroupByExecutions(
			ctx,
			queryParams,
			nil,
			metrics.VisibilityPersistenceCountExecutionsScope,
		)
	}

	count, err := s.esClient.Count(ctx, s.index, queryParams.Query)
	if err != nil {
		return nil, ConvertElasticsearchClientError(
			metrics.VisibilityPersistenceCountExecutionsScope,
			err,
			s.logger,
		)
	}

	return &store.InternalCountExecutionsResponse{Count: count}, nil
}
