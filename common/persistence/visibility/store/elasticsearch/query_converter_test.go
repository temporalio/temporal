package elasticsearch

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/olivere/elastic/v7"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/sqlparser"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/store/query"
	"go.temporal.io/server/common/persistence/visibility/store/query/querytest"
	"go.temporal.io/server/common/searchattribute"
)

func TestQueryConverter_GetDatetimeFormat(t *testing.T) {
	qc := &esQueryConverter{}
	require.Equal(t, time.RFC3339Nano, qc.GetDatetimeFormat())
}

func TestQueryConverter_BuildParenExpr(t *testing.T) {
	testCases := []struct {
		name string
		in   elastic.Query
		out  elastic.Query
	}{
		{
			name: "empty",
			in:   nil,
			out:  nil,
		},
		{
			name: "term query",
			in:   elastic.NewTermQuery("field", "foo"),
			out:  elastic.NewTermQuery("field", "foo"),
		},
		{
			name: "bool query",
			in:   newBoolQuery().Filter(elastic.NewTermQuery("field", "foo")),
			out:  newBoolQuery().Filter(elastic.NewTermQuery("field", "foo")),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			qc := &esQueryConverter{}
			out, err := qc.BuildParenExpr(tc.in)
			r.NoError(err)
			r.Equal(tc.out, out)
		})
	}
}

func TestQueryConverter_BuildNotExpr(t *testing.T) {
	testCases := []struct {
		name string
		in   elastic.Query
		out  elastic.Query
	}{
		{
			name: "empty",
			in:   nil,
			out:  nil,
		},
		{
			name: "term query",
			in:   elastic.NewTermQuery("field", "foo"),
			out:  newBoolQuery().MustNot(elastic.NewTermQuery("field", "foo")),
		},
		{
			name: "bool query",
			in:   newBoolQuery().Filter(elastic.NewTermQuery("field", "foo")),
			out:  newBoolQuery().MustNot(newBoolQuery().Filter(elastic.NewTermQuery("field", "foo"))),
		},
		{
			name: "not or query",
			in: newBoolQuery().Should(
				elastic.NewTermQuery("field1", "foo"),
				elastic.NewTermQuery("field2", "bar"),
			),
			out: newBoolQuery().MustNot(
				elastic.NewTermQuery("field1", "foo"),
				elastic.NewTermQuery("field2", "bar"),
			),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			qc := &esQueryConverter{}
			out, err := qc.BuildNotExpr(tc.in)
			r.NoError(err)
			r.Equal(tc.out, out)
		})
	}
}

func TestQueryConverter_BuildAndExpr(t *testing.T) {
	testCases := []struct {
		name string
		in   []elastic.Query
		out  elastic.Query
	}{
		{
			name: "empty",
			in:   nil,
			out:  nil,
		},
		{
			name: "slice of empty values",
			in:   []elastic.Query{nil, nil},
			out:  nil,
		},
		{
			name: "one query",
			in:   []elastic.Query{elastic.NewTermQuery("field", "foo")},
			out:  elastic.NewTermQuery("field", "foo"),
		},
		{
			name: "two queries",
			in: []elastic.Query{
				elastic.NewTermQuery("field1", "foo"),
				newBoolQuery().Filter(elastic.NewTermQuery("field2", "bar")),
			},
			out: newBoolQuery().Filter(
				elastic.NewTermQuery("field2", "bar"),
				elastic.NewTermQuery("field1", "foo"),
			),
		},
		{
			name: "multiple queries",
			in: []elastic.Query{
				elastic.NewTermQuery("field1", "foo"),
				nil,
				newBoolQuery().Should(elastic.NewTermQuery("field2", "bar")),
				newBoolQuery().MustNot(elastic.NewTermQuery("field3", "zzz")),
			},
			out: newBoolQuery().
				Filter(
					elastic.NewTermQuery("field1", "foo"),
					newBoolQuery().Should(elastic.NewTermQuery("field2", "bar")),
				).
				MustNot(elastic.NewTermQuery("field3", "zzz")),
		},
		{
			name: "multiple queries reuse",
			in: []elastic.Query{
				elastic.NewTermQuery("field1", "foo"),
				nil,
				newBoolQuery().Filter(elastic.NewTermQuery("field2", "bar")),
				newBoolQuery().MustNot(elastic.NewTermQuery("field3", "zzz")),
				newBoolQuery().
					Filter(elastic.NewTermQuery("field4", "aaa")).
					MustNot(elastic.NewTermQuery("field5", "bbb")),
			},
			out: newBoolQuery().
				Filter(
					elastic.NewTermQuery("field2", "bar"),
					elastic.NewTermQuery("field4", "aaa"),
					elastic.NewTermQuery("field1", "foo"),
				).MustNot(
				elastic.NewTermQuery("field3", "zzz"),
				elastic.NewTermQuery("field5", "bbb"),
			),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			qc := &esQueryConverter{}
			out, err := qc.BuildAndExpr(tc.in...)
			r.NoError(err)
			r.Equal(tc.out, out)
		})
	}
}

func TestQueryConverter_BuildOrExpr(t *testing.T) {
	testCases := []struct {
		name string
		in   []elastic.Query
		out  elastic.Query
	}{
		{
			name: "empty",
			in:   nil,
			out:  nil,
		},
		{
			name: "slice of empty values",
			in:   []elastic.Query{nil, nil},
			out:  nil,
		},
		{
			name: "one query",
			in:   []elastic.Query{elastic.NewTermQuery("field", "foo")},
			out:  elastic.NewTermQuery("field", "foo"),
		},
		{
			name: "two queries",
			in: []elastic.Query{
				elastic.NewTermQuery("field1", "foo"),
				newBoolQuery().Filter(elastic.NewTermQuery("field2", "bar")),
			},
			out: newBoolQuery().
				Should(
					elastic.NewTermQuery("field1", "foo"),
					newBoolQuery().Filter(elastic.NewTermQuery("field2", "bar")),
				),
		},
		{
			name: "multiple queries",
			in: []elastic.Query{
				elastic.NewTermQuery("field1", "foo"),
				nil,
				newBoolQuery().Filter(elastic.NewTermQuery("field2", "bar")),
				newBoolQuery().MustNot(elastic.NewTermQuery("field3", "zzz")),
			},
			out: newBoolQuery().
				Should(
					elastic.NewTermQuery("field1", "foo"),
					newBoolQuery().Filter(elastic.NewTermQuery("field2", "bar")),
					newBoolQuery().MustNot(elastic.NewTermQuery("field3", "zzz")),
				),
		},
		{
			name: "multiple queries reuse",
			in: []elastic.Query{
				elastic.NewTermQuery("field1", "foo"),
				nil,
				newBoolQuery().Should(elastic.NewTermQuery("field2", "bar")),
				newBoolQuery().MustNot(elastic.NewTermQuery("field3", "zzz")),
				newBoolQuery().Should(elastic.NewTermQuery("field4", "aaa")),
			},
			out: newBoolQuery().
				Should(
					elastic.NewTermQuery("field2", "bar"),
					elastic.NewTermQuery("field4", "aaa"),
					elastic.NewTermQuery("field1", "foo"),
					newBoolQuery().MustNot(elastic.NewTermQuery("field3", "zzz")),
				),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			qc := &esQueryConverter{}
			out, err := qc.BuildOrExpr(tc.in...)
			r.NoError(err)
			r.Equal(tc.out, out)
		})
	}
}

func TestQueryConverter_ConvertComparisonExpr(t *testing.T) {
	intCol := query.NewSAColumn(
		"AliasForInt01",
		"Int01",
		enumspb.INDEXED_VALUE_TYPE_INT,
	)

	testCases := []struct {
		name     string
		operator string
		col      *query.SAColumn
		value    any
		out      elastic.Query
		err      string
	}{
		{
			name:     "operator greater equal",
			operator: sqlparser.GreaterEqualStr,
			col:      intCol,
			value:    123,
			out:      &rangeQuery{field: intCol.FieldName, lower: incl(123)},
		},
		{
			name:     "operator less equal",
			operator: sqlparser.LessEqualStr,
			col:      intCol,
			value:    123,
			out:      &rangeQuery{field: intCol.FieldName, upper: incl(123)},
		},
		{
			name:     "operator greater than",
			operator: sqlparser.GreaterThanStr,
			col:      intCol,
			value:    123,
			out:      &rangeQuery{field: intCol.FieldName, lower: excl(123)},
		},
		{
			name:     "operator less than",
			operator: sqlparser.LessThanStr,
			col:      intCol,
			value:    123,
			out:      &rangeQuery{field: intCol.FieldName, upper: excl(123)},
		},
		{
			name:     "operator equal",
			operator: sqlparser.EqualStr,
			col:      intCol,
			value:    123,
			out:      newTermQuery(intCol.FieldName, 123),
		},
		{
			name:     "operator not equal",
			operator: sqlparser.NotEqualStr,
			col:      intCol,
			value:    123,
			out:      newBoolQuery().MustNot(newTermQuery(intCol.FieldName, 123)),
		},
		{
			name:     "operator in",
			operator: sqlparser.InStr,
			col:      intCol,
			value:    []any{123, 456},
			out:      newTermsQuery(intCol.FieldName, 123, 456),
		},
		{
			name:     "operator not in",
			operator: sqlparser.NotInStr,
			col:      intCol,
			value:    []any{123, 456},
			out: newBoolQuery().MustNot(
				newTermsQuery(intCol.FieldName, 123, 456),
			),
		},
		{
			name:     "invalid operator",
			operator: sqlparser.LikeStr,
			col:      intCol,
			value:    123,
			err: fmt.Sprintf(
				"%s: operator 'LIKE' not supported for Int type search attribute 'AliasForInt01'",
				query.NotSupportedErrMessage,
			),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			qc := &esQueryConverter{}
			out, err := qc.ConvertComparisonExpr(tc.operator, tc.col, tc.value)
			if tc.err != "" {
				r.Error(err)
				r.ErrorContains(err, tc.err)
				var expectedErr *query.ConverterError
				r.ErrorAs(err, &expectedErr)
			} else {
				r.NoError(err)
				r.Equal(tc.out, out)
			}
		})
	}
}

func TestQueryConverter_ConvertKeywordComparisonExpr(t *testing.T) {
	keywordCol := query.NewSAColumn(
		"AliasForKeyword01",
		"Keyword01",
		enumspb.INDEXED_VALUE_TYPE_KEYWORD,
	)

	testCases := []struct {
		name     string
		operator string
		col      *query.SAColumn
		value    any
		out      elastic.Query
		err      string
	}{
		{
			name:     "operator greater equal",
			operator: sqlparser.GreaterEqualStr,
			col:      keywordCol,
			value:    "foo",
			out:      &rangeQuery{field: keywordCol.FieldName, lower: incl("foo")},
		},
		{
			name:     "operator less equal",
			operator: sqlparser.LessEqualStr,
			col:      keywordCol,
			value:    "foo",
			out:      &rangeQuery{field: keywordCol.FieldName, upper: incl("foo")},
		},
		{
			name:     "operator greater than",
			operator: sqlparser.GreaterThanStr,
			col:      keywordCol,
			value:    "foo",
			out:      &rangeQuery{field: keywordCol.FieldName, lower: excl("foo")},
		},
		{
			name:     "operator less than",
			operator: sqlparser.LessThanStr,
			col:      keywordCol,
			value:    "foo",
			out:      &rangeQuery{field: keywordCol.FieldName, upper: excl("foo")},
		},
		{
			name:     "operator equal",
			operator: sqlparser.EqualStr,
			col:      keywordCol,
			value:    "foo",
			out:      newTermQuery(keywordCol.FieldName, "foo"),
		},
		{
			name:     "operator not equal",
			operator: sqlparser.NotEqualStr,
			col:      keywordCol,
			value:    "foo",
			out:      newBoolQuery().MustNot(newTermQuery(keywordCol.FieldName, "foo")),
		},
		{
			name:     "operator in",
			operator: sqlparser.InStr,
			col:      keywordCol,
			value:    []any{"foo", "bar"},
			out:      newTermsQuery(keywordCol.FieldName, "foo", "bar"),
		},
		{
			name:     "operator not in",
			operator: sqlparser.NotInStr,
			col:      keywordCol,
			value:    []any{"foo", "bar"},
			out: newBoolQuery().MustNot(
				newTermsQuery(keywordCol.FieldName, "foo", "bar"),
			),
		},
		{
			name:     "operator starts with",
			operator: sqlparser.StartsWithStr,
			col:      keywordCol,
			value:    "foo",
			out:      elastic.NewPrefixQuery(keywordCol.FieldName, "foo"),
		},
		{
			name:     "operator not starts with",
			operator: sqlparser.NotStartsWithStr,
			col:      keywordCol,
			value:    "foo",
			out:      newBoolQuery().MustNot(elastic.NewPrefixQuery(keywordCol.FieldName, "foo")),
		},
		{
			name:     "operator starts with invalid value",
			operator: sqlparser.StartsWithStr,
			col:      keywordCol,
			value:    123,
			err: fmt.Sprintf(
				"%s: right-hand side of operator 'STARTS_WITH' must be a string",
				query.InvalidExpressionErrMessage,
			),
		},
		{
			name:     "operator not starts with invalid value",
			operator: sqlparser.NotStartsWithStr,
			col:      keywordCol,
			value:    123,
			err: fmt.Sprintf(
				"%s: right-hand side of operator 'NOT STARTS_WITH' must be a string",
				query.InvalidExpressionErrMessage,
			),
		},
		{
			name:     "operator like",
			operator: sqlparser.LikeStr,
			col:      keywordCol,
			value:    "%foo_bar%",
			out:      elastic.NewWildcardQuery(keywordCol.FieldName, "*foo?bar*"),
		},
		{
			name:     "operator not like",
			operator: sqlparser.NotLikeStr,
			col:      keywordCol,
			value:    "%foo%",
			out:      newBoolQuery().MustNot(elastic.NewWildcardQuery(keywordCol.FieldName, "*foo*")),
		},
		{
			name:     "operator like invalid value",
			operator: sqlparser.LikeStr,
			col:      keywordCol,
			value:    123,
			err: fmt.Sprintf(
				"%s: right-hand side of operator 'LIKE' must be a string",
				query.InvalidExpressionErrMessage,
			),
		},
		{
			name:     "invalid operator",
			operator: sqlparser.BetweenStr,
			col:      keywordCol,
			value:    "foo",
			err: fmt.Sprintf(
				"%s: operator 'BETWEEN' not supported for Keyword type search attribute 'AliasForKeyword01'",
				query.NotSupportedErrMessage,
			),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			qc := &esQueryConverter{}
			out, err := qc.ConvertKeywordComparisonExpr(tc.operator, tc.col, tc.value)
			if tc.err != "" {
				r.Error(err)
				r.ErrorContains(err, tc.err)
				var expectedErr *query.ConverterError
				r.ErrorAs(err, &expectedErr)
			} else {
				r.NoError(err)
				r.Equal(tc.out, out)
			}
		})
	}
}

func TestQueryConverter_ConvertKeywordListComparisonExpr(t *testing.T) {
	keywordListCol := query.NewSAColumn(
		"AliasForKeywordList01",
		"KeywordList01",
		enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST,
	)

	testCases := []struct {
		name     string
		operator string
		col      *query.SAColumn
		value    any
		out      elastic.Query
		err      string
	}{
		{
			name:     "operator equal",
			operator: sqlparser.EqualStr,
			col:      keywordListCol,
			value:    "foo",
			out:      newTermQuery(keywordListCol.FieldName, "foo"),
		},
		{
			name:     "operator not equal",
			operator: sqlparser.NotEqualStr,
			col:      keywordListCol,
			value:    "foo",
			out:      newBoolQuery().MustNot(newTermQuery(keywordListCol.FieldName, "foo")),
		},
		{
			name:     "operator in",
			operator: sqlparser.InStr,
			col:      keywordListCol,
			value:    []any{"foo", "bar"},
			out:      newTermsQuery(keywordListCol.FieldName, "foo", "bar"),
		},
		{
			name:     "operator not in",
			operator: sqlparser.NotInStr,
			col:      keywordListCol,
			value:    []any{"foo", "bar"},
			out: newBoolQuery().MustNot(
				newTermsQuery(keywordListCol.FieldName, "foo", "bar"),
			),
		},
		{
			name:     "invalid operator",
			operator: sqlparser.BetweenStr,
			col:      keywordListCol,
			value:    "foo",
			err: fmt.Sprintf(
				"%s: operator 'BETWEEN' not supported for KeywordList type search attribute 'AliasForKeywordList01'",
				query.NotSupportedErrMessage,
			),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			qc := &esQueryConverter{}
			out, err := qc.ConvertKeywordListComparisonExpr(tc.operator, tc.col, tc.value)
			if tc.err != "" {
				r.Error(err)
				r.ErrorContains(err, tc.err)
				var expectedErr *query.ConverterError
				r.ErrorAs(err, &expectedErr)
			} else {
				r.NoError(err)
				r.Equal(tc.out, out)
			}
		})
	}
}

func TestQueryConverter_ConvertTextComparisonExpr(t *testing.T) {
	textCol := query.NewSAColumn(
		"AliasForText01",
		"Text01",
		enumspb.INDEXED_VALUE_TYPE_TEXT,
	)

	testCases := []struct {
		name     string
		operator string
		col      *query.SAColumn
		value    any
		out      elastic.Query
		err      string
	}{
		{
			name:     "operator equal",
			operator: sqlparser.EqualStr,
			col:      textCol,
			value:    "foo",
			out:      elastic.NewMatchQuery(textCol.FieldName, "foo"),
		},
		{
			name:     "operator not equal",
			operator: sqlparser.NotEqualStr,
			col:      textCol,
			value:    "foo",
			out:      newBoolQuery().MustNot(elastic.NewMatchQuery(textCol.FieldName, "foo")),
		},
		{
			name:     "invalid operator",
			operator: sqlparser.LikeStr,
			col:      textCol,
			value:    "foo",
			err: fmt.Sprintf(
				"%s: operator 'LIKE' not supported for Text type search attribute 'AliasForText01'",
				query.NotSupportedErrMessage,
			),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			qc := &esQueryConverter{}
			out, err := qc.ConvertTextComparisonExpr(tc.operator, tc.col, tc.value)
			if tc.err != "" {
				r.Error(err)
				r.ErrorContains(err, tc.err)
				var expectedErr *query.ConverterError
				r.ErrorAs(err, &expectedErr)
			} else {
				r.NoError(err)
				r.Equal(tc.out, out)
			}
		})
	}
}

func TestQueryConverter_ConvertRangeExpr(t *testing.T) {
	keywordCol := query.NewSAColumn(
		"AliasForKeyword01",
		"Keyword01",
		enumspb.INDEXED_VALUE_TYPE_KEYWORD,
	)

	testCases := []struct {
		name     string
		operator string
		col      *query.SAColumn
		from     any
		to       any
		out      elastic.Query
		err      string
	}{
		{
			name:     "operator between",
			operator: sqlparser.BetweenStr,
			col:      keywordCol,
			from:     "123",
			to:       "456",
			out:      &rangeQuery{field: keywordCol.FieldName, lower: incl("123"), upper: incl("456")},
		},
		{
			name:     "operator not between",
			operator: sqlparser.NotBetweenStr,
			col:      keywordCol,
			from:     "123",
			to:       "456",
			out: newBoolQuery().MustNot(
				&rangeQuery{field: keywordCol.FieldName, lower: incl("123"), upper: incl("456")},
			),
		},
		{
			name:     "invalid operator",
			operator: sqlparser.LikeStr,
			col:      keywordCol,
			from:     "foo",
			err: fmt.Sprintf(
				"%s: unexpected operator 'LIKE' for range condition",
				query.MalformedSqlQueryErrMessage,
			),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			qc := &esQueryConverter{}
			out, err := qc.ConvertRangeExpr(tc.operator, tc.col, tc.from, tc.to)
			if tc.err != "" {
				r.Error(err)
				r.ErrorContains(err, tc.err)
				var expectedErr *query.ConverterError
				r.ErrorAs(err, &expectedErr)
			} else {
				r.NoError(err)
				r.Equal(tc.out, out)
			}
		})
	}
}

func TestQueryConverter_ConvertIsExpr(t *testing.T) {
	keywordCol := query.NewSAColumn(
		"AliasForKeyword01",
		"Keyword01",
		enumspb.INDEXED_VALUE_TYPE_KEYWORD,
	)

	testCases := []struct {
		name     string
		operator string
		col      *query.SAColumn
		out      elastic.Query
		err      string
	}{
		{
			name:     "operator is null",
			operator: sqlparser.IsNullStr,
			col:      keywordCol,
			out:      newBoolQuery().MustNot(elastic.NewExistsQuery(keywordCol.FieldName)),
		},
		{
			name:     "operator is not null",
			operator: sqlparser.IsNotNullStr,
			col:      keywordCol,
			out:      elastic.NewExistsQuery(keywordCol.FieldName),
		},
		{
			name:     "invalid operator",
			operator: sqlparser.LikeStr,
			col:      keywordCol,
			err: fmt.Sprintf(
				"%s: 'IS' operator can only be used as 'IS NULL' or 'IS NOT NULL'",
				query.InvalidExpressionErrMessage,
			),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			qc := &esQueryConverter{}
			out, err := qc.ConvertIsExpr(tc.operator, tc.col)
			if tc.err != "" {
				r.Error(err)
				r.ErrorContains(err, tc.err)
				var expectedErr *query.ConverterError
				r.ErrorAs(err, &expectedErr)
			} else {
				r.NoError(err)
				r.Equal(tc.out, out)
			}
		})
	}
}

func TestElasticsearchQueryConverter(t *testing.T) {
	t.Parallel()
	querytest.Run(
		t,
		querytest.Elasticsearch,
		newESQueryConverter,
		serializeESQuery,
	)
}

func newESQueryConverter() *query.QueryConverter[elastic.Query] {
	return NewQueryConverter(
		namespace.Name("test-namespace"),
		searchattribute.TestNameTypeMap(),
		&searchattribute.TestMapper{},
		metrics.NoopMetricsHandler,
		log.NewNoopLogger(),
	)
}

func serializeESQuery(q elastic.Query) (string, error) {
	if q == nil {
		return "", nil
	}
	source, err := q.Source()
	if err != nil {
		return "", err
	}
	data, err := json.Marshal(source)
	if err != nil {
		return "", err
	}
	return string(data), nil
}
