// Package querytest provides the query converter test cases shared by every visibility store.
package querytest

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/sqlparser"
	"go.temporal.io/server/common/persistence/visibility/store/query"
)

// Dialect selects the expected results of the store under test.
type Dialect int

const (
	MySQL Dialect = iota
	PostgreSQL
	SQLite
	Elasticsearch
)

// queryTime is the reference time used to resolve NOW() in every test case.
var queryTime = time.Date(2026, 3, 31, 17, 0, 0, 0, time.UTC)

type queryConverterTestCase struct {
	name string
	in   string

	// out is the expected converted query: `sql` is the WHERE clause expected for every SQL
	// plugin, and `mysql`, `postgres` and `sqlite` override it for the plugins whose output
	// differs (mostly Text and KeywordList types); `es` is the expected Elasticsearch query.
	sql      string
	mysql    string
	postgres string
	sqlite   string
	es       string

	// err is the expected error message for every store: most errors come from the shared
	// front-end converter. When only some stores fail, use the store specific fields
	// instead: sqlErr for every SQL plugin, and mysqlErr, postgresErr, sqliteErr and esErr
	// for a single store.
	err         string
	sqlErr      string
	mysqlErr    string
	postgresErr string
	sqliteErr   string
	esErr       string

	// groupBy is the expected list of GROUP BY search attribute field names.
	groupBy []string
	// orderBy is the expected ORDER BY clause.
	orderBy string
}

func (tc *queryConverterTestCase) expected(dialect Dialect) (out string, errMsg string) {
	if tc.err != "" {
		return "", tc.err
	}
	if dialect == Elasticsearch {
		return tc.es, tc.esErr
	}

	var outOverride, errOverride string
	switch dialect {
	case MySQL:
		outOverride, errOverride = tc.mysql, tc.mysqlErr
	case PostgreSQL:
		outOverride, errOverride = tc.postgres, tc.postgresErr
	case SQLite:
		outOverride, errOverride = tc.sqlite, tc.sqliteErr
	default:
		// no-op
	}

	if errOverride != "" {
		return "", errOverride
	}
	if outOverride != "" {
		return outOverride, ""
	}
	return tc.sql, tc.sqlErr
}

var queryConverterTestCases = []queryConverterTestCase{
	{
		name: "TemporalTimeSkippingEnabled > false",
		in:   "TemporalTimeSkippingEnabled > false",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('TF', 'TT')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["TF","TT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "TemporalTimeSkippingEnabled < true",
		in:   "TemporalTimeSkippingEnabled < true",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('FF', 'FT')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["FF","FT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "TemporalTimeSkippingEnabled >= true",
		in:   "TemporalTimeSkippingEnabled >= true",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('TF', 'TT')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["TF","TT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "TemporalTimeSkippingEnabled <= false",
		in:   "TemporalTimeSkippingEnabled <= false",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('FF', 'FT')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["FF","FT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "TemporalTimeSkippingEnabled >= false",
		in:   "TemporalTimeSkippingEnabled >= false",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('FF', 'FT', 'TF', 'TT')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["FF","FT","TF","TT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "TemporalTimeSkippingEnabled <= true",
		in:   "TemporalTimeSkippingEnabled <= true",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('FF', 'FT', 'TF', 'TT')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["FF","FT","TF","TT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "TemporalTimeSkippingEnabled > true",
		in:   "TemporalTimeSkippingEnabled > true",
		sql:  "TemporalNamespaceDivision is null and (TemporalTimeSkippingState = 'FF' and (not TemporalTimeSkippingState = 'FF'))",
		es:   `{"bool":{"filter":{"term":{"TemporalTimeSkippingState":"FF"}},"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"term":{"TemporalTimeSkippingState":"FF"}}]}}`,
	},
	{
		name: "TemporalTimeSkippingEnabled < false",
		in:   "TemporalTimeSkippingEnabled < false",
		sql:  "TemporalNamespaceDivision is null and (TemporalTimeSkippingState = 'FF' and (not TemporalTimeSkippingState = 'FF'))",
		es:   `{"bool":{"filter":{"term":{"TemporalTimeSkippingState":"FF"}},"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"term":{"TemporalTimeSkippingState":"FF"}}]}}`,
	},
	{
		name: "TemporalTimeSkippingHasSkippedDuration > false",
		in:   "TemporalTimeSkippingHasSkippedDuration > false",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('FT', 'TT')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["FT","TT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "TemporalTimeSkippingHasSkippedDuration < true",
		in:   "TemporalTimeSkippingHasSkippedDuration < true",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('FF', 'TF')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["FF","TF"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "reject sorting TemporalTimeSkippingEnabled ASC",
		in:   "ORDER BY StartTime DESC, TemporalTimeSkippingEnabled ASC",
		err:  "operation is not supported: unable to sort by search attribute TemporalTimeSkippingEnabled",
	},
	{
		name: "reject sorting TemporalTimeSkippingEnabled DESC",
		in:   "ORDER BY StartTime DESC, TemporalTimeSkippingEnabled DESC",
		err:  "operation is not supported: unable to sort by search attribute TemporalTimeSkippingEnabled",
	},
	{
		name: "reject sorting TemporalTimeSkippingHasSkippedDuration ASC",
		in:   "ORDER BY StartTime DESC, TemporalTimeSkippingHasSkippedDuration ASC",
		err:  "operation is not supported: unable to sort by search attribute TemporalTimeSkippingHasSkippedDuration",
	},
	{
		name: "reject sorting TemporalTimeSkippingHasSkippedDuration DESC",
		in:   "ORDER BY StartTime DESC, TemporalTimeSkippingHasSkippedDuration DESC",
		err:  "operation is not supported: unable to sort by search attribute TemporalTimeSkippingHasSkippedDuration",
	},
	{
		name:    "filter TemporalTimeSkippingEnabled with StartTime sorting",
		in:      "TemporalTimeSkippingEnabled = true ORDER BY StartTime DESC",
		sql:     "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('TF', 'TT')",
		es:      `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["TF","TT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
		orderBy: "order by start_time desc",
	},
	{
		name:    "filter TemporalTimeSkippingHasSkippedDuration with StartTime sorting",
		in:      "TemporalTimeSkippingHasSkippedDuration = true ORDER BY StartTime DESC",
		sql:     "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('FT', 'TT')",
		es:      `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["FT","TT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
		orderBy: "order by start_time desc",
	},
	{
		name: "TemporalTimeSkippingEnabled not equal true",
		in:   "TemporalTimeSkippingEnabled != true",
		sql:  "TemporalNamespaceDivision is null and (not TemporalTimeSkippingState in ('TF', 'TT'))",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"terms":{"TemporalTimeSkippingState":["TF","TT"]}}]}}`,
	},
	{
		name: "TemporalTimeSkippingEnabled not in true",
		in:   "TemporalTimeSkippingEnabled NOT IN (true)",
		sql:  "TemporalNamespaceDivision is null and (not TemporalTimeSkippingState in ('TF', 'TT'))",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"terms":{"TemporalTimeSkippingState":["TF","TT"]}}]}}`,
	},
	{
		name: "TemporalTimeSkippingEnabled not in both",
		in:   "TemporalTimeSkippingEnabled NOT IN (false, true)",
		sql:  "TemporalNamespaceDivision is null and (not TemporalTimeSkippingState in ('FF', 'FT', 'TF', 'TT'))",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"terms":{"TemporalTimeSkippingState":["FF","FT","TF","TT"]}}]}}`,
	},
	{
		name: "TemporalTimeSkippingEnabled nested not equal",
		in:   "NOT (TemporalTimeSkippingEnabled != true)",
		sql:  "TemporalNamespaceDivision is null and (not (not TemporalTimeSkippingState in ('TF', 'TT')))",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"bool":{"must_not":{"terms":{"TemporalTimeSkippingState":["TF","TT"]}}}}]}}`,
	},
	{
		name: "TemporalTimeSkippingEnabled nested not in",
		in:   "NOT (TemporalTimeSkippingEnabled NOT IN (false, true))",
		sql:  "TemporalNamespaceDivision is null and (not (not TemporalTimeSkippingState in ('FF', 'FT', 'TF', 'TT')))",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"bool":{"must_not":{"terms":{"TemporalTimeSkippingState":["FF","FT","TF","TT"]}}}}]}}`,
	},
	{
		name: "TemporalTimeSkippingHasSkippedDuration nested not equal",
		in:   "NOT (TemporalTimeSkippingHasSkippedDuration != true)",
		sql:  "TemporalNamespaceDivision is null and (not (not TemporalTimeSkippingState in ('FT', 'TT')))",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"bool":{"must_not":{"terms":{"TemporalTimeSkippingState":["FT","TT"]}}}}]}}`,
	},
	{
		name: "TemporalTimeSkippingHasSkippedDuration nested not in",
		in:   "NOT (TemporalTimeSkippingHasSkippedDuration NOT IN (false, true))",
		sql:  "TemporalNamespaceDivision is null and (not (not TemporalTimeSkippingState in ('FF', 'FT', 'TF', 'TT')))",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"bool":{"must_not":{"terms":{"TemporalTimeSkippingState":["FF","FT","TF","TT"]}}}}]}}`,
	},
	{
		name: "time skipping enabled",
		in:   "TemporalTimeSkippingEnabled = true",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('TF', 'TT')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["TF","TT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "time skipping disabled",
		in:   "TemporalTimeSkippingEnabled = false",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('FF', 'FT')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["FF","FT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "time skipping used",
		in:   "TemporalTimeSkippingHasSkippedDuration = true",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('FT', 'TT')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["FT","TT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "time skipping unused",
		in:   "TemporalTimeSkippingHasSkippedDuration = false",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('FF', 'TF')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["FF","TF"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "time skipping not used",
		in:   "TemporalTimeSkippingHasSkippedDuration != true",
		sql:  "TemporalNamespaceDivision is null and (not TemporalTimeSkippingState in ('FT', 'TT'))",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"terms":{"TemporalTimeSkippingState":["FT","TT"]}}]}}`,
	},
	{
		name: "time skipping not unused",
		in:   "TemporalTimeSkippingHasSkippedDuration != false",
		sql:  "TemporalNamespaceDivision is null and (not TemporalTimeSkippingState in ('FF', 'TF'))",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"terms":{"TemporalTimeSkippingState":["FF","TF"]}}]}}`,
	},
	{
		name: "time skipping used in",
		in:   "TemporalTimeSkippingHasSkippedDuration IN (true)",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('FT', 'TT')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["FT","TT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "time skipping unused not in",
		in:   "TemporalTimeSkippingHasSkippedDuration NOT IN (true)",
		sql:  "TemporalNamespaceDivision is null and (not TemporalTimeSkippingState in ('FT', 'TT'))",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"terms":{"TemporalTimeSkippingState":["FT","TT"]}}]}}`,
	},
	{
		name: "time skipping either state",
		in:   "TemporalTimeSkippingHasSkippedDuration IN (false, true)",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState in ('FF', 'FT', 'TF', 'TT')",
		es:   `{"bool":{"filter":{"terms":{"TemporalTimeSkippingState":["FF","FT","TF","TT"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "time skipping neither state",
		in:   "TemporalTimeSkippingHasSkippedDuration NOT IN (false, true)",
		sql:  "TemporalNamespaceDivision is null and (not TemporalTimeSkippingState in ('FF', 'FT', 'TF', 'TT'))",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"terms":{"TemporalTimeSkippingState":["FF","FT","TF","TT"]}}]}}`,
	},
	{
		name: "time skipping missing",
		in:   "TemporalTimeSkippingHasSkippedDuration IS NULL",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState is null",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"exists":{"field":"TemporalTimeSkippingState"}}]}}`,
	},
	{
		name: "time skipping present",
		in:   "TemporalTimeSkippingHasSkippedDuration IS NOT NULL",
		sql:  "TemporalNamespaceDivision is null and TemporalTimeSkippingState is not null",
		es:   `{"bool":{"filter":{"exists":{"field":"TemporalTimeSkippingState"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "empty query",
		in:   "",
		sql:  "TemporalNamespaceDivision is null",
		es:   `{"bool":{"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "blank query",
		in:   "   ",
		sql:  "TemporalNamespaceDivision is null",
		es:   `{"bool":{"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	// Keyword type search attributes.
	{
		name: "Keyword equal",
		in:   "WorkflowId = 'wid'",
		sql:  "TemporalNamespaceDivision is null and workflow_id = 'wid'",
		es:   `{"bool":{"filter":{"term":{"WorkflowId":"wid"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Keyword not equal",
		in:   "WorkflowId != 'wid'",
		sql:  "TemporalNamespaceDivision is null and workflow_id != 'wid'",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"term":{"WorkflowId":"wid"}}]}}`,
	},
	{
		name: "Keyword in",
		in:   "WorkflowType IN ('foo', 'bar')",
		sql:  "TemporalNamespaceDivision is null and workflow_type_name in ('foo', 'bar')",
		es:   `{"bool":{"filter":{"terms":{"WorkflowType":["foo","bar"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Keyword not in",
		in:   "WorkflowType NOT IN ('foo', 'bar')",
		sql:  "TemporalNamespaceDivision is null and workflow_type_name not in ('foo', 'bar')",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"terms":{"WorkflowType":["foo","bar"]}}]}}`,
	},
	{
		name: "Keyword starts with",
		in:   "TaskQueue STARTS_WITH 'foo'",
		sql:  "TemporalNamespaceDivision is null and task_queue like 'foo%' escape '!'",
		es:   `{"bool":{"filter":{"prefix":{"TaskQueue":"foo"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Keyword not starts with",
		in:   "TaskQueue NOT STARTS_WITH 'foo'",
		sql:  "TemporalNamespaceDivision is null and task_queue not like 'foo%' escape '!'",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"prefix":{"TaskQueue":"foo"}}]}}`,
	},
	{
		name: "Keyword starts with special chars",
		in:   "AliasForKeyword01 STARTS_WITH 'a%b_c!d'",
		sql:  "TemporalNamespaceDivision is null and Keyword01 like 'a!%b!_c!!d%' escape '!'",
		es:   `{"bool":{"filter":{"prefix":{"Keyword01":"a%b_c!d"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Keyword starts with non string value",
		in:   "AliasForKeyword01 STARTS_WITH 123",
		err:  "invalid expression: invalid value type for search attribute AliasForKeyword01 of type Keyword: 123 (type: int64)",
	},
	{
		name: "Keyword greater than",
		in:   "AliasForKeyword01 > 'foo'",
		sql:  "TemporalNamespaceDivision is null and Keyword01 > 'foo'",
		es:   `{"bool":{"filter":{"range":{"Keyword01":{"gt":"foo"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Keyword between",
		in:   "AliasForKeyword01 BETWEEN 'a' AND 'b'",
		sql:  "TemporalNamespaceDivision is null and Keyword01 between 'a' and 'b'",
		es:   `{"bool":{"filter":{"range":{"Keyword01":{"gte":"a","lte":"b"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Keyword is null",
		in:   "AliasForKeyword01 IS NULL",
		sql:  "TemporalNamespaceDivision is null and Keyword01 is null",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"exists":{"field":"Keyword01"}}]}}`,
	},
	{
		name: "Keyword is not null",
		in:   "AliasForKeyword01 IS NOT NULL",
		sql:  "TemporalNamespaceDivision is null and Keyword01 is not null",
		es:   `{"bool":{"filter":{"exists":{"field":"Keyword01"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Keyword empty string",
		in:   "AliasForKeyword01 = ''",
		sql:  "TemporalNamespaceDivision is null and Keyword01 = ''",
		es:   `{"bool":{"filter":{"term":{"Keyword01":""}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Keyword value with quote",
		in:   "AliasForKeyword01 = 'foo''s bar'",
		sql:  "TemporalNamespaceDivision is null and Keyword01 = 'foo''s bar'",
		es:   `{"bool":{"filter":{"term":{"Keyword01":"foo's bar"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Keyword value with backslash",
		in:   "AliasForKeyword01 = 'foo\\\\bar'",
		sql:  "TemporalNamespaceDivision is null and Keyword01 = 'foo\\\\bar'",
		es:   `{"bool":{"filter":{"term":{"Keyword01":"foo\\bar"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Keyword invalid value type",
		in:   "AliasForKeyword01 = 123",
		err:  "invalid expression: invalid value type for search attribute AliasForKeyword01 of type Keyword: 123 (type: int64)",
	},
	{
		name: "Keyword with bool value",
		in:   "AliasForKeyword01 = true",
		err:  "invalid expression: invalid value type for search attribute AliasForKeyword01 of type Keyword: true (type: bool)",
	},
	{
		name: "Keyword with negative value",
		in:   "AliasForKeyword01 = -'foo'",
		err:  `invalid expression: unary operator not supported in "-'foo'"`,
	},
	{
		name: "Keyword with positive value",
		in:   "AliasForKeyword01 = +'foo'",
		err:  `invalid expression: unary operator not supported in "+'foo'"`,
	},
	{
		name: "Keyword unsupported operator",
		in:   "AliasForKeyword01 LIKE 'foo%'",
		err:  "operation is not supported: operator 'LIKE' not supported for Keyword type search attribute 'AliasForKeyword01'",
	},
	{
		name: "Keyword value with escaped chars",
		in:   "AliasForKeyword01 = 'foo\\nbar\\ttail'",
		sql:  "TemporalNamespaceDivision is null and Keyword01 = 'foo\\nbar\\ttail'",
		es:   `{"bool":{"filter":{"term":{"Keyword01":"foo\nbar\ttail"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Keyword single value in list",
		in:   "WorkflowId IN ('wid')",
		sql:  "TemporalNamespaceDivision is null and workflow_id in ('wid')",
		es:   `{"bool":{"filter":{"terms":{"WorkflowId":["wid"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Keyword empty list",
		in:   "WorkflowId IN ()",
		err:  "malformed SQL query: syntax error at position 44",
	},
	{
		name: "search attribute name is case sensitive",
		in:   "workflowid = 'wid'",
		err:  "invalid search attribute: workflowid",
	},

	// Int type search attributes.
	{
		name: "Int equal",
		in:   "HistoryLength = 10",
		sql:  "TemporalNamespaceDivision is null and history_length = 10",
		es:   `{"bool":{"filter":{"term":{"HistoryLength":10}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Int negative value",
		in:   "AliasForInt01 = -10",
		sql:  "TemporalNamespaceDivision is null and Int01 = -10",
		es:   `{"bool":{"filter":{"term":{"Int01":-10}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Int positive sign value",
		in:   "AliasForInt01 = +10",
		sql:  "TemporalNamespaceDivision is null and Int01 = 10",
		es:   `{"bool":{"filter":{"term":{"Int01":10}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// Only a literal value can be negated, not an arbitrary expression.
		name: "Int negative parenthesized value",
		in:   "AliasForInt01 = -(10)",
		err:  `invalid expression: unary operator not supported in "-(10)"`,
	},
	{
		name: "Int greater than",
		in:   "HistoryLength > 10",
		sql:  "TemporalNamespaceDivision is null and history_length > 10",
		es:   `{"bool":{"filter":{"range":{"HistoryLength":{"gt":10}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Int greater equal",
		in:   "HistoryLength >= 10",
		sql:  "TemporalNamespaceDivision is null and history_length >= 10",
		es:   `{"bool":{"filter":{"range":{"HistoryLength":{"gte":10}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Int less than",
		in:   "StateTransitionCount < 10",
		sql:  "TemporalNamespaceDivision is null and state_transition_count < 10",
		es:   `{"bool":{"filter":{"range":{"StateTransitionCount":{"lt":10}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Int less equal",
		in:   "StateTransitionCount <= 10",
		sql:  "TemporalNamespaceDivision is null and state_transition_count <= 10",
		es:   `{"bool":{"filter":{"range":{"StateTransitionCount":{"lte":10}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Int in",
		in:   "HistorySizeBytes IN (1, 2, 3)",
		sql:  "TemporalNamespaceDivision is null and history_size_bytes in (1, 2, 3)",
		es:   `{"bool":{"filter":{"terms":{"HistorySizeBytes":[1,2,3]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Int between",
		in:   "HistoryLength BETWEEN 1 AND 10",
		sql:  "TemporalNamespaceDivision is null and history_length between 1 and 10",
		es:   `{"bool":{"filter":{"range":{"HistoryLength":{"gte":1,"lte":10}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Int not between",
		in:   "HistoryLength NOT BETWEEN 1 AND 10",
		sql:  "TemporalNamespaceDivision is null and history_length not between 1 and 10",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"range":{"HistoryLength":{"gte":1,"lte":10}}}]}}`,
	},
	{
		name: "Int with float value",
		in:   "AliasForInt01 = 1.5",
		sql:  "TemporalNamespaceDivision is null and Int01 = 1.5",
		es:   `{"bool":{"filter":{"term":{"Int01":1.5}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Int with negative float value",
		in:   "AliasForInt01 = -1.5",
		sql:  "TemporalNamespaceDivision is null and Int01 = -1.5",
		es:   `{"bool":{"filter":{"term":{"Int01":-1.5}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Int with positive sign float value",
		in:   "AliasForInt01 = +1.5",
		sql:  "TemporalNamespaceDivision is null and Int01 = 1.5",
		es:   `{"bool":{"filter":{"term":{"Int01":1.5}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// negative int is parsed as SQLVal, and sqlparser reduces inline
		name: "Int negative negative int value",
		in:   "AliasForInt01 = - -10",
		sql:  "TemporalNamespaceDivision is null and Int01 = 10",
		es:   `{"bool":{"filter":{"term":{"Int01":10}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// negative float is parsed as UnaryExpr, and nested unary expressions is not allowed
		name: "Int negative negative float value",
		in:   "AliasForInt01 = - -1.0",
		err:  `invalid expression: unary operator not supported in "- -1.0"`,
	},
	{
		name: "Int invalid value type",
		in:   "HistoryLength = 'foo'",
		err:  `invalid expression: invalid value type for search attribute HistoryLength of type Int: "foo" (type: string)`,
	},
	{
		name: "Int unsupported operator",
		in:   "HistoryLength STARTS_WITH 1",
		err:  "operation is not supported: operator 'STARTS_WITH' not supported for Int type search attribute 'HistoryLength'",
	},
	{
		name: "Int mixed types in list",
		in:   "AliasForInt01 IN (1, 'foo')",
		err:  `invalid expression: invalid value type for search attribute AliasForInt01 of type Int: "foo" (type: string)`,
	},

	// Double type search attributes.
	{
		name: "Double equal",
		in:   "AliasForDouble01 = 1.5",
		sql:  "TemporalNamespaceDivision is null and Double01 = 1.5",
		es:   `{"bool":{"filter":{"term":{"Double01":1.5}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// Unlike negative integers, negative floats are parsed as an unary expression.
		name: "Double negative value",
		in:   "AliasForDouble01 >= -1.5",
		sql:  "TemporalNamespaceDivision is null and Double01 >= -1.5",
		es:   `{"bool":{"filter":{"range":{"Double01":{"gte":-1.5}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Double positive sign value",
		in:   "AliasForDouble01 = +1.5",
		sql:  "TemporalNamespaceDivision is null and Double01 = 1.5",
		es:   `{"bool":{"filter":{"term":{"Double01":1.5}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Double with int value",
		in:   "AliasForDouble01 = 1",
		sql:  "TemporalNamespaceDivision is null and Double01 = 1",
		es:   `{"bool":{"filter":{"term":{"Double01":1}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Double with negative int value",
		in:   "AliasForDouble01 = -1",
		sql:  "TemporalNamespaceDivision is null and Double01 = -1",
		es:   `{"bool":{"filter":{"term":{"Double01":-1}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Double with positive sign int value",
		in:   "AliasForDouble01 = +1",
		sql:  "TemporalNamespaceDivision is null and Double01 = 1",
		es:   `{"bool":{"filter":{"term":{"Double01":1}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// negative int is parsed as SQLVal, and sqlparser reduces inline
		name: "Double negative negative int value",
		in:   "AliasForDouble01 = - -10",
		sql:  "TemporalNamespaceDivision is null and Double01 = 10",
		es:   `{"bool":{"filter":{"term":{"Double01":10}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// negative float is parsed as UnaryExpr, and nested unary expressions is not allowed
		name: "Double negative negative float value",
		in:   "AliasForDouble01 = - -1.0",
		err:  `invalid expression: unary operator not supported in "- -1.0"`,
	},
	{
		name: "Double invalid value type",
		in:   "AliasForDouble01 = 'foo'",
		err:  `invalid expression: invalid value type for search attribute AliasForDouble01 of type Double: "foo" (type: string)`,
	},

	// Bool type search attributes.
	{
		name: "Bool true",
		in:   "AliasForBool01 = true",
		sql:  "TemporalNamespaceDivision is null and Bool01 = true",
		es:   `{"bool":{"filter":{"term":{"Bool01":true}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Bool false",
		in:   "TemporalSchedulePaused = false",
		sql:  "TemporalNamespaceDivision is null and TemporalSchedulePaused = false",
		es:   `{"bool":{"filter":{"term":{"TemporalSchedulePaused":false}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Bool not equal",
		in:   "AliasForBool01 != true",
		sql:  "TemporalNamespaceDivision is null and Bool01 != true",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"term":{"Bool01":true}}]}}`,
	},
	{
		name: "Bool invalid value type",
		in:   "AliasForBool01 = 'true'",
		err:  `invalid expression: invalid value type for search attribute AliasForBool01 of type Bool: "true" (type: string)`,
	},
	{
		name: "Bool range condition not supported",
		in:   "AliasForBool01 BETWEEN false AND true",
		err:  "invalid expression: cannot do range condition on search attribute 'AliasForBool01' of type Bool",
	},
	{
		name: "Bool invalid unary negative value type",
		in:   "AliasForBool01 = -true",
		err:  `invalid expression: unary operator not supported in "-true"`,
	},
	{
		name: "Bool invalid unary positive value type",
		in:   "AliasForBool01 = +true",
		err:  `invalid expression: unary operator not supported in "+true"`,
	},

	// Datetime type search attributes.
	{
		name:     "Datetime equal",
		in:       "StartTime = '2020-01-02T15:04:05Z'",
		mysql:    "TemporalNamespaceDivision is null and start_time = '2020-01-02 15:04:05'",
		postgres: "TemporalNamespaceDivision is null and start_time = '2020-01-02 15:04:05'",
		sqlite:   "TemporalNamespaceDivision is null and start_time = '2020-01-02 15:04:05+00:00'",
		es:       `{"bool":{"filter":{"term":{"StartTime":"2020-01-02T15:04:05Z"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "Datetime with nanoseconds and offset",
		in:       "StartTime > '2020-01-02T15:04:05.123456789-07:00'",
		mysql:    "TemporalNamespaceDivision is null and start_time > '2020-01-02 22:04:05.123456'",
		postgres: "TemporalNamespaceDivision is null and start_time > '2020-01-02 22:04:05.123456'",
		sqlite:   "TemporalNamespaceDivision is null and start_time > '2020-01-02 22:04:05.123456+00:00'",
		es:       `{"bool":{"filter":{"range":{"StartTime":{"gt":"2020-01-02T22:04:05.123456789Z"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "Datetime with unix nanoseconds",
		in:       "StartTime > 1577977445000000000",
		mysql:    "TemporalNamespaceDivision is null and start_time > '2020-01-02 15:04:05'",
		postgres: "TemporalNamespaceDivision is null and start_time > '2020-01-02 15:04:05'",
		sqlite:   "TemporalNamespaceDivision is null and start_time > '2020-01-02 15:04:05+00:00'",
		es:       `{"bool":{"filter":{"range":{"StartTime":{"gt":"2020-01-02T15:04:05Z"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "Datetime between",
		in:       "CloseTime BETWEEN '2020-01-02T15:04:05Z' AND '2020-01-03T15:04:05Z'",
		mysql:    "TemporalNamespaceDivision is null and close_time between '2020-01-02 15:04:05' and '2020-01-03 15:04:05'",
		postgres: "TemporalNamespaceDivision is null and close_time between '2020-01-02 15:04:05' and '2020-01-03 15:04:05'",
		sqlite:   "TemporalNamespaceDivision is null and close_time between '2020-01-02 15:04:05+00:00' and '2020-01-03 15:04:05+00:00'",
		es:       `{"bool":{"filter":{"range":{"CloseTime":{"gte":"2020-01-02T15:04:05Z","lte":"2020-01-03T15:04:05Z"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Datetime is null",
		in:   "CloseTime IS NULL",
		sql:  "TemporalNamespaceDivision is null and close_time is null",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"exists":{"field":"CloseTime"}}]}}`,
	},
	{
		name: "Datetime is not null",
		in:   "CloseTime IS NOT NULL",
		sql:  "TemporalNamespaceDivision is null and close_time is not null",
		es:   `{"bool":{"filter":{"exists":{"field":"CloseTime"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "Datetime custom search attribute",
		in:       "AliasForDatetime01 <= '2020-01-02T15:04:05Z'",
		mysql:    "TemporalNamespaceDivision is null and Datetime01 <= '2020-01-02 15:04:05'",
		postgres: "TemporalNamespaceDivision is null and Datetime01 <= '2020-01-02 15:04:05'",
		sqlite:   "TemporalNamespaceDivision is null and Datetime01 <= '2020-01-02 15:04:05+00:00'",
		es:       `{"bool":{"filter":{"range":{"Datetime01":{"lte":"2020-01-02T15:04:05Z"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "Datetime NOW()",
		in:       "StartTime > NOW()",
		mysql:    "TemporalNamespaceDivision is null and start_time > '2026-03-31 17:00:00'",
		postgres: "TemporalNamespaceDivision is null and start_time > '2026-03-31 17:00:00'",
		sqlite:   "TemporalNamespaceDivision is null and start_time > '2026-03-31 17:00:00+00:00'",
		es:       `{"bool":{"filter":{"range":{"StartTime":{"gt":"2026-03-31T17:00:00Z"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "Datetime NOW() minus duration",
		in:       "StartTime < NOW() - '5m'",
		mysql:    "TemporalNamespaceDivision is null and start_time < '2026-03-31 16:55:00'",
		postgres: "TemporalNamespaceDivision is null and start_time < '2026-03-31 16:55:00'",
		sqlite:   "TemporalNamespaceDivision is null and start_time < '2026-03-31 16:55:00+00:00'",
		es:       `{"bool":{"filter":{"range":{"StartTime":{"lt":"2026-03-31T16:55:00Z"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "Datetime NOW() plus compound duration",
		in:       "CloseTime <= now() + '1h30m'",
		mysql:    "TemporalNamespaceDivision is null and close_time <= '2026-03-31 18:30:00'",
		postgres: "TemporalNamespaceDivision is null and close_time <= '2026-03-31 18:30:00'",
		sqlite:   "TemporalNamespaceDivision is null and close_time <= '2026-03-31 18:30:00+00:00'",
		es:       `{"bool":{"filter":{"range":{"CloseTime":{"lte":"2026-03-31T18:30:00Z"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "Datetime NOW() minus integer nanoseconds",
		in:       "StartTime >= NOW() - 18000000000000",
		mysql:    "TemporalNamespaceDivision is null and start_time >= '2026-03-31 12:00:00'",
		postgres: "TemporalNamespaceDivision is null and start_time >= '2026-03-31 12:00:00'",
		sqlite:   "TemporalNamespaceDivision is null and start_time >= '2026-03-31 12:00:00+00:00'",
		es:       `{"bool":{"filter":{"range":{"StartTime":{"gte":"2026-03-31T12:00:00Z"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "Datetime NOW() custom search attribute",
		in:       "AliasForDatetime01 = NOW() - '1d'",
		mysql:    "TemporalNamespaceDivision is null and Datetime01 = '2026-03-30 17:00:00'",
		postgres: "TemporalNamespaceDivision is null and Datetime01 = '2026-03-30 17:00:00'",
		sqlite:   "TemporalNamespaceDivision is null and Datetime01 = '2026-03-30 17:00:00+00:00'",
		es:       `{"bool":{"filter":{"term":{"Datetime01":"2026-03-30T17:00:00Z"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "Datetime between NOW() offsets",
		in:       "CloseTime BETWEEN NOW() - '7d' AND NOW()",
		mysql:    "TemporalNamespaceDivision is null and close_time between '2026-03-24 17:00:00' and '2026-03-31 17:00:00'",
		postgres: "TemporalNamespaceDivision is null and close_time between '2026-03-24 17:00:00' and '2026-03-31 17:00:00'",
		sqlite:   "TemporalNamespaceDivision is null and close_time between '2026-03-24 17:00:00+00:00' and '2026-03-31 17:00:00+00:00'",
		es:       `{"bool":{"filter":{"range":{"CloseTime":{"gte":"2026-03-24T17:00:00Z","lte":"2026-03-31T17:00:00Z"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "Datetime NOW() combined with other conditions",
		in:       "ExecutionStatus = 'Running' AND StartTime > NOW() - '24h'",
		mysql:    "TemporalNamespaceDivision is null and (status = 1 and start_time > '2026-03-30 17:00:00')",
		postgres: "TemporalNamespaceDivision is null and (status = 1 and start_time > '2026-03-30 17:00:00')",
		sqlite:   "TemporalNamespaceDivision is null and (status = 1 and start_time > '2026-03-30 17:00:00+00:00')",
		es: `{"bool":{"filter":[{"term":{"ExecutionStatus":"Running"}},{"range":{"StartTime":{"gt":"2026-03-30T17:00:00Z"}}}],` +
			`"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Datetime invalid value",
		in:   "StartTime = 'foo'",
		err:  "invalid expression: unable to parse datetime 'foo'",
	},
	{
		name: "Datetime with bool value",
		in:   "StartTime = true",
		err:  "invalid expression: invalid value type for search attribute StartTime of type Datetime: true (type: bool)",
	},
	{
		name: "Datetime invalid unary negative value type",
		in:   "StartTime = -'2020-01-02T15:04:05Z'",
		err:  `invalid expression: unary operator not supported in "-'2020-01-02T15:04:05Z'"`,
	},
	{
		name: "Datetime invalid unary positive value type",
		in:   "StartTime = +'2020-01-02T15:04:05Z'",
		err:  `invalid expression: unary operator not supported in "+'2020-01-02T15:04:05Z'"`,
	},

	// ExecutionStatus search attribute.
	{
		name: "ExecutionStatus equal",
		in:   "ExecutionStatus = 'Running'",
		sql:  "TemporalNamespaceDivision is null and status = 1",
		es:   `{"bool":{"filter":{"term":{"ExecutionStatus":"Running"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionStatus equal code",
		in:   "ExecutionStatus = 1",
		sql:  "TemporalNamespaceDivision is null and status = 1",
		es:   `{"bool":{"filter":{"term":{"ExecutionStatus":"Running"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionStatus not equal",
		in:   "ExecutionStatus != 'Completed'",
		sql:  "TemporalNamespaceDivision is null and status != 2",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"term":{"ExecutionStatus":"Completed"}}]}}`,
	},
	{
		name: "ExecutionStatus in",
		in:   "ExecutionStatus IN ('Running', 'Completed')",
		sql:  "TemporalNamespaceDivision is null and status in (1, 2)",
		es:   `{"bool":{"filter":{"terms":{"ExecutionStatus":["Running","Completed"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionStatus in code",
		in:   "ExecutionStatus IN (1, 2)",
		sql:  "TemporalNamespaceDivision is null and status in (1, 2)",
		es:   `{"bool":{"filter":{"terms":{"ExecutionStatus":["Running","Completed"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionStatus not in",
		in:   "ExecutionStatus NOT IN ('Running', 'Completed')",
		sql:  "TemporalNamespaceDivision is null and status not in (1, 2)",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"terms":{"ExecutionStatus":["Running","Completed"]}}]}}`,
	},
	{
		name: "ExecutionStatus unspecified",
		in:   "ExecutionStatus = 'Unspecified'",
		sql:  "TemporalNamespaceDivision is null and status = 0",
		es:   `{"bool":{"filter":{"term":{"ExecutionStatus":"Unspecified"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionStatus invalid name",
		in:   "ExecutionStatus = 'Foo'",
		err:  "invalid expression: invalid ExecutionStatus value 'Foo'",
	},
	{
		name: "ExecutionStatus invalid code",
		in:   "ExecutionStatus = 42",
		err:  "invalid expression: invalid ExecutionStatus value 42",
	},
	{
		name: "ExecutionStatus invalid value type",
		in:   "ExecutionStatus = 1.5",
		err:  "invalid expression: unexpected value type float64 for search attribute ExecutionStatus",
	},
	{
		name: "ExecutionStatus invalid value in list",
		in:   "ExecutionStatus IN ('Running', 'Foo')",
		err:  "invalid expression: invalid ExecutionStatus value 'Foo'",
	},
	{
		name: "ExecutionStatus is null",
		in:   "ExecutionStatus IS NULL",
		sql:  "TemporalNamespaceDivision is null and status is null",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"exists":{"field":"ExecutionStatus"}}]}}`,
	},
	{
		// ExecutionStatus is stored as an integer in SQL databases, thus a prefix search
		// is only possible in Elasticsearch.
		name:   "ExecutionStatus starts with",
		in:     "ExecutionStatus STARTS_WITH 'Running'",
		sqlErr: `invalid expression: right-hand side of "starts_with" operator must be a literal string (got: Running)`,
		es:     `{"bool":{"filter":{"prefix":{"ExecutionStatus":"Running"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},

	// ExecutionDuration search attribute.
	{
		name: "ExecutionDuration nanoseconds",
		in:   "ExecutionDuration > 1000000",
		sql:  "TemporalNamespaceDivision is null and execution_duration > 1000000",
		es:   `{"bool":{"filter":{"range":{"ExecutionDuration":{"gt":1000000}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionDuration golang duration",
		in:   "ExecutionDuration > '10s'",
		sql:  "TemporalNamespaceDivision is null and execution_duration > 10000000000",
		es:   `{"bool":{"filter":{"range":{"ExecutionDuration":{"gt":10000000000}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionDuration days",
		in:   "ExecutionDuration > '2d'",
		sql:  "TemporalNamespaceDivision is null and execution_duration > 172800000000000",
		es:   `{"bool":{"filter":{"range":{"ExecutionDuration":{"gt":172800000000000}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionDuration hh:mm:ss",
		in:   "ExecutionDuration > '00:10:30'",
		sql:  "TemporalNamespaceDivision is null and execution_duration > 630000000000",
		es:   `{"bool":{"filter":{"range":{"ExecutionDuration":{"gt":630000000000}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// negative zero hours works because -0 = 0, it does not negate the duration (bug?)
		name: "ExecutionDuration negative 00:mm:ss",
		in:   "ExecutionDuration > '-00:10:30'",
		sql:  "TemporalNamespaceDivision is null and execution_duration > 630000000000",
		es:   `{"bool":{"filter":{"range":{"ExecutionDuration":{"gt":630000000000}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionDuration between",
		in:   "ExecutionDuration BETWEEN '1s' AND '1m'",
		sql:  "TemporalNamespaceDivision is null and execution_duration between 1000000000 and 60000000000",
		es:   `{"bool":{"filter":{"range":{"ExecutionDuration":{"gte":1000000000,"lte":60000000000}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionDuration invalid value",
		in:   "ExecutionDuration > 'foo'",
		err:  "invalid expression: invalid duration value for search attribute ExecutionDuration: foo",
	},
	{
		name: "ExecutionDuration negative value",
		in:   "ExecutionDuration > -1000",
		sql:  "TemporalNamespaceDivision is null and execution_duration > -1000",
		es:   `{"bool":{"filter":{"range":{"ExecutionDuration":{"gt":-1000}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionDuration positive sign value",
		in:   "ExecutionDuration > +1000",
		sql:  "TemporalNamespaceDivision is null and execution_duration > 1000",
		es:   `{"bool":{"filter":{"range":{"ExecutionDuration":{"gt":1000}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionDuration golang negative duration",
		in:   "ExecutionDuration > '-10s'",
		sql:  "TemporalNamespaceDivision is null and execution_duration > -10000000000",
		es:   `{"bool":{"filter":{"range":{"ExecutionDuration":{"gt":-10000000000}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionDuration golang positive sign duration",
		in:   "ExecutionDuration > '+10s'",
		sql:  "TemporalNamespaceDivision is null and execution_duration > 10000000000",
		es:   `{"bool":{"filter":{"range":{"ExecutionDuration":{"gt":10000000000}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ExecutionDuration negative golang duration",
		in:   "ExecutionDuration > -'10s'",
		err:  `invalid expression: unary operator not supported in "-'10s'"`,
	},
	{
		name: "ExecutionDuration positive sign golang duration",
		in:   "ExecutionDuration > +'10s'",
		err:  `invalid expression: unary operator not supported in "+'10s'"`,
	},
	{
		name: "ExecutionDuration negative hh:mm:ss",
		in:   "ExecutionDuration > '-01:10:30'",
		err:  "invalid expression: invalid duration value for search attribute ExecutionDuration: -01:10:30",
	},
	{
		name: "ExecutionDuration unary negative hh:mm:ss",
		in:   "ExecutionDuration > -'00:10:30'",
		err:  `invalid expression: unary operator not supported in "-'00:10:30'"`,
	},
	{
		name: "ExecutionDuration unary positive hh:mm:ss",
		in:   "ExecutionDuration > +'00:10:30'",
		err:  `invalid expression: unary operator not supported in "+'00:10:30'"`,
	},
	{
		name: "ExecutionDuration with bool value",
		in:   "ExecutionDuration > true",
		err:  "invalid expression: invalid value type for search attribute ExecutionDuration of type Int: true (type: bool)",
	},

	// KeywordList type search attributes.
	{
		name:     "KeywordList equal",
		in:       "AliasForKeywordList01 = 'foo'",
		mysql:    "TemporalNamespaceDivision is null and 'foo' member of (KeywordList01)",
		postgres: "TemporalNamespaceDivision is null and KeywordList01 @> jsonb_build_array('foo')",
		sqlite:   `TemporalNamespaceDivision is null and rowid in (select rowid from executions_visibility_fts_keyword_list where executions_visibility_fts_keyword_list = 'KeywordList01 : ("foo")')`,
		es:       `{"bool":{"filter":{"term":{"KeywordList01":"foo"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "KeywordList not equal",
		in:       "AliasForKeywordList01 != 'foo'",
		mysql:    "TemporalNamespaceDivision is null and (not 'foo' member of (KeywordList01))",
		postgres: "TemporalNamespaceDivision is null and (not KeywordList01 @> jsonb_build_array('foo'))",
		sqlite:   `TemporalNamespaceDivision is null and rowid not in (select rowid from executions_visibility_fts_keyword_list where executions_visibility_fts_keyword_list = 'KeywordList01 : ("foo")')`,
		es:       `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"term":{"KeywordList01":"foo"}}]}}`,
	},
	{
		name:     "KeywordList in",
		in:       "AliasForKeywordList01 IN ('foo', 'bar')",
		mysql:    `TemporalNamespaceDivision is null and json_overlaps(KeywordList01, cast('["foo","bar"]' as json))`,
		postgres: "TemporalNamespaceDivision is null and (KeywordList01 @> jsonb_build_array('foo') or KeywordList01 @> jsonb_build_array('bar'))",
		sqlite:   `TemporalNamespaceDivision is null and rowid in (select rowid from executions_visibility_fts_keyword_list where executions_visibility_fts_keyword_list = 'KeywordList01 : ("foo" OR "bar")')`,
		es:       `{"bool":{"filter":{"terms":{"KeywordList01":["foo","bar"]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "KeywordList not in",
		in:       "AliasForKeywordList01 NOT IN ('foo', 'bar')",
		mysql:    `TemporalNamespaceDivision is null and (not json_overlaps(KeywordList01, cast('["foo","bar"]' as json)))`,
		postgres: "TemporalNamespaceDivision is null and (not (KeywordList01 @> jsonb_build_array('foo') or KeywordList01 @> jsonb_build_array('bar')))",
		sqlite:   `TemporalNamespaceDivision is null and rowid not in (select rowid from executions_visibility_fts_keyword_list where executions_visibility_fts_keyword_list = 'KeywordList01 : ("foo" OR "bar")')`,
		es:       `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"terms":{"KeywordList01":["foo","bar"]}}]}}`,
	},
	{
		name:     "KeywordList predefined search attribute",
		in:       "TemporalChangeVersion = 'foo'",
		mysql:    "TemporalNamespaceDivision is null and 'foo' member of (TemporalChangeVersion)",
		postgres: "TemporalNamespaceDivision is null and TemporalChangeVersion @> jsonb_build_array('foo')",
		sqlite:   `TemporalNamespaceDivision is null and rowid in (select rowid from executions_visibility_fts_keyword_list where executions_visibility_fts_keyword_list = 'TemporalChangeVersion : ("foo")')`,
		es:       `{"bool":{"filter":{"term":{"TemporalChangeVersion":"foo"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "KeywordList is null",
		in:   "AliasForKeywordList01 IS NULL",
		sql:  "TemporalNamespaceDivision is null and KeywordList01 is null",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"exists":{"field":"KeywordList01"}}]}}`,
	},
	{
		name: "KeywordList unsupported operator",
		in:   "AliasForKeywordList01 > 'foo'",
		err:  "operation is not supported: operator '>' not supported for KeywordList type search attribute 'AliasForKeywordList01'",
	},
	{
		name: "KeywordList starts with not supported",
		in:   "AliasForKeywordList01 STARTS_WITH 'foo'",
		err:  "operation is not supported: operator 'STARTS_WITH' not supported for KeywordList type search attribute 'AliasForKeywordList01'",
	},
	{
		name: "KeywordList invalid value type",
		in:   "AliasForKeywordList01 = 123",
		err:  "invalid expression: invalid value type for search attribute AliasForKeywordList01 of type KeywordList: 123 (type: int64)",
	},
	{
		name: "KeywordList with negative value",
		in:   "AliasForKeywordList01 = -'foo'",
		err:  `invalid expression: unary operator not supported in "-'foo'"`,
	},
	{
		name: "KeywordList with positive value",
		in:   "AliasForKeywordList01 = +'foo'",
		err:  `invalid expression: unary operator not supported in "+'foo'"`,
	},
	{
		name: "KeywordList in with negative value",
		in:   "AliasForKeywordList01 IN ('foo', -'bar')",
		err:  `invalid expression: unary operator not supported in "-'bar'"`,
	},
	{
		name: "KeywordList in with positive value",
		in:   "AliasForKeywordList01 IN ('foo', +'bar')",
		err:  `invalid expression: unary operator not supported in "+'bar'"`,
	},
	{
		name: "KeywordList not in with negative value",
		in:   "AliasForKeywordList01 NOT IN ('foo', -'bar')",
		err:  `invalid expression: unary operator not supported in "-'bar'"`,
	},
	{
		name: "KeywordList not in with positive value",
		in:   "AliasForKeywordList01 NOT IN ('foo', +'bar')",
		err:  `invalid expression: unary operator not supported in "+'bar'"`,
	},

	// Text type search attributes.
	{
		name:     "Text equal",
		in:       "AliasForText01 = 'foo bar'",
		mysql:    "TemporalNamespaceDivision is null and match(Text01) against ('foo bar' in natural language mode)",
		postgres: "TemporalNamespaceDivision is null and Text01 @@ 'foo | bar'::tsquery",
		sqlite:   `TemporalNamespaceDivision is null and rowid in (select rowid from executions_visibility_fts_text where executions_visibility_fts_text = 'Text01 : ("foo" OR "bar")')`,
		es:       `{"bool":{"filter":{"match":{"Text01":{"query":"foo bar"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "Text not equal",
		in:       "AliasForText01 != 'foo bar'",
		mysql:    "TemporalNamespaceDivision is null and (not match(Text01) against ('foo bar' in natural language mode))",
		postgres: "TemporalNamespaceDivision is null and (not Text01 @@ 'foo | bar'::tsquery)",
		sqlite:   `TemporalNamespaceDivision is null and rowid not in (select rowid from executions_visibility_fts_text where executions_visibility_fts_text = 'Text01 : ("foo" OR "bar")')`,
		es:       `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"match":{"Text01":{"query":"foo bar"}}}]}}`,
	},
	{
		name: "Text empty value",
		in:   "AliasForText01 = ''",
		err:  "invalid expression: no tokens found filtering on Text type search attribute AliasForText01",
	},
	{
		name: "Text blank value",
		in:   "AliasForText01 = '   '",
		err:  "invalid expression: no tokens found filtering on Text type search attribute AliasForText01",
	},
	{
		// Only blank values are rejected: the value is passed as is to the store converters,
		// which tokenize it.
		name:     "Text value with surrounding spaces",
		in:       "AliasForText01 = '  foo bar  '",
		mysql:    "TemporalNamespaceDivision is null and match(Text01) against ('  foo bar  ' in natural language mode)",
		postgres: "TemporalNamespaceDivision is null and Text01 @@ 'foo | bar'::tsquery",
		sqlite:   `TemporalNamespaceDivision is null and rowid in (select rowid from executions_visibility_fts_text where executions_visibility_fts_text = 'Text01 : ("foo" OR "bar")')`,
		es:       `{"bool":{"filter":{"match":{"Text01":{"query":"  foo bar  "}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "Text unsupported operator",
		in:   "AliasForText01 > 'foo'",
		err:  "operation is not supported: operator '>' not supported for Text type search attribute 'AliasForText01'",
	},
	{
		name: "Text in not supported",
		in:   "AliasForText01 IN ('foo', 'bar')",
		err:  "operation is not supported: operator 'IN' not supported for Text type search attribute 'AliasForText01'",
	},
	{
		name: "Text range condition not supported",
		in:   "AliasForText01 BETWEEN 'a' AND 'b'",
		err:  "invalid expression: cannot do range condition on search attribute 'AliasForText01' of type Text",
	},
	{
		name: "Text invalid value type",
		in:   "AliasForText01 = 123",
		err:  "invalid expression: invalid value type for search attribute AliasForText01 of type Text: 123 (type: int64)",
	},
	{
		name: "Text with negative value",
		in:   "AliasForText01 = -'foo'",
		err:  `invalid expression: unary operator not supported in "-'foo'"`,
	},
	{
		name: "Text with positive value",
		in:   "AliasForText01 = +'foo'",
		err:  `invalid expression: unary operator not supported in "+'foo'"`,
	},

	// Search attribute name resolution.
	{
		name: "custom search attribute by field name",
		in:   "Keyword01 = 'foo'",
		sql:  "TemporalNamespaceDivision is null and Keyword01 = 'foo'",
		es:   `{"bool":{"filter":{"term":{"Keyword01":"foo"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "custom search attribute with backticks",
		in:   "`AliasForKeyword01` = 'foo'",
		sql:  "TemporalNamespaceDivision is null and Keyword01 = 'foo'",
		es:   `{"bool":{"filter":{"term":{"Keyword01":"foo"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "custom search attribute alias with hyphen",
		in:   "`AliasWithHyphenFor-Keyword01` = 'foo'",
		sql:  "TemporalNamespaceDivision is null and Keyword01 = 'foo'",
		es:   `{"bool":{"filter":{"term":{"Keyword01":"foo"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name:     "predefined search attribute without Temporal prefix",
		in:       "PauseInfo = 'foo'",
		mysql:    "TemporalNamespaceDivision is null and 'foo' member of (TemporalPauseInfo)",
		postgres: "TemporalNamespaceDivision is null and TemporalPauseInfo @> jsonb_build_array('foo')",
		sqlite:   `TemporalNamespaceDivision is null and rowid in (select rowid from executions_visibility_fts_keyword_list where executions_visibility_fts_keyword_list = 'TemporalPauseInfo : ("foo")')`,
		es:       `{"bool":{"filter":{"term":{"TemporalPauseInfo":"foo"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "system search attribute with Temporal prefix",
		in:   "TemporalHistoryLength > 10",
		sql:  "TemporalNamespaceDivision is null and history_length > 10",
		es:   `{"bool":{"filter":{"range":{"HistoryLength":{"gt":10}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "ScheduleId is mapped to WorkflowId",
		in:   "ScheduleId = 'sched-id'",
		sql:  "TemporalNamespaceDivision is null and workflow_id = 'sched-id'",
		es:   `{"bool":{"filter":{"term":{"WorkflowId":"sched-id"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "TemporalScheduleId is mapped to WorkflowId",
		in:   "TemporalScheduleId = 'sched-id'",
		sql:  "TemporalNamespaceDivision is null and workflow_id = 'sched-id'",
		es:   `{"bool":{"filter":{"term":{"WorkflowId":"sched-id"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "unknown search attribute",
		in:   "Foo = 'bar'",
		err:  "invalid search attribute: Foo",
	},
	{
		name: "reserved field name is not a search attribute",
		in:   "NamespaceId = 'foo'",
		err:  "invalid search attribute: NamespaceId",
	},

	// Namespace division.
	{
		name: "explicit namespace division",
		in:   "TemporalNamespaceDivision = 'foo'",
		sql:  "TemporalNamespaceDivision = 'foo'",
		es:   `{"term":{"TemporalNamespaceDivision":"foo"}}`,
	},
	{
		name: "explicit namespace division is null",
		in:   "TemporalNamespaceDivision IS NULL",
		sql:  "TemporalNamespaceDivision is null",
		es:   `{"bool":{"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "match any namespace division",
		in:   "TemporalNamespaceDivision IS NULL OR TemporalNamespaceDivision IS NOT NULL",
		// The query already filters on TemporalNamespaceDivision, so the default filter is
		// not applied and the expression is not wrapped.
		sql: "TemporalNamespaceDivision is null or TemporalNamespaceDivision is not null",
		es:  `{"bool":{"minimum_should_match":"1","should":[{"bool":{"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}},{"exists":{"field":"TemporalNamespaceDivision"}}]}}`,
	},
	{
		// The two equality conditions on the same field are merged into a single terms
		// condition, which leaves a single clause in the should clauses, so it becomes a
		// filter clause.
		name: "namespace division in complex query",
		in:   "WorkflowId = 'wid' AND (TemporalNamespaceDivision = 'foo' OR TemporalNamespaceDivision = 'bar')",
		sql:  "workflow_id = 'wid' and (TemporalNamespaceDivision = 'foo' or TemporalNamespaceDivision = 'bar')",
		es:   `{"bool":{"filter":[{"term":{"WorkflowId":"wid"}},{"bool":{"filter":{"terms":{"TemporalNamespaceDivision":["foo","bar"]}}}}]}}`,
	},

	// Logical operators.
	{
		name: "and expression",
		in:   "WorkflowId = 'wid' AND ExecutionStatus = 'Running'",
		sql:  "TemporalNamespaceDivision is null and (workflow_id = 'wid' and status = 1)",
		es:   `{"bool":{"filter":[{"term":{"WorkflowId":"wid"}},{"term":{"ExecutionStatus":"Running"}}],"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "or expression",
		in:   "WorkflowId = 'wid' OR RunId = 'rid'",
		sql:  "TemporalNamespaceDivision is null and (workflow_id = 'wid' or run_id = 'rid')",
		es:   `{"bool":{"filter":{"bool":{"minimum_should_match":"1","should":[{"term":{"WorkflowId":"wid"}},{"term":{"RunId":"rid"}}]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "multiple and expressions",
		in:   "WorkflowId = 'wid' AND RunId = 'rid' AND WorkflowType = 'wtype'",
		sql:  "TemporalNamespaceDivision is null and ((workflow_id = 'wid' and run_id = 'rid') and workflow_type_name = 'wtype')",
		es:   `{"bool":{"filter":[{"term":{"WorkflowId":"wid"}},{"term":{"RunId":"rid"}},{"term":{"WorkflowType":"wtype"}}],"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "multiple or expressions",
		in:   "WorkflowId = 'wid' OR RunId = 'rid' OR WorkflowType = 'wtype'",
		sql:  "TemporalNamespaceDivision is null and (workflow_id = 'wid' or run_id = 'rid' or workflow_type_name = 'wtype')",
		es:   `{"bool":{"filter":{"bool":{"minimum_should_match":"1","should":[{"term":{"WorkflowId":"wid"}},{"term":{"RunId":"rid"}},{"term":{"WorkflowType":"wtype"}}]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "and or precedence",
		in:   "WorkflowId = 'wid' AND RunId = 'rid' OR WorkflowType = 'wtype'",
		sql:  "TemporalNamespaceDivision is null and (workflow_id = 'wid' and run_id = 'rid' or workflow_type_name = 'wtype')",
		es:   `{"bool":{"filter":{"bool":{"minimum_should_match":"1","should":[{"bool":{"filter":[{"term":{"WorkflowId":"wid"}},{"term":{"RunId":"rid"}}]}},{"term":{"WorkflowType":"wtype"}}]}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "parenthesized expression",
		in:   "WorkflowId = 'wid' AND (RunId = 'rid' OR WorkflowType = 'wtype')",
		sql:  "TemporalNamespaceDivision is null and (workflow_id = 'wid' and (run_id = 'rid' or workflow_type_name = 'wtype'))",
		es:   `{"bool":{"filter":[{"term":{"WorkflowId":"wid"}},{"bool":{"minimum_should_match":"1","should":[{"term":{"RunId":"rid"}},{"term":{"WorkflowType":"wtype"}}]}}],"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "nested parenthesized expression",
		in:   "((WorkflowId = 'wid'))",
		sql:  "TemporalNamespaceDivision is null and workflow_id = 'wid'",
		es:   `{"bool":{"filter":{"term":{"WorkflowId":"wid"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "not expression",
		in:   "NOT WorkflowId = 'wid'",
		sql:  "TemporalNamespaceDivision is null and (not workflow_id = 'wid')",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"term":{"WorkflowId":"wid"}}]}}`,
	},
	{
		name: "not parenthesized and expression",
		in:   "NOT (WorkflowId = 'wid' AND RunId = 'rid')",
		sql:  "TemporalNamespaceDivision is null and (not (workflow_id = 'wid' and run_id = 'rid'))",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"bool":{"filter":[{"term":{"WorkflowId":"wid"}},{"term":{"RunId":"rid"}}]}}]}}`,
	},
	{
		name: "not parenthesized or expression",
		in:   "NOT (WorkflowId = 'wid' OR RunId = 'rid')",
		sql:  "TemporalNamespaceDivision is null and (not (workflow_id = 'wid' or run_id = 'rid'))",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"term":{"WorkflowId":"wid"}},{"term":{"RunId":"rid"}}]}}`,
	},
	{
		name: "not is null expression",
		in:   "NOT CloseTime IS NULL",
		sql:  "TemporalNamespaceDivision is null and (not close_time is null)",
		es:   `{"bool":{"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"bool":{"must_not":{"exists":{"field":"CloseTime"}}}}]}}`,
	},
	// Range query merging: Elasticsearch merges range conditions on the same field into a
	// single range query whenever they end up in the same `filter` clause, keeping the most
	// restrictive bound of each side. This is an Elasticsearch-only optimization, the SQL
	// output is unchanged.
	{
		name: "merge range conditions on same field",
		in:   "HistoryLength > 1 AND HistoryLength < 10",
		sql:  "TemporalNamespaceDivision is null and (history_length > 1 and history_length < 10)",
		es:   `{"bool":{"filter":{"range":{"HistoryLength":{"gt":1,"lt":10}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// The unset bounds are omitted from the Elasticsearch query, but a zero value is a
		// valid bound and must be kept.
		name: "range condition with zero value",
		in:   "HistoryLength > 0",
		sql:  "TemporalNamespaceDivision is null and history_length > 0",
		es:   `{"bool":{"filter":{"range":{"HistoryLength":{"gt":0}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "merge range conditions with same operator",
		in:   "HistoryLength > 1 AND HistoryLength > 5",
		sql:  "TemporalNamespaceDivision is null and (history_length > 1 and history_length > 5)",
		es:   `{"bool":{"filter":{"range":{"HistoryLength":{"gt":5}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "merge range conditions keeping most restrictive bounds",
		in: "HistoryLength >= 1 AND HistoryLength <= 10 " +
			"AND HistoryLength >= 5 AND HistoryLength <= 20",
		sql: "TemporalNamespaceDivision is null and " +
			"(((history_length >= 1 and history_length <= 10) and history_length >= 5) " +
			"and history_length <= 20)",
		es: `{"bool":{"filter":{"range":{"HistoryLength":{"gte":5,"lte":10}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// The `gte: 1` bound is redundant with `gt: 5` and is dropped.
		name: "merge between with range condition",
		in:   "HistoryLength BETWEEN 1 AND 10 AND HistoryLength > 5",
		sql:  "TemporalNamespaceDivision is null and (history_length between 1 and 10 and history_length > 5)",
		es:   `{"bool":{"filter":{"range":{"HistoryLength":{"gt":5,"lte":10}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// The `gt: 1` bound is redundant with `gte: 5` and is dropped.
		name: "merge range conditions with redundant strict bound",
		in:   "HistoryLength > 1 AND HistoryLength >= 5",
		sql:  "TemporalNamespaceDivision is null and (history_length > 1 and history_length >= 5)",
		es:   `{"bool":{"filter":{"range":{"HistoryLength":{"gte":5}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// `lt: 10` and `lte: 10` bound the same value, the strictest one is kept.
		name: "merge range conditions with equal upper bounds",
		in:   "HistoryLength < 10 AND HistoryLength <= 10",
		sql:  "TemporalNamespaceDivision is null and (history_length < 10 and history_length <= 10)",
		es:   `{"bool":{"filter":{"range":{"HistoryLength":{"lt":10}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "merge keyword range conditions",
		in:   "AliasForKeyword01 > 'a' AND AliasForKeyword01 < 'z'",
		sql:  "TemporalNamespaceDivision is null and (Keyword01 > 'a' and Keyword01 < 'z')",
		es:   `{"bool":{"filter":{"range":{"Keyword01":{"gt":"a","lt":"z"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "merge datetime range conditions",
		in:   "StartTime > '2020-01-01T00:00:00Z' AND StartTime < '2020-02-01T00:00:00Z'",
		sql:  "TemporalNamespaceDivision is null and (start_time > '2020-01-01 00:00:00' and start_time < '2020-02-01 00:00:00')",
		sqlite: "TemporalNamespaceDivision is null and " +
			"(start_time > '2020-01-01 00:00:00+00:00' and start_time < '2020-02-01 00:00:00+00:00')",
		es: `{"bool":{"filter":{"range":{"StartTime":{"gt":"2020-01-01T00:00:00Z","lt":"2020-02-01T00:00:00Z"}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// Datetime bounds reach the merge as RFC3339Nano strings, and RFC3339Nano is variable
		// width: it drops trailing zeros from the fractional seconds, and the whole fractional
		// part when it is zero. So these two bounds first differ at 'Z' (0x5A) against '.'
		// (0x2E), which puts the earlier instant later in byte order. The merge has to keep
		// the later instant anyway, otherwise it would match workflows the query excludes.
		name: "merge datetime range conditions differing only in sub-second precision",
		in: "StartTime >= '2026-01-01T00:00:00Z' " +
			"AND StartTime >= '2026-01-01T00:00:00.000000001Z'",
		// The SQL converters don't merge range conditions, and they format datetime values
		// with microsecond precision, so the 1ns difference between the bounds is truncated
		// away and both come out identical.
		sql: "TemporalNamespaceDivision is null and " +
			"(start_time >= '2026-01-01 00:00:00' and start_time >= '2026-01-01 00:00:00')",
		sqlite: "TemporalNamespaceDivision is null and " +
			"(start_time >= '2026-01-01 00:00:00+00:00' and " +
			"start_time >= '2026-01-01 00:00:00+00:00')",
		es: `{"bool":{"filter":{"range":{"StartTime":{"gte":"2026-01-01T00:00:00.000000001Z"}}},` +
			`"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "merge execution duration range conditions",
		in:   "ExecutionDuration > '1s' AND ExecutionDuration < '1m'",
		sql:  "TemporalNamespaceDivision is null and (execution_duration > 1000000000 and execution_duration < 60000000000)",
		es:   `{"bool":{"filter":{"range":{"ExecutionDuration":{"gt":1000000000,"lt":60000000000}}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// Conditions keep their relative order, and the merged range condition takes the
		// position of the first range condition on that field.
		name: "merged range condition keeps its position among non range conditions",
		in:   "WorkflowId = 'wid' AND HistoryLength > 1 AND RunId = 'rid'",
		sql: "TemporalNamespaceDivision is null and " +
			"((workflow_id = 'wid' and history_length > 1) and run_id = 'rid')",
		es: `{"bool":{"filter":[{"term":{"WorkflowId":"wid"}},` +
			`{"range":{"HistoryLength":{"gt":1}}},` +
			`{"term":{"RunId":"rid"}}],` +
			`"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// Nested AND expressions are flattened into a single bool query, so the range
		// conditions still end up in the same filter clause and get merged.
		name: "merge range conditions across nested and expressions",
		in:   "HistoryLength > 1 AND (HistoryLength < 10 AND WorkflowId = 'wid')",
		sql: "TemporalNamespaceDivision is null and " +
			"(history_length > 1 and (history_length < 10 and workflow_id = 'wid'))",
		es: `{"bool":{"filter":[{"range":{"HistoryLength":{"gt":1,"lt":10}}},` +
			`{"term":{"WorkflowId":"wid"}}],` +
			`"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// Range conditions on distinct fields are merged independently, each one keeping
		// the position of the first range condition on its field.
		name: "merge range conditions on distinct fields",
		in: "HistoryLength > 1 AND StateTransitionCount < 10 " +
			"AND HistoryLength < 20 AND StateTransitionCount > 2",
		sql: "TemporalNamespaceDivision is null and " +
			"(((history_length > 1 and state_transition_count < 10) and " +
			"history_length < 20) and state_transition_count > 2)",
		es: `{"bool":{"filter":[{"range":{"HistoryLength":{"gt":1,"lt":20}}},` +
			`{"range":{"StateTransitionCount":{"gt":2,"lt":10}}}],` +
			`"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "merge range conditions inside or expression",
		in:   "(HistoryLength > 1 AND HistoryLength < 10) OR WorkflowId = 'wid'",
		sql: "TemporalNamespaceDivision is null and " +
			"((history_length > 1 and history_length < 10) or workflow_id = 'wid')",
		es: `{"bool":{"filter":{"bool":{"minimum_should_match":"1","should":[` +
			`{"bool":{"filter":{"range":{"HistoryLength":{"gt":1,"lt":10}}}}},` +
			`{"term":{"WorkflowId":"wid"}}]}},` +
			`"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// Only filter clauses are merged: the range conditions of an OR expression land in
		// the should clause and are left as is.
		name: "range conditions in or expression are not merged",
		in:   "HistoryLength > 1 OR HistoryLength < 10",
		sql:  "TemporalNamespaceDivision is null and (history_length > 1 or history_length < 10)",
		es: `{"bool":{"filter":{"bool":{"minimum_should_match":"1","should":[` +
			`{"range":{"HistoryLength":{"gt":1}}},` +
			`{"range":{"HistoryLength":{"lt":10}}}]}},` +
			`"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// Equality conditions on the same field are merged into a single terms condition,
		// which leaves a single clause in the should clauses, so it becomes a filter clause.
		name: "merge equality conditions in or expression",
		in:   "WorkflowId = 'wid1' OR WorkflowId = 'wid2'",
		sql:  "TemporalNamespaceDivision is null and (workflow_id = 'wid1' or workflow_id = 'wid2')",
		es: `{"bool":{"filter":{"bool":{"filter":{"terms":{"WorkflowId":["wid1","wid2"]}}}},` +
			`"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		name: "merge equality and in conditions in or expression",
		in:   "WorkflowId IN ('wid1', 'wid2') OR WorkflowId = 'wid3'",
		sql: "TemporalNamespaceDivision is null and " +
			"(workflow_id in ('wid1', 'wid2') or workflow_id = 'wid3')",
		es: `{"bool":{"filter":{"bool":{"filter":{"terms":{"WorkflowId":["wid1","wid2","wid3"]}}}},` +
			`"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// Conditions on distinct fields are merged independently and keep their relative
		// order, so more than one clause is left in the should clauses.
		name: "merge equality conditions on distinct fields in or expression",
		in:   "WorkflowId = 'wid1' OR RunId = 'rid' OR WorkflowId = 'wid2'",
		sql: "TemporalNamespaceDivision is null and " +
			"(workflow_id = 'wid1' or run_id = 'rid' or workflow_id = 'wid2')",
		es: `{"bool":{"filter":{"bool":{"minimum_should_match":"1","should":[` +
			`{"terms":{"WorkflowId":["wid1","wid2"]}},` +
			`{"term":{"RunId":"rid"}}]}},` +
			`"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// Only should clauses are merged: equality conditions of an AND expression land in
		// the filter clauses and are left as is.
		name: "equality conditions in and expression are not merged",
		in:   "WorkflowId = 'wid1' AND WorkflowId = 'wid2'",
		sql:  "TemporalNamespaceDivision is null and (workflow_id = 'wid1' and workflow_id = 'wid2')",
		es: `{"bool":{"filter":[{"term":{"WorkflowId":"wid1"}},{"term":{"WorkflowId":"wid2"}}],` +
			`"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// Only should clauses are merged: a negated equality condition lands in the must_not
		// clause and is left as is.
		name: "negated equality conditions in or expression are not merged",
		in:   "WorkflowId != 'wid1' OR WorkflowId != 'wid2'",
		sql:  "TemporalNamespaceDivision is null and (workflow_id != 'wid1' or workflow_id != 'wid2')",
		es: `{"bool":{"filter":{"bool":{"minimum_should_match":"1","should":[` +
			`{"bool":{"must_not":{"term":{"WorkflowId":"wid1"}}}},` +
			`{"bool":{"must_not":{"term":{"WorkflowId":"wid2"}}}}]}},` +
			`"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
	},
	{
		// Only filter clauses are merged: a negated range condition lands in the must_not
		// clause and is left as is.
		name: "range condition in not expression is not merged",
		in:   "HistoryLength NOT BETWEEN 1 AND 10 AND HistoryLength > 20",
		sql: "TemporalNamespaceDivision is null and " +
			"(history_length not between 1 and 10 and history_length > 20)",
		es: `{"bool":{"filter":{"range":{"HistoryLength":{"gt":20}}},` +
			`"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},` +
			`{"range":{"HistoryLength":{"gte":1,"lte":10}}}]}}`,
	},
	{
		name: "complex query",
		in: "WorkflowType = 'wtype' AND ExecutionStatus IN ('Running', 'Failed') " +
			"AND (StartTime > '2020-01-02T15:04:05Z' OR CloseTime IS NULL) " +
			"AND NOT AliasForKeyword01 STARTS_WITH 'foo'",
		mysql: "TemporalNamespaceDivision is null and " +
			"(((workflow_type_name = 'wtype' and status in (1, 3)) and " +
			"(start_time > '2020-01-02 15:04:05' or close_time is null)) and " +
			"(not Keyword01 like 'foo%' escape '!'))",
		postgres: "TemporalNamespaceDivision is null and " +
			"(((workflow_type_name = 'wtype' and status in (1, 3)) and " +
			"(start_time > '2020-01-02 15:04:05' or close_time is null)) and " +
			"(not Keyword01 like 'foo%' escape '!'))",
		sqlite: "TemporalNamespaceDivision is null and " +
			"(((workflow_type_name = 'wtype' and status in (1, 3)) and " +
			"(start_time > '2020-01-02 15:04:05+00:00' or close_time is null)) and " +
			"(not Keyword01 like 'foo%' escape '!'))",
		es: `{"bool":{"filter":[{"term":{"WorkflowType":"wtype"}},` +
			`{"terms":{"ExecutionStatus":["Running","Failed"]}},` +
			`{"bool":{"minimum_should_match":"1","should":[` +
			`{"range":{"StartTime":{"gt":"2020-01-02T15:04:05Z"}}},` +
			`{"bool":{"must_not":{"exists":{"field":"CloseTime"}}}}]}}],` +
			`"must_not":[{"exists":{"field":"TemporalNamespaceDivision"}},{"prefix":{"Keyword01":"foo"}}]}}`,
	},
	{
		name: "error inside and expression",
		in:   "WorkflowId = 'wid' AND Foo = 'bar'",
		err:  "invalid search attribute: Foo",
	},
	{
		name: "error inside or expression",
		in:   "Foo = 'bar' OR WorkflowId = 'wid'",
		err:  "invalid search attribute: Foo",
	},
	{
		name: "error inside not expression",
		in:   "NOT Foo = 'bar'",
		err:  "invalid search attribute: Foo",
	},

	// GROUP BY clause.
	{
		name:    "group by execution status",
		in:      "GROUP BY ExecutionStatus",
		sql:     "TemporalNamespaceDivision is null",
		es:      `{"bool":{"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
		groupBy: []string{"ExecutionStatus"},
	},
	{
		name:    "group by with where clause",
		in:      "WorkflowType = 'wtype' GROUP BY ExecutionStatus",
		sql:     "TemporalNamespaceDivision is null and workflow_type_name = 'wtype'",
		es:      `{"bool":{"filter":{"term":{"WorkflowType":"wtype"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
		groupBy: []string{"ExecutionStatus"},
	},
	{
		name:    "group by namespace division",
		in:      "GROUP BY TemporalNamespaceDivision",
		groupBy: []string{"TemporalNamespaceDivision"},
	},
	{
		name: "group by unsupported search attribute",
		in:   "GROUP BY WorkflowId",
		err:  "operation is not supported: 'GROUP BY' clause is not supported for search attribute WorkflowId",
	},
	{
		name: "group by multiple search attributes",
		in:   "GROUP BY ExecutionStatus, TemporalNamespaceDivision",
		err:  "operation is not supported: 'GROUP BY' clause supports only a single field",
	},
	{
		name: "group by unknown search attribute",
		in:   "GROUP BY Foo",
		err:  "invalid search attribute: Foo",
	},

	// ORDER BY clause.
	{
		name:    "order by",
		in:      "ORDER BY StartTime",
		sql:     "TemporalNamespaceDivision is null",
		es:      `{"bool":{"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
		orderBy: "order by start_time asc",
	},
	{
		name:    "order by desc",
		in:      "ORDER BY CloseTime DESC",
		sql:     "TemporalNamespaceDivision is null",
		es:      `{"bool":{"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
		orderBy: "order by close_time desc",
	},
	{
		name:    "order by multiple search attributes",
		in:      "ORDER BY StartTime DESC, RunId ASC",
		sql:     "TemporalNamespaceDivision is null",
		es:      `{"bool":{"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
		orderBy: "order by start_time desc, run_id asc",
	},
	{
		name:    "order by with where clause",
		in:      "WorkflowId = 'wid' ORDER BY StartTime DESC",
		sql:     "TemporalNamespaceDivision is null and workflow_id = 'wid'",
		es:      `{"bool":{"filter":{"term":{"WorkflowId":"wid"}},"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
		orderBy: "order by start_time desc",
	},
	{
		name:    "order by custom search attribute",
		in:      "ORDER BY AliasForKeyword01",
		sql:     "TemporalNamespaceDivision is null",
		es:      `{"bool":{"must_not":{"exists":{"field":"TemporalNamespaceDivision"}}}}`,
		orderBy: "order by Keyword01 asc",
	},
	{
		name: "order by text search attribute",
		in:   "ORDER BY AliasForText01",
		err:  "operation is not supported: unable to sort by search attribute type Text",
	},
	{
		name: "order by unknown search attribute",
		in:   "ORDER BY Foo",
		err:  "invalid search attribute: Foo",
	},

	// Malformed and unsupported queries.
	{
		name: "malformed query",
		in:   "this is not a query",
		err:  "malformed SQL query: syntax error at position 41 near 'a'",
	},
	{
		name: "missing value",
		in:   "WorkflowId =",
		err:  "malformed SQL query: syntax error at position 40",
	},
	{
		name: "incomplete expression",
		in:   "WorkflowId",
		err:  "invalid expression: incomplete expression",
	},
	{
		name: "column name on right hand side",
		in:   "WorkflowId = RunId",
		err:  `operation is not supported: column name on the right side of comparison expression (did you forget to quote "RunId"?)`,
	},
	{
		name: "function expression",
		in:   "length(WorkflowId)",
		err:  "operation is not supported: function expression",
	},
	{
		name: "function expression on left hand side",
		in:   "length(WorkflowId) = 5",
		err:  "invalid expression: must be a column name but was *sqlparser.FuncExpr",
	},
	{
		name: "function expression on right hand side",
		in:   "WorkflowId = length('foo')",
		err:  "operation is not supported: function calls are only supported with Datetime search attributes",
	},
	{
		name: "non-NOW function expression on datetime",
		in:   "StartTime = length('foo')",
		err:  `operation is not supported: function "length('foo')"`,
	},
	{
		name: "limit clause",
		in:   "WorkflowId = 'wid' LIMIT 10",
		err:  "operation is not supported: 'LIMIT' clause",
	},
	{
		name: "subquery",
		in:   "WorkflowId IN (SELECT * FROM table1)",
		err:  "invalid expression: unexpected value type *sqlparser.Subquery",
	},
	{
		name: "arithmetic expression",
		in:   "HistoryLength = 1 + 1",
		err:  "operation is not supported: binary operators are only supported with Datetime search attributes",
	},
	{
		name: "non-NOW arithmetic expression on datetime",
		in:   "StartTime > '2026-03-31T17:00:00Z' - '5h'",
		err:  `operation is not supported: expression "'2026-03-31T17:00:00Z' - '5h'", only NOW() and NOW() +/- 'duration' are supported`,
	},
	{
		name: "chained NOW() offsets on datetime",
		in:   "StartTime > NOW() - '1h' + '30m'",
		err:  `operation is not supported: expression "NOW() - '1h' + '30m'", only NOW() and NOW() +/- 'duration' are supported`,
	},
	{
		name: "unsupported unary operator",
		in:   "AliasForInt01 = ~1",
		err:  `operation is not supported: unary operator "~"`,
	},
}

// Run converts every test case with a new query converter, and checks the serialized query
// against the expected results of dialect.
func Run[T any](
	t *testing.T,
	dialect Dialect,
	newQueryConverter func() *query.QueryConverter[T],
	serialize func(T) (string, error),
) {
	for _, tc := range queryConverterTestCases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			expectedOut, expectedErr := tc.expected(dialect)
			// The query converter is stateful (e.g. it tracks if the query filtered by
			// namespace division), thus each test case requires a new instance.
			queryParams, err := newQueryConverter().WithQueryTime(queryTime).Convert(tc.in)
			if expectedErr != "" {
				r.Error(err)
				r.EqualError(err, expectedErr)
				var converterErr *query.ConverterError
				r.ErrorAs(err, &converterErr)
				r.Nil(queryParams)
				return
			}
			r.NoError(err)
			out, err := serialize(queryParams.QueryExpr)
			r.NoError(err)
			r.Equal(expectedOut, out)

			var groupBy []string
			for _, col := range queryParams.GroupBy {
				groupBy = append(groupBy, col.FieldName)
			}
			r.Equal(tc.groupBy, groupBy)
			r.Equal(tc.orderBy, strings.TrimSpace(sqlparser.String(queryParams.OrderBy)))
		})
	}
}
