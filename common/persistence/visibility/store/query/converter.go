//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination converter_mock.go

package query

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/temporalio/sqlparser"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/sqlquery"
)

type (
	// StoreQueryConverter interface abstracts the Visibility store expression builder.
	// The Convert* functions are the base comparison expressions builders, while the Build* functions
	// build the logical operators expressions.
	//
	// For example, for SQL databases, ExprT can be sqlparser.Expr which can be converted to string as
	// a standard SQL query. Check the following implementations for reference:
	// - SQL database: common/persistence/visibility/store/sql/query_converter.go
	// - Elasticsearch: common/persistence/visibility/store/elasticsearch/query_converter.go
	StoreQueryConverter[ExprT any] interface {
		GetDatetimeFormat() string

		BuildParenExpr(expr ExprT) (ExprT, error)

		BuildNotExpr(expr ExprT) (ExprT, error)

		BuildAndExpr(exprs ...ExprT) (ExprT, error)

		BuildOrExpr(exprs ...ExprT) (ExprT, error)

		ConvertComparisonExpr(operator string, col *SAColumn, value any) (ExprT, error)

		ConvertKeywordComparisonExpr(operator string, col *SAColumn, value any) (ExprT, error)

		ConvertKeywordListComparisonExpr(operator string, col *SAColumn, value any) (ExprT, error)

		ConvertTextComparisonExpr(operator string, col *SAColumn, value any) (ExprT, error)

		ConvertRangeExpr(operator string, col *SAColumn, from, to any) (ExprT, error)

		ConvertIsExpr(operator string, col *SAColumn) (ExprT, error)
	}

	QueryConverter[ExprT any] struct {
		storeQC       StoreQueryConverter[ExprT]
		saInterceptor SearchAttributeInterceptor

		namespaceName namespace.Name
		saTypeMap     searchattribute.NameTypeMap
		saMapper      searchattribute.Mapper
		chasmMapper   *chasm.VisibilitySearchAttributesMapper
		archetypeID   chasm.ArchetypeID

		// queryTime is the reference time used to resolve NOW() expressions. When zero,
		// getQueryTime() falls back to time.Now().UTC() at resolution time.
		queryTime time.Time

		// If disableDefaultNsDivision is true, don't auto add TemporalNamespaceDivision
		// filter if missing.
		disableDefaultNsDivision bool
		seenNamespaceDivision    bool

		// seenIllegalFieldName tracks illegal usage of field names in filters.
		// Eg: Keyword01 is a field name to be mapped to an alias. Using it directly
		// in a filter should be illegal.
		// This flag is only used to emit metric and log at this moment.
		seenIllegalFieldName bool

		metricsHandler metrics.Handler
		logger         log.Logger
	}

	QueryConverterOptionFunc[ExprT any] func(*QueryConverter[ExprT])

	QueryParams[ExprT any] struct {
		QueryExpr ExprT
		OrderBy   sqlparser.OrderBy
		// List of search attributes to group by (field name).
		GroupBy []*SAColumn
	}
)

var (
	groupByFieldAllowlist = []string{
		sadefs.ExecutionStatus,
		sadefs.TemporalNamespaceDivision,
	}

	groupByFieldPrefixAllowlist = []string{
		"TemporalLowCardinalityKeyword",
	}

	supportedComparisonOperators = []string{
		sqlparser.EqualStr,
		sqlparser.NotEqualStr,
		sqlparser.LessThanStr,
		sqlparser.GreaterThanStr,
		sqlparser.LessEqualStr,
		sqlparser.GreaterEqualStr,
		sqlparser.InStr,
		sqlparser.NotInStr,
	}

	supportedKeywordOperators = []string{
		sqlparser.EqualStr,
		sqlparser.NotEqualStr,
		sqlparser.LessThanStr,
		sqlparser.GreaterThanStr,
		sqlparser.LessEqualStr,
		sqlparser.GreaterEqualStr,
		sqlparser.InStr,
		sqlparser.NotInStr,
		sqlparser.StartsWithStr,
		sqlparser.NotStartsWithStr,
	}

	supportedKeywordListOperators = []string{
		sqlparser.EqualStr,
		sqlparser.NotEqualStr,
		sqlparser.InStr,
		sqlparser.NotInStr,
	}

	supportedTextOperators = []string{
		sqlparser.EqualStr,
		sqlparser.NotEqualStr,
	}

	supportedTypesRangeCond = []enumspb.IndexedValueType{
		enumspb.INDEXED_VALUE_TYPE_DATETIME,
		enumspb.INDEXED_VALUE_TYPE_DOUBLE,
		enumspb.INDEXED_VALUE_TYPE_INT,
		enumspb.INDEXED_VALUE_TYPE_KEYWORD,
	}
)

var fieldNameFilterAccepted = metrics.NewCounterDef("visibility_field_name_filter_accepted")

func NewQueryConverter[ExprT any](
	storeQC StoreQueryConverter[ExprT],
	namespaceName namespace.Name,
	saTypeMap searchattribute.NameTypeMap,
	saMapper searchattribute.Mapper,
	metricsHandler metrics.Handler,
	logger log.Logger,
) *QueryConverter[ExprT] {
	c := &QueryConverter[ExprT]{
		storeQC:       storeQC,
		saInterceptor: nopSearchAttributeInterceptor,

		namespaceName: namespaceName,
		saTypeMap:     saTypeMap,
		saMapper:      saMapper,

		disableDefaultNsDivision: false,
		seenNamespaceDivision:    false,
		seenIllegalFieldName:     false,

		metricsHandler: metricsHandler.WithTags(metrics.NamespaceTag(namespaceName.String())),
		logger:         logger,
	}
	return c
}

func (c *QueryConverter[ExprT]) WithSearchAttributeInterceptor(
	saInterceptor SearchAttributeInterceptor,
) *QueryConverter[ExprT] {
	if saInterceptor == nil {
		saInterceptor = nopSearchAttributeInterceptor
	}
	c.saInterceptor = saInterceptor
	return c
}

// WithQueryTime sets the reference time used to resolve NOW() expressions in the query.
// When not set, NOW() resolves to time.Now().UTC() at the time the query is converted.
func (c *QueryConverter[ExprT]) WithQueryTime(t time.Time) *QueryConverter[ExprT] {
	c.queryTime = t.UTC()
	return c
}

// getQueryTime returns the configured query time. If no query time was set via WithQueryTime,
// it computes time.Now().UTC() once on first call and caches it, so that all NOW()
// expressions within a single query evaluate to the same timestamp.
func (c *QueryConverter[ExprT]) getQueryTime() time.Time {
	if c.queryTime.IsZero() {
		c.queryTime = time.Now().UTC()
	}
	return c.queryTime
}

func (c *QueryConverter[ExprT]) WithChasmMapper(
	chasmMapper *chasm.VisibilitySearchAttributesMapper,
) *QueryConverter[ExprT] {
	c.chasmMapper = chasmMapper
	return c
}

func (c *QueryConverter[ExprT]) WithArchetypeID(
	archetypeID chasm.ArchetypeID,
) *QueryConverter[ExprT] {
	c.archetypeID = archetypeID
	return c
}

func (c *QueryConverter[ExprT]) WithDisableDefaultNamespaceDivision() *QueryConverter[ExprT] {
	c.disableDefaultNsDivision = true
	return c
}

func (c *QueryConverter[ExprT]) SeenNamespaceDivision() bool {
	return c.seenNamespaceDivision
}

func (c *QueryConverter[ExprT]) Convert(
	queryString string,
) (_ *QueryParams[ExprT], retError error) {
	// Convert function may throw unexpected panics (eg: bugs).
	// Capture them here to replace with an error.
	defer metrics.CapturePanic(c.logger, c.metricsHandler, &retError)

	queryParams, err := c.convertWhereString(queryString)
	if err != nil {
		return nil, err
	}

	if c.seenIllegalFieldName {
		c.logger.Warn(
			"Visibility query contains a filter on a field name",
			tag.WorkflowNamespace(c.namespaceName.String()),
			tag.String("query", queryString),
		)
		fieldNameFilterAccepted.With(c.metricsHandler).Record(1)
	}

	// If the query did not explicitly filter on TemporalNamespaceDivision,
	// try setting the namespace division filter based on the archetype ID,
	// else filter by null (no division).
	if !c.seenNamespaceDivision && !c.disableDefaultNsDivision {
		nsDivisionCol := NamespaceDivisionSAColumn()
		if err := c.saInterceptor.Intercept(nsDivisionCol); err != nil {
			return nil, err
		}

		var namespaceDivisionExpr ExprT
		if c.archetypeID != chasm.UnspecifiedArchetypeID {
			// For CHASM queries, filter by archetype ID
			namespaceDivisionExpr, err = c.storeQC.ConvertComparisonExpr(
				sqlparser.EqualStr,
				nsDivisionCol,
				strconv.Itoa(int(c.archetypeID)),
			)
		} else {
			// For regular workflow queries, filter by null (no division)
			namespaceDivisionExpr, err = c.storeQC.ConvertIsExpr(
				sqlparser.IsNullStr,
				nsDivisionCol,
			)
		}
		if err != nil {
			return nil, err
		}

		queryParams.QueryExpr, err = c.storeQC.BuildAndExpr(namespaceDivisionExpr, queryParams.QueryExpr)
		if err != nil {
			return nil, err
		}
	}

	return queryParams, nil
}

func (c *QueryConverter[ExprT]) convertWhereString(queryString string) (*QueryParams[ExprT], error) {
	where := strings.TrimSpace(queryString)
	if where != "" &&
		!strings.HasPrefix(strings.ToLower(where), "order by") &&
		!strings.HasPrefix(strings.ToLower(where), "group by") {
		where = "where " + where
	}
	// sqlparser can't parse just WHERE clause but instead accepts only valid SQL statement.
	sql := "select * from table1 " + where
	stmt, err := sqlparser.Parse(sql)
	if err != nil {
		return nil, NewConverterError("%s: %v", MalformedSqlQueryErrMessage, err)
	}

	//nolint:revive // type cast is guaranteed to be a *sqlparser.Select
	selectStmt, _ := stmt.(*sqlparser.Select)
	return c.convertSelectStmt(selectStmt)
}

func (c *QueryConverter[ExprT]) convertSelectStmt(
	sel *sqlparser.Select,
) (*QueryParams[ExprT], error) {
	// TODO: Forbid ORDER BY clause. It's currently allowed only with Elasticsearch for backwards
	// compatibility. Support for ORDER BY will be completely removed in a future release.
	// if sel.OrderBy != nil {
	// 	return nil, NewConverterError("%s: 'ORDER BY' clause", NotSupportedErrMessage)
	// }

	if sel.Limit != nil {
		return nil, NewConverterError("%s: 'LIMIT' clause", NotSupportedErrMessage)
	}

	if sel.Where == nil {
		sel.Where = &sqlparser.Where{
			Type: sqlparser.WhereStr,
			Expr: nil,
		}
	}

	res := &QueryParams[ExprT]{}
	if sel.Where.Expr != nil {
		queryExpr, err := c.convertWhereExpr(sel.Where.Expr)
		if err != nil {
			return nil, err
		}
		res.QueryExpr = queryExpr
	}

	if len(sel.GroupBy) > 1 {
		return nil, NewConverterError(
			"%s: 'GROUP BY' clause supports only a single field",
			NotSupportedErrMessage,
		)
	}
	for k := range sel.GroupBy {
		colName, err := c.convertColName(sel.GroupBy[k])
		if err != nil {
			return nil, err
		}
		if !IsGroupByFieldAllowed(colName.FieldName) {
			return nil, NewConverterError(
				"%s: 'GROUP BY' clause is not supported for search attribute %s",
				NotSupportedErrMessage,
				colName.Alias,
			)
		}
		res.GroupBy = append(res.GroupBy, colName)
	}

	for k := range sel.OrderBy {
		colName, err := c.convertColName(sel.OrderBy[k].Expr)
		if err != nil {
			return nil, err
		}
		if colName.FieldName == sadefs.TemporalTimeSkippingEnabled || colName.FieldName == sadefs.TemporalTimeSkippingHasSkippedDuration {
			return nil, NewConverterError(
				"%s: unable to sort by search attribute %s",
				NotSupportedErrMessage,
				colName.Alias,
			)
		}
		if colName.ValueType == enumspb.INDEXED_VALUE_TYPE_TEXT {
			return nil, NewConverterError(
				"%s: unable to sort by search attribute type %s",
				NotSupportedErrMessage,
				colName.ValueType,
			)
		}
		sel.OrderBy[k].Expr = colName
	}
	res.OrderBy = sel.OrderBy

	return res, nil
}

func (c *QueryConverter[ExprT]) convertWhereExpr(expr sqlparser.Expr) (ExprT, error) {
	var out ExprT
	if expr == nil {
		// this should never happen
		return out, serviceerror.NewInternal("where expression is nil")
	}

	switch e := expr.(type) {
	case *sqlparser.ParenExpr:
		return c.convertParenExpr(e)
	case *sqlparser.NotExpr:
		return c.convertNotExpr(e)
	case *sqlparser.AndExpr:
		return c.convertAndExpr(e)
	case *sqlparser.OrExpr:
		return c.convertOrExpr(e)
	case *sqlparser.ComparisonExpr:
		return c.convertComparisonExpr(e)
	case *sqlparser.RangeCond:
		return c.convertRangeCond(e)
	case *sqlparser.IsExpr:
		return c.convertIsExpr(e)
	case *sqlparser.FuncExpr:
		return out, NewConverterError("%s: function expression", NotSupportedErrMessage)
	case *sqlparser.ColName:
		return out, NewConverterError("%s: incomplete expression", InvalidExpressionErrMessage)
	default:
		return out, NewConverterError("%s: expression of type %T", NotSupportedErrMessage, e)
	}
}

func (c *QueryConverter[ExprT]) convertParenExpr(expr *sqlparser.ParenExpr) (ExprT, error) {
	var out ExprT
	newExpr, err := c.convertWhereExpr(expr.Expr)
	if err != nil {
		return out, err
	}
	return c.storeQC.BuildParenExpr(newExpr)
}

func (c *QueryConverter[ExprT]) convertNotExpr(expr *sqlparser.NotExpr) (ExprT, error) {
	var out ExprT
	newExpr, err := c.convertWhereExpr(expr.Expr)
	if err != nil {
		return out, err
	}
	return c.storeQC.BuildNotExpr(newExpr)
}

func (c *QueryConverter[ExprT]) convertAndExpr(expr *sqlparser.AndExpr) (ExprT, error) {
	var out ExprT
	left, err := c.convertWhereExpr(expr.Left)
	if err != nil {
		return out, err
	}
	right, err := c.convertWhereExpr(expr.Right)
	if err != nil {
		return out, err
	}
	return c.storeQC.BuildAndExpr(left, right)
}

func (c *QueryConverter[ExprT]) convertOrExpr(expr *sqlparser.OrExpr) (ExprT, error) {
	var out ExprT
	left, err := c.convertWhereExpr(expr.Left)
	if err != nil {
		return out, err
	}
	right, err := c.convertWhereExpr(expr.Right)
	if err != nil {
		return out, err
	}
	return c.storeQC.BuildOrExpr(left, right)
}

func (c *QueryConverter[ExprT]) convertComparisonExpr(
	expr *sqlparser.ComparisonExpr,
) (out ExprT, err error) {
	colName, err := c.convertColName(expr.Left)
	if err != nil {
		return out, err
	}

	values, err := c.parseValueExpr(expr.Right, colName.Alias, colName.FieldName, colName.ValueType)
	if err != nil {
		return out, err
	}

	if colName.FieldName == sadefs.TemporalTimeSkippingEnabled || colName.FieldName == sadefs.TemporalTimeSkippingHasSkippedDuration {
		return c.convertTimeSkippingFlagComparison(expr.Operator, colName, values)
	}

	switch colName.ValueType {
	case enumspb.INDEXED_VALUE_TYPE_KEYWORD:
		if !isSupportedKeywordOperator(expr.Operator) {
			return out, NewOperatorNotSupportedError(colName.Alias, colName.ValueType, expr.Operator)
		}
		return c.storeQC.ConvertKeywordComparisonExpr(expr.Operator, colName, values)
	case enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST:
		if !isSupportedKeywordListOperator(expr.Operator) {
			return out, NewOperatorNotSupportedError(colName.Alias, colName.ValueType, expr.Operator)
		}
		return c.storeQC.ConvertKeywordListComparisonExpr(expr.Operator, colName, values)
	case enumspb.INDEXED_VALUE_TYPE_TEXT:
		if !isSupportedTextOperator(expr.Operator) {
			return out, NewOperatorNotSupportedError(colName.Alias, colName.ValueType, expr.Operator)
		}
		return c.storeQC.ConvertTextComparisonExpr(expr.Operator, colName, values)
	default:
		if !isSupportedComparisonOperator(expr.Operator) {
			return out, NewOperatorNotSupportedError(colName.Alias, colName.ValueType, expr.Operator)
		}
		return c.storeQC.ConvertComparisonExpr(expr.Operator, colName, values)
	}
}

// convertTimeSkippingFlagComparison maps public booleans to the shared T/F keyword index.
// Missing state retains the usual search-attribute NULL semantics.
func (c *QueryConverter[ExprT]) convertTimeSkippingFlagComparison(
	operator string,
	col *SAColumn,
	value any,
) (out ExprT, err error) {
	positiveOperator := operator
	switch operator {
	case sqlparser.NotEqualStr:
		positiveOperator = sqlparser.EqualStr
	case sqlparser.NotInStr:
		positiveOperator = sqlparser.InStr
	default:
	}
	matchesFalse, matchesTrue, err := booleanComparisonMatches(positiveOperator, col, value)
	if err != nil {
		return out, err
	}
	stateCol := NewSAColumn(col.Alias, sadefs.TemporalTimeSkippingState, enumspb.INDEXED_VALUE_TYPE_KEYWORD)
	states := []string{
		sadefs.TimeSkippingStateDisabledUnused,
		sadefs.TimeSkippingStateDisabledUsed,
		sadefs.TimeSkippingStateEnabledUnused,
		sadefs.TimeSkippingStateEnabledUsed,
	}
	flagIndex := 0
	if col.FieldName == sadefs.TemporalTimeSkippingHasSkippedDuration {
		flagIndex = 1
	}
	values := make([]any, 0, len(states))
	for _, state := range states {
		flag := state[flagIndex]
		if (flag == sadefs.TimeSkippingStateFalse && matchesFalse) || (flag == sadefs.TimeSkippingStateTrue && matchesTrue) {
			values = append(values, state)
		}
	}
	if len(values) == 0 {
		// A contradiction preserves SQL NULL semantics, including under NOT.
		equal, err := c.storeQC.ConvertKeywordComparisonExpr(sqlparser.EqualStr, stateCol, states[0])
		if err != nil {
			return out, err
		}
		notEqual, err := c.storeQC.BuildNotExpr(equal)
		if err != nil {
			return out, err
		}
		return c.storeQC.BuildAndExpr(equal, notEqual)
	}
	positive, err := c.storeQC.ConvertKeywordComparisonExpr(sqlparser.InStr, stateCol, values)
	if err != nil {
		return out, err
	}
	if operator == sqlparser.NotEqualStr || operator == sqlparser.NotInStr {
		return c.storeQC.BuildNotExpr(positive)
	}
	return positive, nil
}

func (c *QueryConverter[ExprT]) convertRangeCond(expr *sqlparser.RangeCond) (ExprT, error) {
	var out ExprT
	colName, err := c.convertColName(expr.Left)
	if err != nil {
		return out, err
	}

	if !isSupportedTypeRangeCond(colName.ValueType) {
		return out, NewConverterError(
			"%s: cannot do range condition on search attribute '%s' of type %s",
			InvalidExpressionErrMessage,
			colName.Alias,
			colName.ValueType.String(),
		)
	}

	from, err := c.parseValueExpr(expr.From, colName.Alias, colName.FieldName, colName.ValueType)
	if err != nil {
		return out, err
	}

	to, err := c.parseValueExpr(expr.To, colName.Alias, colName.FieldName, colName.ValueType)
	if err != nil {
		return out, err
	}

	return c.storeQC.ConvertRangeExpr(expr.Operator, colName, from, to)
}

func (c *QueryConverter[ExprT]) convertIsExpr(expr *sqlparser.IsExpr) (ExprT, error) {
	var out ExprT
	colName, err := c.convertColName(expr.Expr)
	if err != nil {
		return out, err
	}

	if colName.FieldName == sadefs.TemporalTimeSkippingEnabled || colName.FieldName == sadefs.TemporalTimeSkippingHasSkippedDuration {
		colName = NewSAColumn(colName.Alias, sadefs.TemporalTimeSkippingState, enumspb.INDEXED_VALUE_TYPE_KEYWORD)
	}

	switch expr.Operator {
	case sqlparser.IsNullStr, sqlparser.IsNotNullStr:
		return c.storeQC.ConvertIsExpr(expr.Operator, colName)
	default:
		return out, NewConverterError(
			"%s: 'IS' operator can only be used as 'IS NULL' or 'IS NOT NULL'",
			InvalidExpressionErrMessage,
		)
	}
}

func (c *QueryConverter[ExprT]) convertColName(in sqlparser.Expr) (*SAColumn, error) {
	expr, ok := in.(*sqlparser.ColName)
	if !ok {
		return nil, NewConverterError(
			"%s: must be a column name but was %T",
			InvalidExpressionErrMessage,
			in,
		)
	}
	saAlias := strings.ReplaceAll(sqlparser.String(expr), "`", "")
	saFieldName, saType, err := ResolveSearchAttributeAlias(
		saAlias,
		c.namespaceName,
		c.saMapper,
		c.saTypeMap,
		c.chasmMapper,
		c.archetypeID,
	)
	if err != nil {
		return nil, err
	}

	if c.isIllegalFieldName(saAlias, saFieldName, saType) {
		c.seenIllegalFieldName = true
	}

	if saFieldName == sadefs.TemporalNamespaceDivision {
		c.seenNamespaceDivision = true
	}

	colName := NewSAColumn(saAlias, saFieldName, saType)
	if err := c.saInterceptor.Intercept(colName); err != nil {
		return nil, err
	}
	return colName, nil
}

// isIllegalFieldName returns true if saAlias is a field name used directly in the query instead
// of its alias, ie, it's either a CHASM field name or a preallocated custom search attribute field
// name. A namespace may register an alias identical to the field name it's mapped to, in which
// case using it is a legitimate use of the alias, and not of the field name.
func (c *QueryConverter[ExprT]) isIllegalFieldName(
	saAlias string,
	saFieldName string,
	saType enumspb.IndexedValueType,
) bool {
	if _, ok := c.chasmMapper.SATypeMap()[saAlias]; ok && !sadefs.IsSystem(saAlias) {
		return true
	}
	if saAlias != saFieldName || !sadefs.IsPreallocatedCSAFieldName(saAlias, saType) {
		return false
	}
	if c.saMapper != nil {
		// Check if the alias actually has the same name as the field name.
		fieldName, err := c.saMapper.GetFieldName(saAlias, c.namespaceName.String())
		return err != nil || fieldName != saAlias
	}
	return true
}

func (c *QueryConverter[ExprT]) parseValueExpr(
	expr sqlparser.Expr,
	saName string,
	saFieldName string,
	saType enumspb.IndexedValueType,
) (any, error) {
	switch e := expr.(type) {
	case *sqlparser.SQLVal:
		value, err := c.parseSQLVal(e, saName, saFieldName, saType)
		if err != nil {
			return nil, err
		}
		return value, nil
	case sqlparser.BoolVal:
		return c.validateValueType(saName, saType, bool(e))
	case sqlparser.ValTuple:
		// This is "in (1,2,3)" case.
		values := make([]any, 0, len(e))
		for i := range e {
			item, err := c.parseValueExpr(e[i], saName, saFieldName, saType)
			if err != nil {
				return nil, err
			}
			values = append(values, item)
		}
		return values, nil
	case *sqlparser.UnaryExpr:
		// Negative value may be parsed as UnaryExpr
		if e.Operator != sqlparser.UPlusStr && e.Operator != sqlparser.UMinusStr {
			return nil, NewConverterError(
				"%s: unary operator %q",
				NotSupportedErrMessage,
				e.Operator,
			)
		}
		if value, ok := e.Expr.(*sqlparser.SQLVal); !ok || value.Type == sqlparser.StrVal {
			return nil, NewConverterError(
				"%s: unary operator not supported in %q",
				InvalidExpressionErrMessage,
				sqlparser.String(expr),
			)
		}
		value, err := c.parseValueExpr(e.Expr, saName, saFieldName, saType)
		if err != nil {
			return nil, err
		}
		switch v := value.(type) {
		case int64:
			if e.Operator == sqlparser.UMinusStr {
				value = -v
			}
		case float64:
			if e.Operator == sqlparser.UMinusStr {
				value = -v
			}
		default:
			// This should never happen, but here to catch any unexpected case.
			return nil, NewConverterError(
				"%s: unary expression %q",
				InvalidExpressionErrMessage,
				sqlparser.String(expr),
			)
		}
		return value, nil
	case *sqlparser.GroupConcatExpr:
		return nil, NewConverterError("%s: 'group_concat'", NotSupportedErrMessage)
	case *sqlparser.FuncExpr:
		// Allow NOW() as a value, e.g. StartTime > NOW().
		if saType != enumspb.INDEXED_VALUE_TYPE_DATETIME {
			return nil, NewConverterError(
				"%s: function calls are only supported with Datetime search attributes",
				NotSupportedErrMessage,
			)
		}
		return c.parseDatetimeValueExpr(e)
	case *sqlparser.BinaryExpr:
		// Allow NOW() +/- 'duration', e.g. StartTime > NOW() - '5h'.
		if saType != enumspb.INDEXED_VALUE_TYPE_DATETIME {
			return nil, NewConverterError(
				"%s: binary operators are only supported with Datetime search attributes",
				NotSupportedErrMessage,
			)
		}
		return c.parseDatetimeValueExpr(e)
	case *sqlparser.ColName:
		return nil, NewConverterError(
			"%s: column name on the right side of comparison expression (did you forget to quote %q?)",
			NotSupportedErrMessage,
			sqlparser.String(expr),
		)
	default:
		return nil, NewConverterError(
			"%s: unexpected value type %T",
			InvalidExpressionErrMessage,
			expr,
		)
	}
}

// parseDatetimeValueExpr evaluates a NOW() or NOW() +/- 'duration' expression relative to the
// query time, and formats the result as a Datetime value.
func (c *QueryConverter[ExprT]) parseDatetimeValueExpr(expr sqlparser.Expr) (any, error) {
	t, err := evalDatetimeExpr(expr, c.getQueryTime())
	if err != nil {
		return nil, err
	}
	return t.UTC().Format(c.storeQC.GetDatetimeFormat()), nil
}

// evalDatetimeExpr evaluates NOW() to queryTime, and NOW() +/- 'duration' to queryTime shifted
// by the duration. Any other expression is an error.
func evalDatetimeExpr(expr sqlparser.Expr, queryTime time.Time) (time.Time, error) {
	unsupportedErr := NewConverterError(
		"%s: expression %q, only NOW() and NOW() +/- 'duration' are supported",
		NotSupportedErrMessage,
		sqlparser.String(expr),
	)
	switch e := expr.(type) {
	case *sqlparser.FuncExpr:
		return resolveNowFunc(e, queryTime)
	case *sqlparser.BinaryExpr:
		// Only a single offset applied directly to NOW() is supported.
		funcExpr, ok := e.Left.(*sqlparser.FuncExpr)
		if !ok {
			return time.Time{}, unsupportedErr
		}
		now, err := resolveNowFunc(funcExpr, queryTime)
		if err != nil {
			return time.Time{}, err
		}
		if e.Operator != sqlparser.PlusStr && e.Operator != sqlparser.MinusStr {
			return time.Time{}, NewConverterError(
				"%s: operator %q in %q, only + and - are supported",
				NotSupportedErrMessage,
				e.Operator,
				sqlparser.String(expr),
			)
		}
		sqlVal, ok := e.Right.(*sqlparser.SQLVal)
		if !ok || (sqlVal.Type != sqlparser.StrVal && sqlVal.Type != sqlparser.IntVal) {
			return time.Time{}, NewConverterError(
				"%s: duration offset in %q must be a quoted string or integer nanoseconds, e.g. NOW() - '5h' or NOW() - 300000000000",
				InvalidExpressionErrMessage,
				sqlparser.String(expr),
			)
		}
		duration, err := ParseDurationStr(string(sqlVal.Val))
		if err != nil {
			return time.Time{}, NewConverterError(
				"%s: invalid duration in %q: %v",
				InvalidExpressionErrMessage,
				sqlparser.String(expr),
				err,
			)
		}
		if e.Operator == sqlparser.MinusStr {
			duration = -duration
		}
		return now.Add(duration), nil
	default:
		return time.Time{}, unsupportedErr
	}
}

// resolveNowFunc returns queryTime if funcExpr is NOW(), and an error for any other function.
func resolveNowFunc(funcExpr *sqlparser.FuncExpr, queryTime time.Time) (time.Time, error) {
	if !funcExpr.Qualifier.IsEmpty() || !funcExpr.Name.EqualString("now") || len(funcExpr.Exprs) != 0 {
		return time.Time{}, NewConverterError(
			"%s: function %q",
			NotSupportedErrMessage,
			sqlparser.String(funcExpr),
		)
	}
	return queryTime, nil
}

// parseSQLVal handles values for specific search attributes.
// Returns a string, an int64 or a float64 if there are no errors.
// For datetime, converts to UTC.
// For execution status, converts string to enum value (only for system ExecutionStatus field).
// For execution duration, converts to nanoseconds.
func (c *QueryConverter[ExprT]) parseSQLVal(
	expr *sqlparser.SQLVal,
	saName string,
	saFieldName string,
	saType enumspb.IndexedValueType,
) (any, error) {
	// Using expr.Val instead of sqlparser.String(expr) because the latter escapes chars using MySQL
	// conventions which is incompatible with SQLite.
	var sqlValue string
	switch expr.Type {
	case sqlparser.StrVal:
		sqlValue = fmt.Sprintf(`'%s'`, expr.Val)
	default:
		sqlValue = string(expr.Val)
	}
	value, err := sqlquery.ParseValue(sqlValue)
	if err != nil {
		return nil, NewConverterError(
			"%s: unable to parse value %q",
			InvalidExpressionErrMessage,
			sqlparser.String(expr),
		)
	}

	switch saFieldName {
	case sadefs.ExecutionStatus:
		return parseExecutionStatusValue(value)
	case sadefs.ExecutionDuration:
		return parseExecutionDurationValue(value)
	default:
		return c.validateValueType(saName, saType, value)
	}
}

// validateValueType validates a single value type against the search attribute type,
// and returns the value formatted if needed.
// If search attribute type is:
//   - Int, Double: value type must be int64 or float64 and returns the input value;
//   - Bool: value type must be bool and returns the input value;
//   - Keyword, KeywordList: value type must be string and returns the input value;
//   - Text: value type must be string with a valid token (empty string or string
//     with only spaces are not valid) and returns the input value;
//   - Datetime: value type must be int64 (Unix nanos) or string and returns datetime
//     formated based on storeQC.GetDatetimeFormat() value.
func (c *QueryConverter[ExprT]) validateValueType(
	saName string,
	saType enumspb.IndexedValueType,
	value any,
) (any, error) {
	valueTypeErr := NewConverterError(
		"%s: invalid value type for search attribute %s of type %s: %#v (type: %T)",
		InvalidExpressionErrMessage,
		saName,
		saType.String(),
		value,
		value,
	)
	switch saType {
	case enumspb.INDEXED_VALUE_TYPE_INT, enumspb.INDEXED_VALUE_TYPE_DOUBLE:
		switch value.(type) {
		case int64, float64:
			// nothing to do
			return value, nil
		default:
			return nil, valueTypeErr
		}
	case enumspb.INDEXED_VALUE_TYPE_BOOL:
		if _, ok := value.(bool); !ok {
			return nil, valueTypeErr
		}
		return value, nil
	case enumspb.INDEXED_VALUE_TYPE_DATETIME:
		var tm time.Time
		switch v := value.(type) {
		case int64:
			tm = time.Unix(0, v)
		case string:
			var err error
			tm, err = time.Parse(time.RFC3339Nano, v)
			if err != nil {
				return nil, NewConverterError(
					"%s: unable to parse datetime '%s'",
					InvalidExpressionErrMessage,
					v,
				)
			}
		default:
			return nil, valueTypeErr
		}
		return tm.UTC().Format(c.storeQC.GetDatetimeFormat()), nil
	case enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST:
		if _, ok := value.(string); !ok {
			return nil, valueTypeErr
		}
		return value, nil
	case enumspb.INDEXED_VALUE_TYPE_TEXT:
		if v, ok := value.(string); !ok {
			return nil, valueTypeErr
		} else if strings.TrimSpace(v) == "" {
			return nil, NewConverterError(
				"%s: no tokens found filtering on Text type search attribute %s",
				InvalidExpressionErrMessage,
				saName,
			)
		}
		return value, nil
	default:
		return nil, NewConverterError(
			"%s: unknown search attribute type %s for %s",
			InvalidExpressionErrMessage,
			saType.String(),
			saName,
		)
	}
}

func IsGroupByFieldAllowed(fieldName string) bool {
	if slices.Contains(groupByFieldAllowlist, fieldName) {
		return true
	}
	for _, allowedPrefix := range groupByFieldPrefixAllowlist {
		if strings.HasPrefix(fieldName, allowedPrefix) {
			return true
		}
	}
	return false
}

func parseExecutionStatusValue(value any) (string, error) {
	switch v := value.(type) {
	case int64:
		if _, ok := enumspb.WorkflowExecutionStatus_name[int32(v)]; ok {
			return enumspb.WorkflowExecutionStatus(v).String(), nil
		}
		return "", NewConverterError(
			"%s: invalid %s value %v",
			InvalidExpressionErrMessage,
			sadefs.ExecutionStatus,
			v,
		)
	case string:
		if _, err := enumspb.WorkflowExecutionStatusFromString(v); err == nil {
			return v, nil
		}
		return "", NewConverterError(
			"%s: invalid %s value '%s'",
			InvalidExpressionErrMessage,
			sadefs.ExecutionStatus,
			v,
		)
	default:
		return "", NewConverterError(
			"%s: unexpected value type %T for search attribute %s",
			InvalidExpressionErrMessage,
			v,
			sadefs.ExecutionStatus,
		)
	}
}

func parseExecutionDurationValue(value any) (int64, error) {
	switch v := value.(type) {
	case int64:
		return v, nil
	case string:
		duration, err := ParseDurationStr(v)
		if err != nil {
			return 0, NewConverterError(
				"%s: invalid duration value for search attribute %s: %v",
				InvalidExpressionErrMessage,
				sadefs.ExecutionDuration,
				value,
			)
		}
		return duration.Nanoseconds(), nil
	default:
		return 0, NewConverterError(
			"%s: unexpected value type %T for search attribute %s",
			InvalidExpressionErrMessage,
			v,
			sadefs.ExecutionDuration,
		)
	}
}

func isSupportedComparisonOperator(operator string) bool {
	return slices.Contains(supportedComparisonOperators, operator)
}

func isSupportedKeywordOperator(operator string) bool {
	return slices.Contains(supportedKeywordOperators, operator)
}

func isSupportedKeywordListOperator(operator string) bool {
	return slices.Contains(supportedKeywordListOperators, operator)
}

func isSupportedTextOperator(operator string) bool {
	return slices.Contains(supportedTextOperators, operator)
}

func isSupportedTypeRangeCond(saType enumspb.IndexedValueType) bool {
	return slices.Contains(supportedTypesRangeCond, saType)
}
