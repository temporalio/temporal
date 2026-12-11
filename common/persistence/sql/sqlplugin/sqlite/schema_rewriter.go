package sqlite

import (
	"fmt"
	"regexp"
	"strings"
)

var (
	testSchemaCreateTablePattern = regexp.MustCompile(`(?i)^\s*create\s+(?:temp(?:orary)?\s+)?table\b`)
	testSchemaSizedColumnPattern = regexp.MustCompile(`(?im)(?:^|[,(])\s*("?[a-z_][a-z0-9_]*"?)\s+(varchar|varbinary)\s*\(\s*(\d+)\s*\)`)
)

// RewriteSchemaStatements makes SQLite schemas catch values that would
// fail against SQL databases that enforce VARCHAR(n) or VARBINARY(n) limits.
func (mdb *db) RewriteSchemaStatements(statements []string) []string {
	rewritten := make([]string, len(statements))
	for i, stmt := range statements {
		rewritten[i] = addSchemaLengthChecks(stmt)
	}
	return rewritten
}

func addSchemaLengthChecks(stmt string) string {
	// Only CREATE TABLE statements can accept generated table constraints.
	if !testSchemaCreateTablePattern.MatchString(stmt) {
		return stmt
	}

	sizedColumns := testSchemaSizedColumnPattern.FindAllStringSubmatch(stmt, -1)
	if len(sizedColumns) == 0 {
		return stmt
	}

	// Append table-level CHECK constraints instead of editing column definitions.
	tableConstraintOffset := strings.LastIndex(stmt, ")")
	if tableConstraintOffset < 0 {
		return stmt
	}

	var constraints strings.Builder
	for _, column := range sizedColumns {
		value := column[1]
		if strings.EqualFold(column[2], "varbinary") {
			value = fmt.Sprintf("CAST(%s AS BLOB)", value)
		}
		fmt.Fprintf(&constraints, ",\n\tCHECK(length(%s) <= %s)", value, column[3])
	}

	return stmt[:tableConstraintOffset] + constraints.String() + stmt[tableConstraintOffset:]
}
