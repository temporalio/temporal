package sqlite

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jmoiron/sqlx"
	"go.temporal.io/server/common/log"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/testing/parallelsuite"
)

type schemaRewriterSuite struct {
	parallelsuite.Suite[*schemaRewriterSuite]
}

func TestSchemaRewriterSuite(t *testing.T) {
	parallelsuite.Run(t, &schemaRewriterSuite{})
}

func (s *schemaRewriterSuite) TestEnforcesLengthChecks() {
	const varbinarySchema = `CREATE TABLE test (id BIGINT NOT NULL, value VARBINARY(272), PRIMARY KEY (id));`

	testCases := []struct {
		name                 string
		createTableStatement string
		validValue           any
		overlongValue        any
	}{
		{
			name: "create table",
			createTableStatement: `CREATE TABLE test (
				id BIGINT NOT NULL,
				value VARCHAR(3),
				PRIMARY KEY (id)
			);`,
			validValue:    "aéz",
			overlongValue: "abcd",
		},
		{
			name: "mixed case without semicolon",
			createTableStatement: `create table test (
				id BIGINT NOT NULL,
				value varchar(3),
				PRIMARY KEY (id)
			)`,
			validValue:    "abc",
			overlongValue: "abcd",
		},
		{
			name: "temporary table",
			createTableStatement: `CREATE TEMPORARY TABLE test (
				id BIGINT NOT NULL,
				value VARCHAR(3),
				PRIMARY KEY (id)
			);`,
			validValue:    "abc",
			overlongValue: "abcd",
		},
		{
			name: "if not exists",
			createTableStatement: `CREATE TABLE IF NOT EXISTS test (
				id BIGINT NOT NULL,
				value VARCHAR(3),
				PRIMARY KEY (id)
			);`,
			validValue:    "abc",
			overlongValue: "abcd",
		},
		{
			name:                 "single-line first varchar column",
			createTableStatement: `CREATE TABLE test (value VARCHAR(3), id BIGINT NOT NULL, PRIMARY KEY (id));`,
			validValue:           "abc",
			overlongValue:        "abcd",
		},
		{
			name:                 "varbinary blob",
			createTableStatement: varbinarySchema,
			validValue:           make([]byte, 272),
			overlongValue:        make([]byte, 273),
		},
		{
			name:                 "varbinary multibyte text",
			createTableStatement: varbinarySchema,
			validValue:           strings.Repeat("é", 136),
			overlongValue:        strings.Repeat("é", 137),
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func(s *schemaRewriterSuite) {
			schemaFile := filepath.Join(s.T().TempDir(), "schema.sql")
			s.NoError(os.WriteFile(schemaFile, []byte(tc.createTableStatement), 0o600))

			statements, err := p.LoadAndSplitQuery([]string{schemaFile})
			s.NoError(err)

			sqlDB, err := sqlx.Open(goSQLDriverName, ":memory:")
			s.NoError(err)
			s.T().Cleanup(func() { _ = sqlDB.Close() })

			db := newDB(sqlplugin.DbKindUnknown, "test", sqlDB, nil, log.NewNoopLogger())
			for _, stmt := range db.RewriteSchemaStatements(statements) {
				s.NoError(db.Exec(stmt))
			}

			const insert = `INSERT INTO test (id, value) VALUES (?, ?)`
			s.NoError(db.Exec(insert, 1, nil))
			s.NoError(db.Exec(insert, 2, tc.validValue))
			s.ErrorContains(db.Exec(insert, 3, tc.overlongValue), "CHECK constraint failed")
		})
	}
}
