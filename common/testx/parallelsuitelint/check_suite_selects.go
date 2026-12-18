package parallelsuitelint

import (
	"go/ast"

	"golang.org/x/tools/go/analysis"
)

// checkSuiteSelect reports selects in suite-owned scopes that can wait forever.
// Use s.Done() to exit when the suite's context ends.
// A default or a receive from a Done method or time.Time channel provides an exit.
//
//	select { // reported
//	case <-ch:
//	}
//	select {
//	case <-ch:
//	case <-s.Done(): // provides an exit
//	}
func checkSuiteSelect(pass *analysis.Pass, stmt *ast.SelectStmt, stack []ast.Node) {
	if _, owned := suiteChannelScope(pass, stack); !owned {
		return
	}

	for _, node := range stmt.Body.List {
		clause, ok := node.(*ast.CommClause)
		if !ok {
			continue
		}
		if clause.Comm == nil {
			return
		}
		if receive, ok := selectCaseOperation(clause.Comm).(*ast.UnaryExpr); ok && receiveIsExit(pass, receive) {
			return
		}
	}
	pass.ReportRangef(stmt, "select can block forever; add a case for <-s.Done() or a default")
}
