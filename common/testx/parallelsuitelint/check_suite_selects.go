package parallelsuitelint

import (
	"go/ast"
	"go/token"

	"golang.org/x/tools/go/analysis"
)

// checkSuiteSelect reports selects in suite-owned scopes that can wait forever.
// Use s.Done() to exit when the suite's context ends.
// A default or a receive from a Done method or time.Time channel provides an exit.
// Empty selects are ignored.
//
//	select { // reported
//	case <-ch:
//	}
//	select {
//	case <-ch:
//	case <-s.Done(): // provides an exit
//	}
//
// A select with one bare send or receive and two empty bodies uses a try helper.
//
//	select { // reported: use s.TrySnd(ch, value)
//	case ch <- value:
//	default:
//	}
func checkSuiteSelect(pass *analysis.Pass, file *ast.File, stmt *ast.SelectStmt, stack []ast.Node) {
	if len(stmt.Body.List) == 0 {
		return
	}
	binding, owned := suiteChannelScope(pass, stack)
	if !owned {
		return
	}

	var fallback, communication *ast.CommClause
	var hasExit bool
	for _, node := range stmt.Body.List {
		clause := node.(*ast.CommClause)
		if clause.Comm == nil {
			fallback = clause
			continue
		}
		communication = clause
		if receive, ok := selectCaseOperation(clause.Comm).(*ast.UnaryExpr); ok && receiveIsExit(pass, receive) {
			hasExit = true
		}
	}
	if fallback == nil {
		if !hasExit {
			pass.ReportRangef(stmt, "select can block forever; add a case for <-s.Done() or a default")
		}
		return
	}
	if len(stmt.Body.List) != 2 || len(fallback.Body) != 0 || len(communication.Body) != 0 {
		return
	}
	if _, assigned := communication.Comm.(*ast.AssignStmt); assigned {
		return
	}

	var channel, value ast.Expr
	var arrow token.Pos
	var method, message string
	switch op := selectCaseOperation(communication.Comm).(type) {
	case *ast.SendStmt:
		channel, value, arrow = op.Chan, op.Value, op.Arrow
		method = "TrySnd"
		message = "use s.TrySnd(ch, v) instead of a select with default"
	case *ast.UnaryExpr:
		channel, arrow = op.X, op.OpPos
		method = "TryRcv"
		message = "use s.TryRcv(ch) instead of a select with default"
	}

	diagnostic := analysis.Diagnostic{Pos: stmt.Pos(), End: stmt.End(), Message: message}
	scope := channelFixScope(pass, file, binding, stmt.Pos())
	if scope != nil && suiteChannelCallCompiles(pass, scope, stmt.Pos(), method, channel, value) {
		diagnostic.SuggestedFixes = []analysis.SuggestedFix{{
			Message:   "Use s." + method,
			TextEdits: trySelectEdits(stmt, method, channel, value, arrow),
		}}
	}
	pass.Report(diagnostic)
}

// trySelectEdits keeps the operands in place so fixes inside them can also apply.
func trySelectEdits(stmt *ast.SelectStmt, method string, channel, value ast.Expr, arrow token.Pos) []analysis.TextEdit {
	start, end := arrow+2, channel.End()
	var edits []analysis.TextEdit
	if value != nil {
		start, end = channel.Pos(), value.End()
		edits = append(edits, analysis.TextEdit{Pos: arrow, End: arrow + 2, NewText: []byte(",")})
	}
	return append(edits,
		analysis.TextEdit{Pos: stmt.Pos(), End: start, NewText: []byte("s." + method + "(")},
		analysis.TextEdit{Pos: end, End: stmt.End(), NewText: []byte(")")},
	)
}
