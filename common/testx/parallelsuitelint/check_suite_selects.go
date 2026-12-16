package parallelsuitelint

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"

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
//
// A select with one bare send or receive and two empty bodies uses a try helper.
//
//	select { // reported: use s.TrySnd(ch, value)
//	case ch <- value:
//	default:
//	}
func checkSuiteSelect(pass *analysis.Pass, file *ast.File, stmt *ast.SelectStmt, stack []ast.Node, sealedCases map[*ast.CommClause]bool) {
	binding, owned := suiteChannelScope(pass, stack)
	if !owned {
		return
	}

	var fallback, communication *ast.CommClause
	var hasExit bool
	for _, node := range stmt.Body.List {
		clause, ok := node.(*ast.CommClause)
		if !ok {
			continue
		}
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
	if len(stmt.Body.List) != 2 || communication == nil || len(fallback.Body) != 0 || len(communication.Body) != 0 {
		return
	}

	operation, ok := trySelectOperation(stmt, communication.Comm)
	if !ok {
		return
	}
	diagnostic := analysis.Diagnostic{Pos: stmt.Pos(), End: stmt.End(), Message: operation.message}
	if !sealedCases[communication] {
		if fix, ok := trySelectFix(pass, file, binding, operation); ok {
			diagnostic.SuggestedFixes = []analysis.SuggestedFix{fix}
		}
	}
	pass.Report(diagnostic)
}

func trySelectOperation(stmt *ast.SelectStmt, comm ast.Stmt) (suiteChannelOperation, bool) {
	switch op := comm.(type) {
	case *ast.SendStmt:
		return suiteChannelOperation{
			node:    stmt,
			channel: op.Chan,
			value:   op.Value,
			arrow:   op.Arrow,
			method:  "TrySnd",
			message: "use s.TrySnd(ch, v) instead of a select with default",
		}, true
	case *ast.ExprStmt:
		receive, ok := ast.Unparen(op.X).(*ast.UnaryExpr)
		if !ok || receive.Op != token.ARROW {
			return suiteChannelOperation{}, false
		}
		return suiteChannelOperation{
			node:    stmt,
			channel: receive.X,
			arrow:   receive.OpPos,
			method:  "TryRcv",
			message: "use s.TryRcv(ch) instead of a select with default",
		}, true
	default:
		return suiteChannelOperation{}, false
	}
}

func trySelectFix(pass *analysis.Pass, file *ast.File, binding types.Object, op suiteChannelOperation) (analysis.SuggestedFix, bool) {
	pos := op.node.Pos()
	scope := channelFixScope(pass, file, binding, pos)
	// Keep the select's operand evaluation order when the send value can have side effects.
	if scope == nil || (op.value != nil && containsCallOrReceive(op.value)) {
		return analysis.SuggestedFix{}, false
	}

	callee := op.method
	if !suiteChannelCallCompiles(pass, scope, pos, op.method, op.channel, op.value, nil) {
		channel, ok := pass.TypesInfo.TypeOf(op.channel).Underlying().(*types.Chan)
		if op.value == nil || !ok {
			return analysis.SuggestedFix{}, false
		}
		typeText := types.TypeString(channel.Elem(), func(pkg *types.Package) string {
			return trySelectPackageName(pass, file, pkg)
		})
		typeArg, err := parser.ParseExpr(typeText)
		if err != nil || !suiteChannelCallCompiles(pass, scope, pos, op.method, op.channel, op.value, typeArg) {
			return analysis.SuggestedFix{}, false
		}
		callee += "[" + typeText + "]"
	}

	edits := trySelectEdits(op, callee)
	if editsDeleteComments(file, edits) {
		return analysis.SuggestedFix{}, false
	}
	return analysis.SuggestedFix{Message: "Use s." + op.method, TextEdits: edits}, true
}

// trySelectPackageName qualifies channel element types as they are written in the file.
func trySelectPackageName(pass *analysis.Pass, file *ast.File, pkg *types.Package) string {
	if pkg == pass.Pkg {
		return ""
	}
	for _, spec := range file.Imports {
		if name := pass.TypesInfo.PkgNameOf(spec); name != nil && name.Imported() == pkg {
			if name.Name() == "." {
				return ""
			}
			return name.Name()
		}
	}
	return pkg.Name()
}

func containsCallOrReceive(expr ast.Expr) bool {
	for node := range ast.Preorder(expr) {
		switch node := node.(type) {
		case *ast.CallExpr:
			return true
		case *ast.UnaryExpr:
			if node.Op == token.ARROW {
				return true
			}
		default:
		}
	}
	return false
}

func editsDeleteComments(file *ast.File, edits []analysis.TextEdit) bool {
	for _, group := range file.Comments {
		for _, comment := range group.List {
			for _, edit := range edits {
				if edit.Pos <= comment.Pos() && comment.Pos() < edit.End {
					return true
				}
			}
		}
	}
	return false
}

// trySelectEdits keeps the operands in place so fixes inside them can also apply.
func trySelectEdits(op suiteChannelOperation, callee string) []analysis.TextEdit {
	start, end := op.arrow+2, op.channel.End()
	var edits []analysis.TextEdit
	if op.value != nil {
		start, end = op.channel.Pos(), op.value.End()
		edits = append(edits, analysis.TextEdit{Pos: op.arrow, End: op.arrow + 2, NewText: []byte(",")})
	}
	return append(edits,
		analysis.TextEdit{Pos: op.node.Pos(), End: start, NewText: []byte("s." + callee + "(")},
		analysis.TextEdit{Pos: end, End: op.node.End(), NewText: []byte(")")},
	)
}
