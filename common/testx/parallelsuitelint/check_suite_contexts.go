package parallelsuitelint

import (
	"go/ast"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// checkSuiteContexts reports context.Background and context.TODO calls in test
// files that declare a suite type or method, or call a suite runner.
//
//	ctx := context.Background() // reported
//	ctx := context.TODO()       // reported
//	ctx := s.Context()          // expected
func checkSuiteContexts(pass *analysis.Pass) {
	for _, file := range pass.Files {
		if !strings.HasSuffix(pass.Fset.PositionFor(file.Pos(), false).Filename, "_test.go") || !fileHasSuiteTest(pass, file) {
			continue
		}
		for node := range ast.Preorder(file) {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				continue
			}
			fn := calledFunction(pass, call.Fun)
			if fn == nil || fn.Pkg() == nil || fn.Pkg().Path() != "context" || !packageFunction(fn) {
				continue
			}
			if fn.Name() == "Background" || fn.Name() == "TODO" {
				pass.Reportf(call.Pos(), "use s.Context() instead of context.%s", fn.Name())
			}
		}
	}
}

func fileHasSuiteTest(pass *analysis.Pass, file *ast.File) bool {
	for node := range ast.Preorder(file) {
		switch node := node.(type) {
		case *ast.FuncDecl:
			if node.Recv != nil && suiteExpression(pass, node.Recv.List[0].Type) {
				return true
			}
		case *ast.TypeSpec:
			if suiteExpression(pass, node.Type) {
				return true
			}
		case *ast.CallExpr:
			if suiteRunner(pass, calledFunction(pass, node.Fun)) {
				return true
			}
		default:
		}
	}
	return false
}
