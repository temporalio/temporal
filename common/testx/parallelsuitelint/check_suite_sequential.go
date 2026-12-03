package parallelsuitelint

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/analysis"
)

// checkSuiteSequential requires a suite method that changes process-wide test state to run
// sequentially. Go forbids t.Setenv and t.Chdir in a parallel test or under a parallel
// ancestor, and every suite method runs in parallel unless it declares parallelsuite.Sequential.
//
//	func (s *suite) TestA(parallelsuite.Sequential) { s.T().Setenv("K", "V") } // expected
//	func (s *suite) TestB()                         { s.T().Setenv("K", "V") } // reported
//
// Subtests count with their method, because a parallel method is a parallel ancestor:
//
//	func (s *suite) TestC() { s.RunSequential("x", func(s *suite) { s.T().Chdir(".") }) } // reported
func checkSuiteSequential(pass *analysis.Pass) {
	for _, file := range pass.Files {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv == nil || fn.Body == nil || len(fn.Recv.List) == 0 ||
				!suiteExpression(pass, fn.Recv.List[0].Type) || declaresSequential(pass, fn) {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				callee := calledFunction(pass, call.Fun)
				if callee == nil || callee.Pkg() == nil || callee.Pkg().Path() != "testing" ||
					(callee.Name() != "Setenv" && callee.Name() != "Chdir") {
					return true
				}
				pass.Reportf(call.Pos(), "%s needs the suite method to declare parallelsuite.Sequential as its first parameter", callee.Name())
				return true
			})
		}
	}
}

// declaresSequential reports whether fn has a parameter of type parallelsuite.Sequential.
func declaresSequential(pass *analysis.Pass, fn *ast.FuncDecl) bool {
	for _, field := range fn.Type.Params.List {
		named, ok := types.Unalias(pass.TypesInfo.TypeOf(field.Type)).(*types.Named)
		if ok && named.Obj().Pkg() != nil && named.Obj().Pkg().Path() == suitePath && named.Obj().Name() == "Sequential" {
			return true
		}
	}
	return false
}
