package parallelsuitelint

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/analysis"
)

// suiteRunnerFact marks a function that forwards its first two parameters to a suite
// runner. Facts cross package boundaries, so a wrapper in one package is recognized
// when a test in another package calls it.
type suiteRunnerFact struct{}

func (*suiteRunnerFact) AFact() {}

// suiteRunner reports whether fn runs a suite: parallelsuite.Run, RunLegacySequential,
// or a wrapper recorded by recordSuiteRunners, in this or an imported package.
func suiteRunner(pass *analysis.Pass, fn *types.Func) bool {
	if fn == nil || fn.Pkg() == nil || !packageFunction(fn) {
		return false
	}
	if fn.Pkg().Path() == suitePath && (fn.Name() == "Run" || fn.Name() == "RunLegacySequential") {
		return true
	}
	return pass.ImportObjectFact(fn.Origin(), new(suiteRunnerFact))
}

// recordSuiteRunners propagates verified forwarding wrappers across package boundaries.
// It repeats until no new wrapper appears, so a wrapper of a wrapper is found too.
//
//	func Run[T parallelsuite.TestingSuite](t *testing.T, s T, args ...any) {
//		t.Helper()
//		parallelsuite.Run(t, s, args...) // makes Run a suite runner
//	}
func recordSuiteRunners(pass *analysis.Pass) {
	var candidates []*ast.FuncDecl
	for _, file := range pass.Files {
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && fn.Body != nil {
				candidates = append(candidates, fn)
			}
		}
	}
	for changed := true; changed; {
		changed = false
		for _, decl := range candidates {
			fn, ok := pass.TypesInfo.Defs[decl.Name].(*types.Func)
			if !ok || suiteRunner(pass, fn) || !forwardsSuiteRunner(pass, fn, decl.Body) {
				continue
			}
			pass.ExportObjectFact(fn.Origin(), new(suiteRunnerFact))
			changed = true
		}
	}
}

// forwardsSuiteRunner reports whether body is exactly an optional t.Helper() followed
// by a call to a suite runner that passes fn's first two parameters, in order. Any
// other logic disqualifies the function, because it might not run the suite.
//
//	func Run(t *testing.T, s S)  { t.Helper(); parallelsuite.Run(t, s) } // true
//	func Run(t *testing.T, s S)  { parallelsuite.Run(t, s) }             // true
//	func Run(t *testing.T, s S)  { setup(); parallelsuite.Run(t, s) }    // false
//	func Run(t *testing.T, s S)  { parallelsuite.Run(t, other) }         // false
func forwardsSuiteRunner(pass *analysis.Pass, fn *types.Func, body *ast.BlockStmt) bool {
	params := fn.Type().(*types.Signature).Params()
	if params.Len() < 2 || len(body.List) == 0 || len(body.List) > 2 {
		return false
	}
	if len(body.List) == 2 {
		statement, ok := body.List[0].(*ast.ExprStmt)
		if !ok {
			return false
		}
		call, ok := statement.X.(*ast.CallExpr)
		if !ok || len(call.Args) != 0 {
			return false
		}
		sel, helper := selectedFunction(pass, call)
		if helper == nil || helper.Pkg() == nil || helper.Pkg().Path() != "testing" || helper.Name() != "Helper" || !parameterArgument(pass, sel.X, params.At(0)) {
			return false
		}
	}
	statement, ok := body.List[len(body.List)-1].(*ast.ExprStmt)
	if !ok {
		return false
	}
	call, ok := statement.X.(*ast.CallExpr)
	return ok && len(call.Args) >= 2 && suiteRunner(pass, calledFunction(pass, call.Fun)) &&
		parameterArgument(pass, call.Args[0], params.At(0)) && parameterArgument(pass, call.Args[1], params.At(1))
}

// parameterArgument reports whether argument is exactly the parameter, ignoring parentheses.
func parameterArgument(pass *analysis.Pass, argument ast.Expr, parameter types.Object) bool {
	id, ok := ast.Unparen(argument).(*ast.Ident)
	return ok && pass.TypesInfo.ObjectOf(id) == parameter
}
