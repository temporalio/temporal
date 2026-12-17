package failpointlint

import (
	"go/ast"
	"go/token"
	"go/types"
)

const testOnlyFailpointPath = failpointPath + "/testonlyfailpoint"

// testOnlyPaths are the packages whose Get and Call compile to nothing without the test_dep build
// tag. The server's testhooks package forwards to the first.
var testOnlyPaths = map[string]bool{
	testOnlyFailpointPath:                            true,
	"go.temporal.io/server/common/testing/testhooks": true,
}

var testOnlyFuncs = map[string]bool{"Get": true, "Call": true}

var testOnlyMethods = map[string]bool{
	"Fail": true, "FailWith": true, "FailCtx": true,
	"Execute": true, "ExecuteWith": true, "ExecuteCtx": true,
	"Trip": true, "TripCtx": true,
}

// checkTestOnlyArgs reports an argument of a test-only failpoint call that does work. Without
// test_dep the call is empty and the compiler removes it, but only an argument that is a plain
// expression goes with it. A call in `if Enabled { ... }` is exempt, because the block goes.
func (c *checker) checkTestOnlyArgs(call *ast.CallExpr) {
	fn := c.calledFunc(call)
	if fn == nil || fn.Pkg() == nil || !testOnlyPaths[fn.Pkg().Path()] {
		return
	}
	checked := testOnlyFuncs[fn.Name()]
	if fn.Type().(*types.Signature).Recv() != nil {
		checked = fn.Pkg().Path() == testOnlyFailpointPath && testOnlyMethods[fn.Name()]
	}
	if !checked || c.inEnabledGuard() {
		return
	}
	for _, arg := range call.Args {
		if !c.plain(arg) {
			c.pass.ReportRangef(arg, "argument of %s runs even when test hooks are off. "+
				"Use an identifier, a field, a getter or a constant, so the call compiles away without test_dep", fn.Name())
		}
	}
}

func (c *checker) calledFunc(call *ast.CallExpr) *types.Func {
	var obj types.Object
	switch f := callTarget(call.Fun).(type) {
	case *ast.Ident:
		obj = c.pass.TypesInfo.Uses[f]
	case *ast.SelectorExpr:
		obj = c.pass.TypesInfo.Uses[f.Sel]
	default:
	}
	fn, ok := obj.(*types.Func)
	if !ok {
		return nil
	}
	return fn
}

func callTarget(expr ast.Expr) ast.Expr {
	switch expr := ast.Unparen(expr).(type) {
	case *ast.IndexExpr:
		return callTarget(expr.X)
	case *ast.IndexListExpr:
		return callTarget(expr.X)
	default:
		return expr
	}
}

// plain reports whether evaluating e does no work that the compiler could not remove: a constant,
// a variable, a field, a getter (a method of a concrete type without arguments, which inlines to a
// field load), a conversion of one of these, or the address or negation of one.
func (c *checker) plain(e ast.Expr) bool {
	if tv, ok := c.pass.TypesInfo.Types[e]; ok && tv.Value != nil {
		return true
	}
	switch e := ast.Unparen(e).(type) {
	case *ast.Ident, *ast.BasicLit:
		return true
	case *ast.SelectorExpr:
		if sel := c.pass.TypesInfo.Selections[e]; sel != nil && sel.Kind() != types.FieldVal {
			return false
		}
		return c.plain(e.X)
	case *ast.StarExpr:
		return c.plain(e.X)
	case *ast.UnaryExpr:
		return e.Op != token.ARROW && c.plain(e.X)
	case *ast.CallExpr:
		if tv, ok := c.pass.TypesInfo.Types[e.Fun]; ok && tv.IsType() {
			return len(e.Args) == 1 && c.plain(e.Args[0])
		}
		return c.getter(e)
	default:
		return false
	}
}

// getter reports whether call is a method call on a plain receiver of a concrete type, without
// arguments. An interface method is a dynamic call that does not inline.
func (c *checker) getter(call *ast.CallExpr) bool {
	sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok || len(call.Args) != 0 {
		return false
	}
	s := c.pass.TypesInfo.Selections[sel]
	if s == nil || s.Kind() != types.MethodVal || types.IsInterface(s.Recv()) {
		return false
	}
	return c.plain(sel.X)
}

// inEnabledGuard reports whether the call, the innermost node on the stack, is in the body of an
// if statement whose condition includes the Enabled constant of a test-only package. The compiler
// removes such a block without test_dep, so its arguments may do work.
func (c *checker) inEnabledGuard() bool {
	for k := len(c.stack) - 2; k >= 0; k-- {
		ifs, ok := c.stack[k].(*ast.IfStmt)
		if ok && c.stack[k+1] == ast.Node(ifs.Body) && c.enabledCond(ifs.Cond) {
			return true
		}
	}
	return false
}

func (c *checker) enabledCond(cond ast.Expr) bool {
	switch e := ast.Unparen(cond).(type) {
	case *ast.BinaryExpr:
		return e.Op == token.LAND && (c.enabledCond(e.X) || c.enabledCond(e.Y))
	case *ast.SelectorExpr:
		k, ok := c.pass.TypesInfo.Uses[e.Sel].(*types.Const)
		return ok && k.Name() == "Enabled" && k.Pkg() != nil && testOnlyPaths[k.Pkg().Path()]
	default:
		return false
	}
}
