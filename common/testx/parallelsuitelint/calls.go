package parallelsuitelint

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/analysis"
)

// packageFunction reports whether fn is a function, not a method.
//
//	parallelsuite.Run(t, s) // true
//	s.Equal(1, 1)           // false
func packageFunction(fn *types.Func) bool {
	return fn.Signature().Recv() == nil
}

// selectedFunction returns the selector and the function of a call written as x.F(...).
// It returns nil values for calls that are not selector calls.
//
//	s.Equal(1, 1)           // selector s.Equal, function (*Suite).Equal
//	parallelsuite.Run(t, s) // selector parallelsuite.Run, function Run
//	f(t)                    // nil, nil: not a selector call
func selectedFunction(pass *analysis.Pass, call *ast.CallExpr) (*ast.SelectorExpr, *types.Func) {
	sel, ok := callTarget(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return nil, nil
	}
	return sel, calledFunction(pass, sel)
}

// calledFunction resolves the function that a call expression invokes, or nil when it
// is not a declared function, for example a function-typed variable.
//
//	Run(t, s)           // identifier
//	parallelsuite.Run(…) // qualified selector
//	Run[*suite](t, s)   // explicit instantiation, resolved through callTarget
func calledFunction(pass *analysis.Pass, expr ast.Expr) *types.Func {
	switch expr := callTarget(expr).(type) {
	case *ast.SelectorExpr:
		fn, ok := pass.TypesInfo.ObjectOf(expr.Sel).(*types.Func)
		if !ok {
			return nil
		}
		return fn
	case *ast.Ident:
		fn, ok := pass.TypesInfo.ObjectOf(expr).(*types.Func)
		if !ok {
			return nil
		}
		return fn
	default:
		return nil
	}
}

// callTarget strips parentheses and type arguments from the function part of a call, so
// that the callee is a plain identifier or selector.
//
//	(Run)[*suite] // becomes Run
//	pkg.F[int, string] // becomes pkg.F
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
