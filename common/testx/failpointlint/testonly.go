package failpointlint

import (
	"go/ast"
	"go/token"
	"go/types"
)

const (
	testOnlyFailpointPath = failpointPath + "/testonlyfailpoint"
	legacyTestHooksPath   = "go.temporal.io/server/common/testing/testhooks"
)

// testOnlyPaths are the packages with calls that compile to nothing without the test_dep build
// tag. This includes the server's legacy testhooks package.
var testOnlyPaths = map[string]bool{
	testOnlyFailpointPath: true,
	legacyTestHooksPath:   true,
}

var legacyTestOnlyFuncs = map[string]bool{"Get": true, "CallLegacy": true}

var testOnlyFuncs = map[string]bool{"Call": true, "CallLegacy": true}

var testOnlyMethods = map[string]bool{
	"Fail": true, "FailWith": true,
	"Execute": true, "ExecuteWith": true,
	"Trip": true,
}

// checkTestOnlyArgs reports a receiver or argument of a test-only failpoint call that does work.
// Without test_dep, the compiler removes checked calls along with plain expressions.
// An Enabled guard also prevents evaluation of the receiver and arguments.
func (c *checker) checkTestOnlyArgs(call *ast.CallExpr) {
	fn := c.calledFunc(call)
	if fn == nil || fn.Pkg() == nil || !testOnlyPaths[fn.Pkg().Path()] {
		return
	}
	path := fn.Pkg().Path()
	checked := path == testOnlyFailpointPath && testOnlyFuncs[fn.Name()] ||
		path == legacyTestHooksPath && legacyTestOnlyFuncs[fn.Name()]
	if fn.Type().(*types.Signature).Recv() != nil {
		checked = path == testOnlyFailpointPath && testOnlyMethods[fn.Name()]
	}
	if !checked || c.inEnabledGuard() {
		return
	}
	var selection *types.Selection
	if sel, ok := callTarget(call.Fun).(*ast.SelectorExpr); ok {
		selection = c.pass.TypesInfo.Selections[sel]
		if selection != nil && selection.Kind() == types.MethodVal && (selection.Indirect() || !c.plain(sel.X)) {
			c.pass.ReportRangef(sel.X, "receiver of %s runs even without the test_dep build tag. Guard the call with Enabled", fn.Name())
		}
	}
	for i, arg := range call.Args {
		indirectReceiver := i == 0 && selection != nil && selection.Kind() == types.MethodExpr && selection.Indirect()
		if !indirectReceiver && c.plain(arg) {
			continue
		}
		if argCall, ok := ast.Unparen(arg).(*ast.CallExpr); ok {
			// context.Background returns a constant empty context.
			if fn := c.calledFunc(argCall); fn != nil && fn.Pkg() != nil && fn.Pkg().Path() == "context" && fn.Name() == "Background" {
				continue
			}
		}
		c.pass.ReportRangef(arg, "argument of %s runs even without the test_dep build tag. "+
			"Use a plain expression or guard the call with Enabled", fn.Name())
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
// a variable, a field read without pointer indirection, a scope value constructed from plain
// expressions, a conversion without a length check, or the address or negation of a plain expression.
func (c *checker) plain(e ast.Expr) bool {
	if tv, ok := c.pass.TypesInfo.Types[e]; ok && tv.Value != nil {
		return true
	}
	switch e := ast.Unparen(e).(type) {
	case *ast.Ident, *ast.BasicLit:
		return true
	case *ast.SelectorExpr:
		if sel := c.pass.TypesInfo.Selections[e]; sel != nil && (sel.Kind() != types.FieldVal || sel.Indirect()) {
			return false
		}
		return c.plain(e.X)
	case *ast.UnaryExpr:
		return e.Op != token.ARROW && c.plain(e.X)
	case *ast.CallExpr:
		if tv, ok := c.pass.TypesInfo.Types[e.Fun]; ok && tv.IsType() {
			return len(e.Args) == 1 && c.plain(e.Args[0]) &&
				!conversionChecksLength(c.pass.TypesInfo.TypeOf(e.Args[0]), tv.Type)
		}
		return c.plainScopeValue(e)
	default:
		return false
	}
}

// conversionChecksLength reports whether a slice may be converted to a nonempty array or
// a pointer to one.
func conversionChecksLength(src, dst types.Type) bool {
	return mayHaveUnderlyingType(src, func(t types.Type) bool {
		_, ok := t.(*types.Slice)
		return ok
	}) && mayHaveUnderlyingType(dst, func(t types.Type) bool {
		if ptr, ok := t.(*types.Pointer); ok {
			t = ptr.Elem().Underlying()
		}
		arr, ok := t.(*types.Array)
		return ok && arr.Len() > 0
	})
}

// mayHaveUnderlyingType checks concrete types directly and uses the constraint for type parameters.
func mayHaveUnderlyingType(t types.Type, matches func(types.Type) bool) bool {
	if p, ok := types.Unalias(t).(*types.TypeParam); ok {
		return constraintAllowsUnderlyingType(p.Constraint(), matches)
	}
	return matches(t.Underlying())
}

func constraintAllowsUnderlyingType(t types.Type, matches func(types.Type) bool) bool {
	switch u := t.Underlying().(type) {
	case *types.Interface:
		// Every embedded constraint must allow the type.
		for embedded := range u.EmbeddedTypes() {
			if !constraintAllowsUnderlyingType(embedded, matches) {
				return false
			}
		}
		return true
	case *types.Union:
		for term := range u.Terms() {
			if constraintAllowsUnderlyingType(term.Type(), matches) {
				return true
			}
		}
		return false
	default:
		return matches(u)
	}
}

// plainScopeValue recognizes Dimension.Is, which only constructs a ScopeValue from its receiver and argument.
func (c *checker) plainScopeValue(call *ast.CallExpr) bool {
	sel, ok := callTarget(call.Fun).(*ast.SelectorExpr)
	if !ok || len(call.Args) != 1 || sel.Sel.Name != "Is" {
		return false
	}
	s := c.pass.TypesInfo.Selections[sel]
	if s == nil || s.Kind() != types.MethodVal || s.Indirect() {
		return false
	}
	recv, ok := types.Unalias(s.Obj().Type().(*types.Signature).Recv().Type()).(*types.Named)
	return ok && recv.Obj().Name() == "Dimension" && recv.Obj().Pkg() != nil &&
		recv.Obj().Pkg().Path() == failpointPath && c.plain(sel.X) && c.plain(call.Args[0])
}

// inEnabledGuard reports whether evaluating the call requires the Enabled constant of a test-only
// package to be true. Without test_dep, the compiler removes the guarded code.
func (c *checker) inEnabledGuard() bool {
	for k := len(c.stack) - 2; k >= 0; k-- {
		child := c.stack[k+1]
		switch n := c.stack[k].(type) {
		case *ast.IfStmt:
			if child == n.Body && c.enabledCond(n.Cond) {
				return true
			}
		case *ast.BinaryExpr:
			if child == n.Y && n.Op == token.LAND && c.enabledCond(n.X) {
				return true
			}
		default:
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
