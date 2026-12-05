package failpointlint

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// failpointPath is matched by path instead of imported: testx modules must not depend on
// go.temporal.io modules.
const failpointPath = "go.temporal.io/testx/failpoint"

// Analyzer is the failpointlint analyzer.
var Analyzer = New()

// New returns an independent analyzer.
func New() *analysis.Analyzer {
	return &analysis.Analyzer{
		Name: "failpointlint",
		Doc:  "check that failpoint calls are guarded by a nil check on the registry",
		URL:  "https://pkg.go.dev/go.temporal.io/testx/failpointlint",
		Run:  run,
	}
}

func run(pass *analysis.Pass) (any, error) {
	if p := pass.Pkg.Path(); p == failpointPath || strings.HasPrefix(p, failpointPath+"/") {
		return nil, nil //nolint:nilnil // Analysis reports diagnostics and has no result value.
	}
	for _, file := range pass.Files {
		if strings.HasSuffix(pass.Fset.File(file.Pos()).Name(), "_test.go") {
			continue
		}
		c := &checker{pass: pass}
		c.walk(file)
	}
	return nil, nil //nolint:nilnil // Analysis reports diagnostics and has no result value.
}

type checker struct {
	pass  *analysis.Pass
	stack []ast.Node
}

func (c *checker) walk(file *ast.File) {
	ast.Inspect(file, func(n ast.Node) bool {
		if n == nil {
			c.stack = c.stack[:len(c.stack)-1]
			return true
		}
		c.stack = append(c.stack, n)
		if call, ok := n.(*ast.CallExpr); ok {
			if reg := c.registryArg(call); reg != nil && !c.guarded(reg) {
				c.report(call, reg)
			}
		}
		return true
	})
}

// report positions the diagnostic at the start of the innermost enclosing statement, so that a
// change confined to the guard on an earlier line of that statement still reports.
func (c *checker) report(call *ast.CallExpr, reg ast.Expr) {
	pos := call.Pos()
	for _, v := range slices.Backward(c.stack) {
		if _, ok := v.(ast.Stmt); ok {
			pos = v.Pos()
			break
		}
	}
	msg := "failpoint call must be guarded by `" + types.ExprString(reg) +
		" != nil`, so its arguments are not built when failpoints are off"
	if !stable(reg) {
		msg = "failpoint registry `" + types.ExprString(reg) + "` cannot be matched to a guard: " +
			"assign it to a local variable and guard that variable"
	}
	c.pass.Report(analysis.Diagnostic{Pos: pos, End: call.End(), Message: msg})
}

// registryArg returns the registry argument if call is Trip, Execute, ExecuteWith, Fail or FailWith
// from the failpoint package, matched by the *failpoint.Registry parameter so key type names do not
// matter.
func (c *checker) registryArg(call *ast.CallExpr) ast.Expr {
	sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return nil
	}
	s := c.pass.TypesInfo.Selections[sel]
	if s == nil || s.Kind() != types.MethodVal {
		return nil
	}
	fn, ok := s.Obj().(*types.Func)
	if !ok || fn.Pkg() == nil || fn.Pkg().Path() != failpointPath || !checkedMethods[fn.Name()] {
		return nil
	}
	params := fn.Type().(*types.Signature).Params()
	for i := range min(params.Len(), len(call.Args)) {
		if isRegistryPointer(params.At(i).Type()) {
			return call.Args[i]
		}
	}
	return nil
}

var checkedMethods = map[string]bool{"Trip": true, "Execute": true, "ExecuteWith": true, "Fail": true, "FailWith": true}

func isRegistryPointer(t types.Type) bool {
	ptr, ok := t.(*types.Pointer)
	if !ok {
		return false
	}
	named, ok := ptr.Elem().(*types.Named)
	return ok && named.Obj().Name() == "Registry" && named.Obj().Pkg() != nil && named.Obj().Pkg().Path() == failpointPath
}

// guarded reports whether some enclosing construct proves reg non-nil at the innermost node on
// the stack, which is the call.
func (c *checker) guarded(reg ast.Expr) bool {
	if !stable(reg) {
		return false
	}
	for k := len(c.stack) - 2; k >= 0; k-- {
		child := c.stack[k+1]
		if end, ok := c.guardAt(c.stack[k], child, reg); ok && !c.reassigned(k, reg, end) {
			return true
		}
		if end, ok := c.earlyExitBefore(c.stack[k], child, reg); ok && !c.reassigned(k, reg, end) {
			return true
		}
	}
	return false
}

// guardAt reports whether n proves reg non-nil within child, and where the guard ends.
func (c *checker) guardAt(n, child ast.Node, reg ast.Expr) (token.Pos, bool) {
	switch n := n.(type) {
	case *ast.BinaryExpr:
		if child != n.Y {
			return 0, false
		}
		if n.Op == token.LAND && c.nonNilIfTrue(n.X, reg) || n.Op == token.LOR && c.nonNilIfFalse(n.X, reg) {
			return n.X.End(), true
		}
	case *ast.IfStmt:
		if child == n.Body && c.nonNilIfTrue(n.Cond, reg) || child == n.Else && c.nonNilIfFalse(n.Cond, reg) {
			return n.Cond.End(), true
		}
	default:
	}
	return 0, false
}

// earlyExitBefore looks, nearest first, for an earlier statement in the list n holds that
// returns, or otherwise leaves the list, unless reg is non-nil. The guard ends with the if body:
// a reachable else may still write reg.
func (c *checker) earlyExitBefore(n, child ast.Node, reg ast.Expr) (token.Pos, bool) {
	list := stmtList(n)
	i := slices.IndexFunc(list, func(s ast.Stmt) bool { return s == child })
	if i < 0 {
		return 0, false
	}
	for _, stmt := range slices.Backward(list[:i]) {
		if ifs, ok := stmt.(*ast.IfStmt); ok && terminates(ifs.Body) && c.nonNilIfFalse(ifs.Cond, reg) {
			return ifs.Body.End(), true
		}
	}
	return 0, false
}

func stmtList(n ast.Node) []ast.Stmt {
	switch n := n.(type) {
	case *ast.BlockStmt:
		return n.List
	case *ast.CaseClause:
		return n.Body
	case *ast.CommClause:
		return n.Body
	default:
		return nil
	}
}

// terminates reports whether control never falls out of the end of body.
func terminates(body *ast.BlockStmt) bool {
	if len(body.List) == 0 {
		return false
	}
	switch last := body.List[len(body.List)-1].(type) {
	case *ast.ReturnStmt:
		return true
	case *ast.BranchStmt:
		return last.Tok == token.BREAK || last.Tok == token.CONTINUE
	case *ast.ExprStmt:
		call, ok := last.X.(*ast.CallExpr)
		if !ok {
			return false
		}
		id, ok := call.Fun.(*ast.Ident)
		return ok && id.Name == "panic"
	default:
		return false
	}
}

// nonNilIfTrue reports whether cond being true implies reg != nil.
func (c *checker) nonNilIfTrue(cond, reg ast.Expr) bool {
	switch e := ast.Unparen(cond).(type) {
	case *ast.BinaryExpr:
		if e.Op == token.LAND {
			return c.nonNilIfTrue(e.X, reg) || c.nonNilIfTrue(e.Y, reg)
		}
		if e.Op == token.LOR {
			return c.nonNilIfTrue(e.X, reg) && c.nonNilIfTrue(e.Y, reg)
		}
		return e.Op == token.NEQ && c.nilCompare(e, reg)
	case *ast.UnaryExpr:
		return e.Op == token.NOT && c.nonNilIfFalse(e.X, reg)
	default:
		return false
	}
}

// nonNilIfFalse reports whether cond being false implies reg != nil.
func (c *checker) nonNilIfFalse(cond, reg ast.Expr) bool {
	switch e := ast.Unparen(cond).(type) {
	case *ast.BinaryExpr:
		if e.Op == token.LOR {
			return c.nonNilIfFalse(e.X, reg) || c.nonNilIfFalse(e.Y, reg)
		}
		if e.Op == token.LAND {
			return c.nonNilIfFalse(e.X, reg) && c.nonNilIfFalse(e.Y, reg)
		}
		return e.Op == token.EQL && c.nilCompare(e, reg)
	case *ast.UnaryExpr:
		return e.Op == token.NOT && c.nonNilIfTrue(e.X, reg)
	default:
		return false
	}
}

// nilCompare reports whether e compares reg with nil, in either operand order.
func (c *checker) nilCompare(e *ast.BinaryExpr, reg ast.Expr) bool {
	return (c.isNil(e.Y) && c.same(e.X, reg)) || (c.isNil(e.X) && c.same(e.Y, reg))
}

func (c *checker) isNil(e ast.Expr) bool {
	id, ok := ast.Unparen(e).(*ast.Ident)
	if !ok {
		return false
	}
	_, ok = c.pass.TypesInfo.ObjectOf(id).(*types.Nil)
	return ok
}

// stable reports whether e is built only from identifiers and field selectors, so that two
// occurrences denote the same value unless one of its parts is assigned.
func stable(e ast.Expr) bool {
	switch e := e.(type) {
	case *ast.Ident:
		return true
	case *ast.ParenExpr:
		return stable(e.X)
	case *ast.SelectorExpr:
		return stable(e.X)
	default:
		return false
	}
}

// same compares two stable expressions by structure and by the objects their identifiers use.
func (c *checker) same(a, b ast.Expr) bool {
	a, b = ast.Unparen(a), ast.Unparen(b)
	switch a := a.(type) {
	case *ast.Ident:
		b, ok := b.(*ast.Ident)
		if !ok || a.Name != b.Name {
			return false
		}
		oa, ob := c.pass.TypesInfo.ObjectOf(a), c.pass.TypesInfo.ObjectOf(b)
		return oa == ob
	case *ast.SelectorExpr:
		b, ok := b.(*ast.SelectorExpr)
		return ok && a.Sel.Name == b.Sel.Name && c.same(a.X, b.X)
	default:
		return false
	}
}

// prefixOrSame reports whether e is reg or a prefix of reg (for a.b.c: a.b.c, a.b and a).
func (c *checker) prefixOrSame(e, reg ast.Expr) bool {
	for {
		reg = ast.Unparen(reg)
		if c.same(e, reg) {
			return true
		}
		sel, ok := reg.(*ast.SelectorExpr)
		if !ok {
			return false
		}
		reg = sel.X
	}
}

// reassigned reports whether reg, or a prefix of it, may change between the guard at stack[k]
// (ending at guardEnd) and the call. Closures may run later and loops repeat, so those widen
// the range that is searched.
func (c *checker) reassigned(k int, reg ast.Expr, guardEnd token.Pos) bool {
	var fn ast.Node
	for _, n := range c.stack[:k+1] {
		if isFunc(n) {
			fn = n
		}
	}
	if fn == nil {
		return false
	}
	end := c.stack[len(c.stack)-1].Pos()
	for _, n := range c.stack[k+1:] {
		if isFunc(n) {
			end = max(end, fn.End())
		}
		if isLoop(n) {
			end = max(end, n.End())
		}
	}
	changed := false
	ast.Inspect(fn, func(n ast.Node) bool {
		if changed || n == nil || n.End() <= guardEnd || n.Pos() >= end {
			return false
		}
		changed = n.Pos() >= guardEnd && c.mutates(n, reg)
		return !changed
	})
	return changed
}

func isFunc(n ast.Node) bool {
	switch n.(type) {
	case *ast.FuncDecl, *ast.FuncLit:
		return true
	default:
		return false
	}
}

func isLoop(n ast.Node) bool {
	switch n.(type) {
	case *ast.ForStmt, *ast.RangeStmt:
		return true
	default:
		return false
	}
}

// mutates reports whether n assigns reg or a prefix of it, or takes the address of one.
func (c *checker) mutates(n ast.Node, reg ast.Expr) bool {
	var targets []ast.Expr
	switch n := n.(type) {
	case *ast.AssignStmt:
		targets = n.Lhs
	case *ast.IncDecStmt:
		targets = []ast.Expr{n.X}
	case *ast.RangeStmt:
		targets = []ast.Expr{n.Key, n.Value}
	case *ast.UnaryExpr:
		if n.Op == token.AND {
			targets = []ast.Expr{n.X}
		}
	default:
	}
	for _, t := range targets {
		if t != nil && c.prefixOrSame(t, reg) {
			return true
		}
	}
	return false
}
