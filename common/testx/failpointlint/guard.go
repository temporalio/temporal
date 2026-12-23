package failpointlint

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"

	"golang.org/x/tools/go/analysis"
)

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
	if lazyMethods[c.calledFunc(call).Name()] {
		msg = "failpoint call must be guarded by `" + types.ExprString(reg) + " != nil`, or its arguments " +
			"must be plain expressions or function literals, so they cost nothing when failpoints are off"
	}
	if !stable(reg) {
		msg = "failpoint registry `" + types.ExprString(reg) + "` cannot be matched to a guard: " +
			"assign it to a local variable and guard that variable"
	}
	c.pass.Report(analysis.Diagnostic{Pos: pos, End: call.End(), Message: msg})
}

// registryArg returns the registry argument of a checked core failpoint method, matched by the
// *failpoint.Registry parameter so key type names do not matter. The facade uses the Enabled guard.
func (c *checker) registryArg(call *ast.CallExpr) ast.Expr {
	sel, ok := callTarget(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return nil
	}
	s := c.pass.TypesInfo.Selections[sel]
	if s == nil {
		return nil
	}
	fn, ok := s.Obj().(*types.Func)
	if !ok || fn.Pkg() == nil || fn.Pkg().Path() != failpointPath || !checkedMethods[fn.Name()] {
		return nil
	}
	params := s.Type().(*types.Signature).Params()
	for i := range min(params.Len(), len(call.Args)) {
		if isRegistryPointer(params.At(i).Type()) {
			return call.Args[i]
		}
	}
	return nil
}

var checkedMethods = map[string]bool{
	"Trip": true, "Fail": true, "FailWith": true,
	"Execute": true, "ExecuteWith": true,
	"Wrap": true, "Do": true,
}

// lazyMethods run only the wrapped call for a nil registry. They need no guard if every argument
// is cheap.
var lazyMethods = map[string]bool{"Wrap": true, "Do": true}

// cheapArgs reports whether the arguments of call cost nothing to build: plain expressions, and
// function literals, whose closure the compiler keeps on the stack when it does not escape.
func (c *checker) cheapArgs(call *ast.CallExpr) bool {
	for _, arg := range call.Args {
		if _, ok := ast.Unparen(arg).(*ast.FuncLit); !ok && !c.plain(arg) {
			return false
		}
	}
	return true
}

func isRegistryPointer(t types.Type) bool {
	ptr, ok := t.(*types.Pointer)
	if !ok {
		return false
	}
	named, ok := types.Unalias(ptr.Elem()).(*types.Named)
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
		if end := c.guardAt(c.stack[k], child, reg); end.IsValid() && !c.reassigned(k, reg, end) {
			return true
		}
		if end := c.earlyExitBefore(c.stack[k], child, reg); end.IsValid() && !c.reassigned(k, reg, end) {
			return true
		}
	}
	return false
}

// guardAt reports whether n proves reg non-nil within child, and where the guard ends.
func (c *checker) guardAt(n, child ast.Node, reg ast.Expr) token.Pos {
	switch n := n.(type) {
	case *ast.BinaryExpr:
		if child == n.Y && (n.Op == token.LAND || n.Op == token.LOR) {
			return c.nonNilGuardEnd(n.X, reg, n.Op == token.LAND)
		}
	case *ast.IfStmt:
		if child == n.Body || child == n.Else {
			return c.nonNilGuardEnd(n.Cond, reg, child == n.Body)
		}
	default:
	}
	return token.NoPos
}

// earlyExitBefore looks, nearest first, for an earlier statement in the list n holds that
// returns, or otherwise leaves the list, unless reg is non-nil. The guard ends with the if body:
// a reachable else may still write reg.
func (c *checker) earlyExitBefore(n, child ast.Node, reg ast.Expr) token.Pos {
	list := stmtList(n)
	i := slices.IndexFunc(list, func(s ast.Stmt) bool { return s == child })
	if i < 0 {
		return token.NoPos
	}
	for _, stmt := range slices.Backward(list[:i]) {
		ifs, ok := stmt.(*ast.IfStmt)
		if !ok || !c.terminates(ifs.Body) {
			continue
		}
		if end := c.nonNilGuardEnd(ifs.Cond, reg, false); end.IsValid() && !c.mayMutate(ifs.Cond, reg, end, ifs.Cond.End()) {
			return ifs.Body.End()
		}
	}
	return token.NoPos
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
func (c *checker) terminates(body *ast.BlockStmt) bool {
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
		id, ok := ast.Unparen(call.Fun).(*ast.Ident)
		return ok && c.pass.TypesInfo.Uses[id] == types.Universe.Lookup("panic")
	default:
		return false
	}
}

// nonNilGuardEnd returns where cond proves reg non-nil for the given result, or NoPos if it
// cannot prove it. The caller checks for mutations from that position onward.
func (c *checker) nonNilGuardEnd(cond, reg ast.Expr, result bool) token.Pos {
	switch e := ast.Unparen(cond).(type) {
	case *ast.BinaryExpr:
		switch e.Op {
		case token.LAND, token.LOR:
			if (e.Op == token.LAND) == result {
				// Both operands must be evaluated. Prefer the later proof if it exists.
				if end := c.nonNilGuardEnd(e.Y, reg, result); end.IsValid() {
					return end
				}
				return c.nonNilGuardEnd(e.X, reg, result)
			}
			// Either operand can determine the result. Both must prove non-nil, and
			// the scan starts at the earlier proof to cover both paths.
			if end := c.nonNilGuardEnd(e.X, reg, result); end.IsValid() && c.nonNilGuardEnd(e.Y, reg, result).IsValid() {
				return end
			}
		case token.EQL, token.NEQ:
			if (e.Op == token.NEQ) == result && c.nilCompare(e, reg) {
				return e.End()
			}
		default:
		}
	case *ast.UnaryExpr:
		if e.Op == token.NOT {
			return c.nonNilGuardEnd(e.X, reg, !result)
		}
	default:
	}
	return token.NoPos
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
	return c.mayMutate(fn, reg, guardEnd, end)
}

func (c *checker) mayMutate(root ast.Node, reg ast.Expr, start, end token.Pos) bool {
	changed := false
	ast.Inspect(root, func(n ast.Node) bool {
		if changed || n == nil || n.End() <= start || n.Pos() >= end {
			return false
		}
		changed = n.Pos() >= start && c.mutates(n, reg)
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
