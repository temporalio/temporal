package parallelsuitelint

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"

	"golang.org/x/tools/go/analysis"
)

// Goroutine checks cover three uses of the suite.
//
//   - Start assertion goroutines with s.Go. The code go func() { s.Equal(1, 1) }() is reported.
//   - Wait for a WaitGroup with s.Join. The call wg.Wait() is reported.
//   - Use the callback's context. The call s.Go(func(s *suite) { rpc(ctx) }) is reported
//     when ctx comes from the test body's s.Context().

// plainGoroutine reports suite assertions in plain goroutines that lack a Go callback's suite.
//
//	go func() { s.Equal(1, 1) }()          // reported
//	s.Go(func(s *suite) { s.Equal(1, 1) }) // expected
func (c *suiteScopeChecker) plainGoroutine(stmt *ast.GoStmt) {
	fn, ok := ast.Unparen(stmt.Call.Fun).(*ast.FuncLit)
	if !ok {
		return
	}
	for node := range ast.Preorder(fn.Body) {
		call, ok := node.(*ast.CallExpr)
		if !ok || c.reported[call.Pos()] {
			continue
		}
		sel, _ := selectedFunction(c.pass, call)
		selection := c.pass.TypesInfo.Selections[sel]
		if selection != nil && selection.Kind() == types.MethodVal && suiteMethod(selection) && !c.goSuites[c.root(sel.X)] {
			c.reported[call.Pos()] = true
			c.pass.Reportf(call.Pos(), "use s.Go instead of a plain goroutine: assertions are unsafe off the test goroutine")
		}
	}
}

func (c *suiteScopeChecker) recordSuiteCallbacks(call *ast.CallExpr) {
	sel := suiteAccessor(c.pass, call)
	if sel == nil {
		return
	}
	name := sel.Sel.Name
	switch name {
	case "Await", "AwaitTrue", "Go", "Run", "RunSequential", "Synctest":
		for _, arg := range call.Args {
			callback, ok := ast.Unparen(arg).(*ast.FuncLit)
			if !ok {
				continue
			}
			c.suiteCallbacks[callback] = name
			if name == "Go" {
				for _, field := range callback.Type.Params.List {
					for _, param := range field.Names {
						c.goSuites[c.pass.TypesInfo.Defs[param]] = true
					}
				}
			}
		}
	}
}

// reportWaitGroup reports waits that can use the active suite's Join method.
//
//	wg.Wait()  // reported
//	s.Join(wg) // expected
func (c *suiteScopeChecker) reportWaitGroup(call *ast.CallExpr, method *types.Func, selection *types.Selection, state map[types.Object]bool, suite types.Object) {
	if suite != nil && !state[suite] && !c.reported[call.Pos()] {
		if replacement := c.waitGroupCall(call, method, selection, suite); replacement != "" {
			c.reported[call.Pos()] = true
			c.pass.Reportf(call.Pos(), "use suite Join instead of %s", replacement)
		}
	}
}

// waitGroupCall identifies a Wait or Join call that the suite's Join method can replace.
//
//	await.Join(s.T(), wg) // reported
//	s.Join(wg)           // expected
func (c *suiteScopeChecker) waitGroupCall(call *ast.CallExpr, method *types.Func, selection *types.Selection, suite types.Object) string {
	switch method.Name() {
	case "Wait":
		if selection == nil || selection.Kind() != types.MethodVal || method.Pkg().Path() != "sync" {
			return ""
		}
		receiver := types.Unalias(selection.Recv())
		if ptr, ok := receiver.(*types.Pointer); ok {
			receiver = ptr.Elem()
		}
		if !isNamedType(receiver, "sync", "WaitGroup") {
			return ""
		}
	case "Join":
		if len(call.Args) != 2 || c.writes[suite] != 0 || c.handleOwners[c.root(call.Args[0])] != suite ||
			!isAwaitFunction(method) {
			return ""
		}
	default:
		return ""
	}

	if !visibleAt(suite, call.Pos()) {
		return ""
	}
	if method.Name() == "Wait" {
		return "sync.WaitGroup.Wait"
	}
	return "await.Join"
}

func visibleAt(obj types.Object, pos token.Pos) bool {
	if obj == nil {
		return false
	}
	scope := obj.Parent().Innermost(pos)
	if scope == nil {
		return false
	}
	_, visible := scope.LookupParent(obj.Name(), pos)
	return visible == obj
}

// checkGoroutineContext reports captures of the test body's suite context.
//
//	ctx := s.Context()
//	s.Go(func(s *suite) { rpc(ctx) })         // reported
//	s.Go(func(s *suite) { rpc(s.Context()) }) // expected
func (c *suiteScopeChecker) checkGoroutineContext(id *ast.Ident, stack []ast.Node) {
	if len(c.suiteContexts) == 0 {
		return
	}
	v := c.pass.TypesInfo.Uses[id]
	if !c.suiteContexts[v] || c.writes[v] != 1 || c.addressTaken[v] {
		return
	}
	for _, node := range slices.Backward(stack) {
		callback, ok := node.(*ast.FuncLit)
		if !ok {
			continue
		}
		name, scoped := c.suiteCallbacks[callback]
		if !scoped {
			continue
		}
		if name != "Go" || callback.Pos() <= v.Pos() && v.Pos() < callback.End() {
			return
		}
		diag := analysis.Diagnostic{
			Pos:     id.Pos(),
			End:     id.End(),
			Message: "use the callback's s.Context(): a context captured from the body does not stop when the body returns",
		}
		if visibleAt(suiteBinding(c.pass, callback.Type.Params), id.Pos()) {
			diag.SuggestedFixes = []analysis.SuggestedFix{{
				Message: "Use the callback's s.Context()",
				TextEdits: []analysis.TextEdit{{
					Pos:     id.Pos(),
					End:     id.End(),
					NewText: []byte("s.Context()"),
				}},
			}}
		}
		c.pass.Report(diag)
		return
	}
}
