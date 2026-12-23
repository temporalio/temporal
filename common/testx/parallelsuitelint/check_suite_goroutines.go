package parallelsuitelint

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"

	"golang.org/x/tools/go/analysis"
)

// checkGoroutines checks how goroutines use the suite.
//
//   - Start assertion goroutines with s.Go. The code go func() { s.Equal(1, 1) }() is reported.
//   - Wait for a WaitGroup with s.Join. The call wg.Wait() is reported.
//   - Use the callback's context. The call s.Go(func(s *suite) { rpc(ctx) }) is reported
//     when ctx comes from the test body's s.Context().
//   - Start subtests and synctest bubbles in the test body, and goroutines outside Await attempts.
func (c *suiteScopeChecker) checkGoroutines() {
	var captures []goroutineContextCapture
	for _, file := range c.pass.Files {
		ast.PreorderStack(file, nil, func(node ast.Node, stack []ast.Node) bool {
			switch node := node.(type) {
			case *ast.GoStmt:
				c.plainGoroutine(node)
			case *ast.CallExpr:
				c.checkCallbackCall(node)
			case *ast.Ident:
				if capture, ok := c.captureGoroutineContext(node, stack); ok {
					captures = append(captures, capture)
				}
			default:
			}
			return true
		})
	}
	c.reportGoroutineContexts(captures)
}

// plainGoroutine reports suite assertions in plain goroutines that lack a Go callback's suite.
//
//	go s.Equal(1, 1)                     // reported
//	go func() { s.Equal(1, 1) }()          // reported
//	s.Go(func(s *suite) { s.Equal(1, 1) }) // expected
func (c *suiteScopeChecker) plainGoroutine(stmt *ast.GoStmt) {
	fn, ok := ast.Unparen(stmt.Call.Fun).(*ast.FuncLit)
	if !ok {
		c.reportPlainGoroutineCall(stmt.Call)
		return
	}
	for node := range ast.Preorder(fn.Body) {
		if call, ok := node.(*ast.CallExpr); ok {
			c.reportPlainGoroutineCall(call)
		}
	}
}

func (c *suiteScopeChecker) reportPlainGoroutineCall(call *ast.CallExpr) {
	if c.reported[call.Pos()] {
		return
	}
	sel, _ := selectedFunction(c.pass, call)
	selection := c.pass.TypesInfo.Selections[sel]
	if selection != nil && selection.Kind() == types.MethodVal && suiteMethod(selection) && c.callbackSuites[c.root(sel.X)] != "Go" {
		c.reported[call.Pos()] = true
		c.pass.Reportf(call.Pos(), "use s.Go instead of a plain goroutine: assertions are unsafe off the test goroutine")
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
			if name == "Go" || name == "Await" {
				c.recordCallbackSuite(callback, name)
			}
		}
	default:
	}
}

func (c *suiteScopeChecker) recordCallbackSuite(callback *ast.FuncLit, name string) {
	for _, field := range callback.Type.Params.List {
		for _, param := range field.Names {
			c.callbackSuites[c.pass.TypesInfo.Defs[param]] = name
		}
	}
}

// checkCallbackCall checks the receiver's origin even inside nested closures.
func (c *suiteScopeChecker) checkCallbackCall(call *ast.CallExpr) {
	sel := suiteAccessor(c.pass, call)
	if sel == nil {
		return
	}
	name := sel.Sel.Name
	if message := callbackCallRestriction(c.callbackSuites[c.root(sel.X)], name); message != "" {
		c.pass.Reportf(call.Pos(), "s.%s %s", name, message)
	}
}

func callbackCallRestriction(callback, method string) string {
	switch callback {
	case "Go":
		switch method {
		case "Run", "RunSequential":
			return "cannot be used inside a Go callback; start subtests in the test body"
		case "Synctest":
			return "cannot be used inside a Go callback; start the bubble in the test body"
		default:
		}
	case "Await":
		if method == "Go" {
			return "cannot be used inside an Await callback; start the goroutine before Await and wait for it in the body"
		}
	default:
	}
	return ""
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

type goroutineContextCapture struct {
	id         *ast.Ident
	variable   types.Object
	canReplace bool
}

// captureGoroutineContext finds uses of a suite context captured from the test body.
//
//	ctx := s.Context()
//	s.Go(func(s *suite) { rpc(ctx) })         // reported
//	s.Go(func(s *suite) { rpc(s.Context()) }) // expected
func (c *suiteScopeChecker) captureGoroutineContext(id *ast.Ident, stack []ast.Node) (goroutineContextCapture, bool) {
	v := c.pass.TypesInfo.Uses[id]
	if !c.suiteContexts[v] || c.writes[v] != 1 || c.addressTaken[v] {
		return goroutineContextCapture{}, false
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
			break
		}
		return goroutineContextCapture{
			id:         id,
			variable:   v,
			canReplace: visibleAt(suiteBinding(c.pass, callback.Type.Params), id.Pos()),
		}, true
	}
	return goroutineContextCapture{}, false
}

func (c *suiteScopeChecker) reportGoroutineContexts(captures []goroutineContextCapture) {
	if len(captures) == 0 {
		return
	}
	remainingUses := c.remainingContextUses(captures)
	for _, capture := range captures {
		id := capture.id
		diag := analysis.Diagnostic{
			Pos:     id.Pos(),
			End:     id.End(),
			Message: "use the callback's s.Context(): a context captured from the body does not stop when the body returns",
		}
		if capture.canReplace && remainingUses[capture.variable] > 0 {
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
	}
}

// remainingContextUses counts the uses left after applying all candidate fixes together.
func (c *suiteScopeChecker) remainingContextUses(captures []goroutineContextCapture) map[types.Object]int {
	remaining := make(map[types.Object]int)
	for _, obj := range c.pass.TypesInfo.Uses {
		if c.suiteContexts[obj] {
			remaining[obj]++
		}
	}
	for _, capture := range captures {
		if capture.canReplace {
			remaining[capture.variable]--
		}
	}
	return remaining
}
