package parallelsuitelint

import (
	"go/ast"
	"go/token"
	"go/types"
	"maps"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/cfg"
)

// suiteScopeChecker finds calls on a suite receiver after the suite started a subtest
// or await attempt, where the receiver is sealed and the callback's suite must be used.
// The same rule applies to callbacks started with Go.
//
//	func (s *suite) TestThing() {
//		s.Run("child", func(s *suite) {
//			s.Equal(1, 1) // expected: the callback's suite
//		})
//		s.Equal(1, 1) // reported: the receiver is sealed by Run
//	}
//
// Await attempts follow the same rule with a different report:
//
//	s.Await(func(s *suite) {
//		s.Equal(1, 1) // expected
//	}, await.Timeout(time.Second), await.PollFixed(time.Millisecond))
//
// The fields are filled by a first pass over the package (bindings and callbacks)
// and updated while walking each function body (reported and callbackParents).
type suiteScopeChecker struct {
	pass            *analysis.Pass
	aliases         map[types.Object]types.Object
	handleOwners    map[types.Object]types.Object
	writes          map[types.Object]int
	reported        map[token.Pos]bool
	callbackParents map[types.Object]string
	goSuites        map[types.Object]bool
	suiteCallbacks  map[*ast.FuncLit]string
	suiteContexts   map[types.Object]bool
	addressTaken    map[types.Object]bool
}

// alias counts a write to the variable on the left and, when the matching right side is
// a plain variable, records it as an alias of that variable.
//
//	parent := s // parent is an alias of s, written once
//	var t = s   // the same, as a declaration
//	s = other   // an extra write to s, so root stops trusting its aliases
func (c *suiteScopeChecker) alias(lhs ast.Expr, rhs []ast.Expr, i int) {
	id, ok := ast.Unparen(lhs).(*ast.Ident)
	if !ok {
		return
	}
	obj := c.pass.TypesInfo.ObjectOf(id)
	c.writes[obj]++
	if i >= len(rhs) {
		return
	}
	if source, ok := ast.Unparen(rhs[i]).(*ast.Ident); ok {
		c.aliases[obj] = c.pass.TypesInfo.ObjectOf(source)
	}
	accessor := suiteAccessor(c.pass, rhs[i])
	if accessor == nil {
		return
	}
	if testHandles[accessor.Sel.Name] {
		if owner, ok := ast.Unparen(accessor.X).(*ast.Ident); ok {
			c.handleOwners[obj] = c.pass.TypesInfo.ObjectOf(owner)
		}
	}
	if v, ok := c.pass.TypesInfo.Defs[id].(*types.Var); accessor.Sel.Name == "Context" && ok && v.Parent() != c.pass.Pkg.Scope() {
		variableType, named := types.Unalias(v.Type()).(*types.Named)
		contextType := c.pass.TypesInfo.TypeOf(rhs[i])
		if named && isNamedType(contextType, "context", "Context") &&
			types.Identical(variableType.Underlying(), contextType.Underlying()) {
			c.suiteContexts[v] = true
		}
	}
}

// root returns the variable that expr stands for, following aliases that were written
// exactly once, or nil if the variable is reassigned and so cannot be tracked.
//
//	parent := s
//	parent.T() // root(parent) is s, so it is checked like s.T()
//
//	t := s
//	t = other
//	t.T()      // nil: t is written twice, so it is not an alias of s
func (c *suiteScopeChecker) root(expr ast.Expr) types.Object {
	id, ok := ast.Unparen(expr).(*ast.Ident)
	if !ok {
		return nil
	}
	obj := c.pass.TypesInfo.ObjectOf(id)
	seen := make(map[types.Object]bool)
	for c.writes[obj] == 1 && c.aliases[obj] != nil && !seen[obj] {
		seen[obj] = true
		obj = c.aliases[obj]
	}
	if c.writes[obj] > 1 {
		return nil
	}
	return obj
}

// body walks a function body along its control flow graph and propagates the set of
// sealed receivers from block to block until nothing changes. A receiver sealed on any
// incoming path is sealed at the join point, so a call after a branch that ran a
// subtest is reported:
//
//	if b {
//		s.Run("child", func(s *suite) { s.T() })
//	}
//	s.T() // reported: sealed on the path through the if
//
//	if b {
//		s.Run("child", func(s *suite) { s.T() })
//		return
//	}
//	s.T() // not reported: that path returned before this call
func (c *suiteScopeChecker) body(body *ast.BlockStmt, initial map[types.Object]bool, suite types.Object) {
	graph := cfg.New(body, func(*ast.CallExpr) bool { return true })
	states := make(map[*cfg.Block]map[types.Object]bool)
	states[graph.Blocks[0]] = maps.Clone(initial)
	queue := []*cfg.Block{graph.Blocks[0]}
	for len(queue) > 0 {
		block := queue[0]
		queue = queue[1:]
		state := maps.Clone(states[block])
		for _, node := range block.Nodes {
			c.node(node, state, suite)
		}
		for _, next := range block.Succs {
			previous, visited := states[next]
			if !visited {
				previous = make(map[types.Object]bool)
				states[next] = previous
			}
			changed := !visited
			for obj := range state {
				if !previous[obj] {
					previous[obj] = true
					changed = true
				}
			}
			if changed {
				queue = append(queue, next)
			}
		}
	}
}

// node applies the effects of one statement to state in evaluation order. Function
// literals, defer and go statements are skipped here: a literal passed to Run, Await
// or Go is walked by call, and the others run at another time.
func (c *suiteScopeChecker) node(node ast.Node, state map[types.Object]bool, suite types.Object) {
	ast.Inspect(node, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.AssignStmt:
			for _, lhs := range n.Lhs {
				c.reset(lhs, state)
			}
		case *ast.ValueSpec:
			for _, name := range n.Names {
				c.reset(name, state)
			}
		default:
		}
		switch n.(type) {
		case *ast.FuncLit, *ast.DeferStmt, *ast.GoStmt:
			return false
		}
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		c.call(call, state, suite)
		return false
	})
}

// reset unseals a variable that gets a new value. It applies only when that assignment
// is the variable's single write and not an alias of another variable.
//
//	s.Run("child", func(s *suite) {}) // seals s
//	s = newSuite(t)                   // the only write to s: a new value, unsealed
//	s.T()                             // not reported
func (c *suiteScopeChecker) reset(expr ast.Expr, state map[types.Object]bool) {
	id, ok := expr.(*ast.Ident)
	if !ok {
		return
	}
	obj := c.pass.TypesInfo.ObjectOf(id)
	if c.writes[obj] == 1 && c.aliases[obj] == nil {
		delete(state, obj)
	}
}

// call handles one call expression, after its operands. For a method call on a suite
// receiver it does one of three things:
//
//   - Run or RunSequential seals the receiver and walks the callback with the receiver
//     sealed. Calls on the receiver inside the callback are reported.
//   - Await or Go walks the callback with the receiver sealed for that callback.
//   - Any other suite method on a sealed receiver is reported.
//
// The reports differ by cause:
//
//	s.Run("child", func(s *suite) {}); s.T()            // sealed by Run; use the child callback suite
//	s.Await(func(a *suite) { s.Equal(1, 1) }, opts...)  // use the callback suite inside Await
func (c *suiteScopeChecker) call(call *ast.CallExpr, state map[types.Object]bool, suite types.Object) {
	c.node(call.Fun, state, suite)
	for _, arg := range call.Args {
		c.node(arg, state, suite)
	}
	sel, method := selectedFunction(c.pass, call)
	if method == nil || method.Pkg() == nil {
		return
	}
	selection := c.pass.TypesInfo.Selections[sel]
	c.reportWaitGroup(call, method, selection, state, suite)
	if selection == nil || selection.Kind() != types.MethodVal {
		return
	}
	obj := c.root(sel.X)
	if obj == nil {
		return
	}
	path := method.Pkg().Path()
	if path == suitePath && c.callbackParents[obj] == "" && (method.Name() == "Run" || method.Name() == "RunSequential") {
		state[obj] = true
		for _, arg := range call.Args {
			if fn, ok := ast.Unparen(arg).(*ast.FuncLit); ok {
				c.body(fn.Body, maps.Clone(state), suiteBinding(c.pass, fn.Type.Params))
			}
		}
		return
	}
	if path == suitePath && !state[obj] {
		switch method.Name() {
		case "Await":
			c.scopedCallbacks(call, obj, state, "Await")
			return
		case "Go":
			c.scopedCallbacks(call, obj, state, "Go")
			return
		default:
		}
	}
	c.reportSealed(call, selection, state, obj)
}

func (c *suiteScopeChecker) reportWaitGroup(call *ast.CallExpr, method *types.Func, selection *types.Selection, state map[types.Object]bool, suite types.Object) {
	if suite != nil && !state[suite] && !c.reported[call.Pos()] {
		if replacement := c.waitGroupCall(call, method, selection, suite); replacement != "" {
			c.reported[call.Pos()] = true
			c.pass.Reportf(call.Pos(), "use suite Join instead of %s", replacement)
		}
	}
}

func (c *suiteScopeChecker) reportSealed(call *ast.CallExpr, selection *types.Selection, state map[types.Object]bool, obj types.Object) {
	if !state[obj] {
		return
	}
	guarded := suiteMethod(selection)
	if guarded && !c.reported[call.Pos()] {
		c.reported[call.Pos()] = true
		if callback := c.callbackParents[obj]; callback != "" {
			c.pass.Reportf(call.Pos(), "use the callback suite inside %s; the parent uses a different assertion target and context", callback)
		} else {
			c.pass.Reportf(call.Pos(), "parallelsuite receiver is sealed by Run; use the child callback suite")
		}
	}
}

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

func suiteBinding(pass *analysis.Pass, fields *ast.FieldList) types.Object {
	if fields == nil {
		return nil
	}
	for _, field := range fields.List {
		for _, name := range field.Names {
			if name.Name == "s" && suiteExpression(pass, field.Type) {
				return pass.TypesInfo.Defs[name]
			}
		}
	}
	return nil
}

// scopedCallbacks walks each callback of an Await or Go call with the parent receiver sealed.
// Each attempt or goroutine has its own assertion target and context.
//
//	s.Await(func(s *suite) {
//		s.Equal(1, 1) // expected: the attempt's suite
//	}, await.Timeout(time.Second), await.PollFixed(time.Millisecond))
func (c *suiteScopeChecker) scopedCallbacks(call *ast.CallExpr, parent types.Object, state map[types.Object]bool, name string) {
	for _, arg := range call.Args {
		callback, ok := ast.Unparen(arg).(*ast.FuncLit)
		if !ok {
			continue
		}
		childState := maps.Clone(state)
		childState[parent] = true
		previous := c.callbackParents[parent]
		c.callbackParents[parent] = name
		c.body(callback.Body, childState, suiteBinding(c.pass, callback.Type.Params))
		c.callbackParents[parent] = previous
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

// recordBindings records each variable's writes, aliases and whether it came from a
// Go callback before any function body is analyzed. It also records address-taking
// for the context capture check. Increment statements add one write, and range
// variables add two so that they never count as single-assignment aliases.
//
//	x := s       // one write: alias of s
//	x = other    // second write: no longer an alias
//	for _, x := range suites {} // x is never trusted
func (c *suiteScopeChecker) recordBindings(n ast.Node) bool {
	switch n := n.(type) {
	case *ast.AssignStmt:
		for i, lhs := range n.Lhs {
			c.alias(lhs, n.Rhs, i)
		}
	case *ast.ValueSpec:
		for i, lhs := range n.Names {
			c.alias(lhs, n.Values, i)
		}
	case *ast.CallExpr:
		c.recordSuiteCallbacks(n)
	case *ast.IncDecStmt:
		if id, ok := n.X.(*ast.Ident); ok {
			c.writes[c.pass.TypesInfo.ObjectOf(id)]++
		}
	case *ast.RangeStmt:
		for _, expr := range []ast.Expr{n.Key, n.Value} {
			if id, ok := ast.Unparen(expr).(*ast.Ident); ok {
				c.writes[c.pass.TypesInfo.ObjectOf(id)] += 2
			}
		}
	case *ast.UnaryExpr:
		if n.Op == token.AND {
			if id, ok := ast.Unparen(n.X).(*ast.Ident); ok {
				c.addressTaken[c.pass.TypesInfo.ObjectOf(id)] = true
			}
		}
	default:
	}
	return true
}

// checkSuiteScope keeps suite API calls on the active subtest, await attempt or goroutine.
// A parent may start further sibling subtests after Run.
// Go callbacks use their own suite context so work stops when the test body returns.
func checkSuiteScope(pass *analysis.Pass) {
	c := &suiteScopeChecker{
		pass:            pass,
		aliases:         make(map[types.Object]types.Object),
		handleOwners:    make(map[types.Object]types.Object),
		writes:          make(map[types.Object]int),
		reported:        make(map[token.Pos]bool),
		callbackParents: make(map[types.Object]string),
		goSuites:        make(map[types.Object]bool),
		suiteCallbacks:  make(map[*ast.FuncLit]string),
		suiteContexts:   make(map[types.Object]bool),
		addressTaken:    make(map[types.Object]bool),
	}
	for _, file := range pass.Files {
		ast.Inspect(file, c.recordBindings)
	}
	for _, file := range pass.Files {
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Body != nil {
				suite := suiteBinding(pass, fn.Recv)
				if suite == nil {
					suite = suiteBinding(pass, fn.Type.Params)
				}
				c.body(fn.Body, make(map[types.Object]bool), suite)
			}
		}
	}
	for _, file := range pass.Files {
		ast.PreorderStack(file, nil, func(node ast.Node, stack []ast.Node) bool {
			switch node := node.(type) {
			case *ast.GoStmt:
				c.plainGoroutine(node)
			case *ast.Ident:
				c.checkGoroutineContext(node, stack)
			}
			return true
		})
	}
}
