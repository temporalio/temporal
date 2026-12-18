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
	callbackSuites  map[types.Object]string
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

// node applies the effects of one statement to state in evaluation order. Suite
// callbacks are walked by call. Other function literals and go statements run at
// another time. Deferred calls are checked for a sealed callback parent without
// applying their effects to state.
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
		case *ast.FuncLit, *ast.GoStmt:
			return false
		}
		if stmt, ok := n.(*ast.DeferStmt); ok {
			c.reportDeferredSealed(stmt.Call, state)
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

func (c *suiteScopeChecker) reportDeferredSealed(call *ast.CallExpr, state map[types.Object]bool) {
	sel, _ := selectedFunction(c.pass, call)
	selection := c.pass.TypesInfo.Selections[sel]
	if selection == nil || selection.Kind() != types.MethodVal {
		return
	}
	obj := c.root(sel.X)
	if c.callbackParents[obj] != "" {
		c.reportSealed(call, selection, state, obj)
	}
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
// receiver it handles ownership as follows:
//
//   - Run or RunSequential seals the receiver and walks the callback with the receiver
//     sealed. Calls on the receiver inside the callback are reported.
//   - Await or Go walks the callback with the receiver sealed for that callback.
//   - Synctest walks the callback with a fresh suite, leaving the receiver unsealed.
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
	if method.Pkg().Path() == suitePath && c.walkSuiteCall(call, state, obj, method.Name()) {
		return
	}
	c.reportSealed(call, selection, state, obj)
}

func (c *suiteScopeChecker) walkSuiteCall(call *ast.CallExpr, state map[types.Object]bool, obj types.Object, name string) bool {
	if callbackCallRestriction(c.callbackSuites[obj], name) != "" {
		return true
	}
	if name == "Run" || name == "RunSequential" {
		if c.callbackParents[obj] != "" {
			return false
		}
		state[obj] = true
		c.walkCallbacks(call, state)
		return true
	}
	if state[obj] {
		return false
	}
	switch name {
	case "Await", "Go":
		c.scopedCallbacks(call, obj, state, name)
	case "Synctest":
		c.walkCallbacks(call, state)
	default:
		return false
	}
	return true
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
	childState := maps.Clone(state)
	childState[parent] = true
	previous := c.callbackParents[parent]
	c.callbackParents[parent] = name
	c.walkCallbacks(call, childState)
	c.callbackParents[parent] = previous
}

func (c *suiteScopeChecker) walkCallbacks(call *ast.CallExpr, state map[types.Object]bool) {
	for _, arg := range call.Args {
		callback, ok := ast.Unparen(arg).(*ast.FuncLit)
		if ok {
			c.body(callback.Body, state, suiteBinding(c.pass, callback.Type.Params))
		}
	}
}

// recordBindings records each variable's writes, aliases and whether it came from a
// suite callback before any function body is analyzed. It also records address-taking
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
		callbackSuites:  make(map[types.Object]string),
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
	c.checkGoroutines()
}
