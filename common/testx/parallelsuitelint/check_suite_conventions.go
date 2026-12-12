package parallelsuitelint

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/analysis"
)

// checkSuiteConventions enforces suite names and direct use of suite methods while preserving Scope helper APIs.
//
//	func (suite *thing) TestX() {}       // reported: suite receiver must be named s
//	require.Equal(s.T(), 1, 1)           // reported: use suite assertion methods directly
//	s.T().Parallel()                     // reported: the suite runner controls parallelism
//	await.RequireTrue(s.T(), f, d, i)    // reported: use suite AwaitTrue instead of await.RequireTrue
//	s.T().Context()                      // reported: use s.Context()
func checkSuiteConventions(pass *analysis.Pass) {
	for _, file := range pass.Files {
		for node := range ast.Preorder(file) {
			switch node := node.(type) {
			case *ast.FuncDecl:
				if node.Recv != nil {
					checkSuiteNames(pass, node.Recv.List, "suite receiver must be named s")
				}
			case *ast.CallExpr:
				checkSuiteCall(pass, node)
			default:
			}
		}
	}
}

// checkSuiteNames reports suite-typed receivers or parameters that are unnamed or not named s.
//
//	func (s *thing) TestX() {}                       // expected
//	func (t *thing) TestX() {}                       // reported
//	s.Run("child", func(s *thing) {})                // expected
//	s.Run("child", func(child *thing) {})            // reported: callback parameter must be named s
func checkSuiteNames(pass *analysis.Pass, fields []*ast.Field, message string) {
	for _, field := range fields {
		if !suiteExpression(pass, field.Type) {
			continue
		}
		if len(field.Names) == 0 {
			pass.Reportf(field.Pos(), "%s", message)
		}
		for _, name := range field.Names {
			if name.Name != "s" {
				pass.Reportf(name.Pos(), "%s", message)
			}
		}
	}
}

// checkSuiteCall inspects one call and reports the first rule it breaks. By callee:
//
// testify require/assert, passing the suite's handle or using its accessors:
//
//	require.Equal(s.T(), 1, 1)   // reported: use s.Equal(1, 1)
//	s.Require().Equal(1, 1)      // reported: use s.Equal(1, 1)
//	s.Assertions.Equal(1, 1)     // reported: use s.Equal(1, 1)
//
// Suite methods that parallelsuite does not support:
//
//	s.Assert()  // reported: Assert is unsupported by parallelsuite
//	s.SetT(t)   // reported, like SetS
//
// Suite Run and Await callbacks, whose parameter must be named s:
//
//	s.Run("child", func(child *suite) {}) // reported
//
// And calls made on the test handle the suite returns:
//
//	s.T().Run("child", f)   // reported: use suite Run or RunSequential
//	s.T().Parallel()        // reported: the suite runner controls parallelism
//	s.T().Fatalf("boom")    // reported: use suite assertion methods directly
//	s.T().Context()         // reported: use s.Context()
func checkSuiteCall(pass *analysis.Pass, call *ast.CallExpr) {
	fn := calledFunction(pass, call.Fun)
	if fn == nil || fn.Pkg() == nil {
		return
	}
	sel, isSelector := callTarget(call.Fun).(*ast.SelectorExpr)
	switch fn.Pkg().Path() {
	case "github.com/stretchr/testify/require", "github.com/stretchr/testify/assert":
		passesSuiteHandle := fn.Signature().Recv() == nil && len(call.Args) > 0 && suiteHandle(pass, call.Args[0])
		usesAssertionAccessor := isSelector && assertionAccessor(pass, sel.X)
		if passesSuiteHandle || usesAssertionAccessor {
			pass.Reportf(call.Pos(), "use suite assertion methods directly")
		}
	case suitePath:
		if !isSelector || !suiteExpression(pass, sel.X) {
			break
		}
		switch fn.Name() {
		case "Run", "RunSequential", "Await":
			for _, arg := range call.Args {
				if callback, ok := ast.Unparen(arg).(*ast.FuncLit); ok {
					checkSuiteNames(pass, callback.Type.Params.List, "suite callback parameter must be named s")
				}
			}
		case "Assert", "SetT", "SetS":
			pass.Reportf(call.Pos(), "%s is unsupported by parallelsuite", fn.Name())
		default:
		}
	default:
		checkSuiteAwaitCall(pass, call, fn)
	}

	if !isSelector || !suiteHandle(pass, sel.X) {
		return
	}
	switch fn.Name() {
	case "Run":
		pass.Reportf(call.Pos(), "use suite Run or RunSequential instead of the test handle's Run")
	case "Parallel":
		pass.Reportf(call.Pos(), "do not call Parallel on a suite test handle; the suite runner controls parallelism")
	case "Error", "Errorf", "Fatal", "Fatalf", "Fail", "FailNow":
		pass.Reportf(call.Pos(), "use suite assertion methods directly")
	case "Context":
		if fn.Pkg().Path() != "testing" {
			return
		}
		accessor := suiteAccessor(pass, sel.X)
		if !testHandles[accessor.Sel.Name] {
			return
		}
		diagnostic := analysis.Diagnostic{
			Pos:     call.Pos(),
			Message: "use s.Context() instead of the test handle's Context",
		}
		if receiver, ok := accessor.X.(*ast.Ident); ok {
			diagnostic.SuggestedFixes = []analysis.SuggestedFix{{
				Message: "Use the suite's Context method",
				TextEdits: []analysis.TextEdit{{
					Pos:     call.Pos(),
					End:     call.End(),
					NewText: []byte(receiver.Name + ".Context()"),
				}},
			}}
		}
		pass.Report(diagnostic)
	default:
	}
}

// suiteHandles are the suite accessors that return the active test handle or assertion target.
var suiteHandles = map[string]bool{"T": true, "TB": true, "AssertionT": true}

// testHandles are the suite accessors that return the active test handle.
var testHandles = map[string]bool{"T": true, "TB": true}

// suiteHandle reports whether expr is a call of the suite's T, TB or AssertionT accessor.
//
//	s.T()          // true
//	s.AssertionT() // true
//	s.Context()    // false
func suiteHandle(pass *analysis.Pass, expr ast.Expr) bool {
	accessor := suiteAccessor(pass, expr)
	return accessor != nil && suiteHandles[accessor.Sel.Name]
}

// suiteAccessor returns the selector of expr when expr is a call of a parallelsuite.Suite
// method on a suite value, such as s.T() or s.Context(), and nil otherwise.
//
//	s.T()        // selector s.T
//	other.T()    // nil when other is not a suite
//	s.helper()   // nil: not declared by parallelsuite.Suite
func suiteAccessor(pass *analysis.Pass, expr ast.Expr) *ast.SelectorExpr {
	call, ok := ast.Unparen(expr).(*ast.CallExpr)
	if !ok {
		return nil
	}
	sel, fn := selectedFunction(pass, call)
	if fn == nil || fn.Pkg() == nil || fn.Pkg().Path() != suitePath || !suiteExpression(pass, sel.X) {
		return nil
	}
	return sel
}

// awaitReplacement names the suite method that replaces a standalone await call and
// the index of the test handle argument; calls with a context also pass it first.
type awaitReplacement struct {
	method      string
	handleIndex int
}

var awaitReplacements = map[string]awaitReplacement{
	"Require":     {"Await", 1},
	"RequireTrue": {"AwaitTrue", 0},
	"Rcv":         {"Rcv", 0},
	"Snd":         {"Snd", 0},
	"Join":        {"Join", 0},
}

// checkSuiteAwaitCall flags standalone await calls that already use the suite's scope.
// The call must pass the suite's own test handle and, for the context forms, the suite's
// own context from the same receiver.
//
//	await.Require(s.Context(), s.T(), f, opts...) // reported: use suite Await
//	await.RequireTrue(s.T(), f, opts...)          // reported: use suite AwaitTrue
//	await.Rcv(s.T(), ch)                          // reported: use suite Rcv
//
//	await.Require(ctx, s.T(), f, opts...)            // not reported: a different context
//	await.Require(s.Context(), other.T(), f, opts...) // not reported: another receiver
func checkSuiteAwaitCall(pass *analysis.Pass, call *ast.CallExpr, fn *types.Func) {
	name := fn.Name()
	replacement, ok := awaitReplacements[name]
	if !ok || len(call.Args) <= replacement.handleIndex || !isAwaitFunction(fn) {
		return
	}
	handle := suiteAccessor(pass, call.Args[replacement.handleIndex])
	if handle == nil || !testHandles[handle.Sel.Name] {
		return
	}
	if replacement.handleIndex == 1 {
		ctx := suiteAccessor(pass, call.Args[0])
		if ctx == nil || ctx.Sel.Name != "Context" || !sameSuiteReceiver(pass, ctx.X, handle.X) {
			return
		}
	}
	pass.Reportf(call.Pos(), "use suite %s instead of await.%s", replacement.method, name)
}

const awaitPath = "go.temporal.io/testx/await"

// isAwaitFunction reports whether fn is a function of the await package or a wrapper
// that forwards to it. A wrapper package declares an alias for await's T type and a
// function of the same name with an identical signature:
//
//	package myawait
//	type T = await.T
//	func RequireTrue(tb testing.TB, c func() bool, opts ...await.Option) { … } // true
//
// Without the alias, or with another signature, the function is not an await function.
func isAwaitFunction(fn *types.Func) bool {
	if fn.Signature().Recv() != nil {
		return false
	}

	pkg := fn.Pkg()
	if pkg.Path() == awaitPath {
		return true
	}

	alias, ok := pkg.Scope().Lookup("T").(*types.TypeName)
	if !ok || !alias.IsAlias() {
		return false
	}
	awaitType, ok := types.Unalias(alias.Type()).(*types.Named)
	if !ok {
		return false
	}
	obj := awaitType.Obj()
	if obj.Pkg() == nil || obj.Pkg().Path() != awaitPath || obj.Name() != "T" {
		return false
	}

	if original, ok := obj.Pkg().Scope().Lookup(fn.Name()).(*types.Func); ok {
		return types.Identical(fn.Signature(), original.Signature())
	}
	return matchesAwaitSignature(fn, awaitType)
}

// sameSuiteReceiver reports whether a and b are the same variable.
//
//	await.Require(s.Context(), s.T(), …) // s and s: same
//	await.Require(s.Context(), t.T(), …) // s and t: different
func sameSuiteReceiver(pass *analysis.Pass, a, b ast.Expr) bool {
	left, leftOK := ast.Unparen(a).(*ast.Ident)
	right, rightOK := ast.Unparen(b).(*ast.Ident)
	return leftOK && rightOK && pass.TypesInfo.ObjectOf(left) == pass.TypesInfo.ObjectOf(right)
}

// assertionAccessor reports whether expr reaches the suite's assertions through the
// Assertions field or the Require method.
//
//	s.Assertions.Equal(1, 1) // expr is s.Assertions
//	s.Require().Equal(1, 1)  // expr is s.Require()
func assertionAccessor(pass *analysis.Pass, expr ast.Expr) bool {
	switch expr := ast.Unparen(expr).(type) {
	case *ast.SelectorExpr:
		return expr.Sel.Name == "Assertions" && suiteExpression(pass, expr.X)
	case *ast.CallExpr:
		accessor := suiteAccessor(pass, expr)
		return accessor != nil && accessor.Sel.Name == "Require"
	default:
		return false
	}
}
