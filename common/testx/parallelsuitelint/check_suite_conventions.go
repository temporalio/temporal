package parallelsuitelint

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/analysis"
)

// checkSuiteConventions enforces suite names and direct use of suite methods while preserving Scope helper APIs.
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
		case "Run", "RunSequential", "Await", "Awaitf":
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
	default:
	}
}

// suiteHandles are the suite accessors that return the active test handle or assertion target.
var suiteHandles = map[string]bool{"T": true, "TB": true, "AssertionT": true}

// testHandles are the suite accessors that return the active test handle.
var testHandles = map[string]bool{"T": true, "TB": true}

func suiteHandle(pass *analysis.Pass, expr ast.Expr) bool {
	accessor := suiteAccessor(pass, expr)
	return accessor != nil && suiteHandles[accessor.Sel.Name]
}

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
	"Require":      {"Await", 1},
	"Requiref":     {"Awaitf", 1},
	"RequireTrue":  {"AwaitTrue", 0},
	"RequireTruef": {"AwaitTruef", 0},
	"Rcv":          {"Rcv", 0},
	"Snd":          {"Snd", 0},
}

// checkSuiteAwaitCall flags standalone await calls that already use the suite's scope.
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

func sameSuiteReceiver(pass *analysis.Pass, a, b ast.Expr) bool {
	left, leftOK := ast.Unparen(a).(*ast.Ident)
	right, rightOK := ast.Unparen(b).(*ast.Ident)
	return leftOK && rightOK && pass.TypesInfo.ObjectOf(left) == pass.TypesInfo.ObjectOf(right)
}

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
