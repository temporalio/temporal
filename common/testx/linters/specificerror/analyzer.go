// Package specificerror reports tests that assert only that a rejection happened.
// A test whose only checks on an error are Error, NotNil or NotEmpty passes for
// any rejection, including the wrong one. The analyzer treats other uses of the
// error as evidence that the test checks it, except for presence and size checks
// such as NoError, Nil, Empty and Len.
package specificerror

import (
	"go/ast"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/types/typeutil"
)

var (
	// assertionPackages declare the assertion functions and methods.
	assertionPackages = map[string]bool{
		"github.com/stretchr/testify/require": true,
		"github.com/stretchr/testify/assert":  true,
	}
	// weakAssertions pass for any rejection and are reported.
	weakAssertions = map[string]bool{"Error": true, "NotNil": true, "NotEmpty": true}
	// presenceAssertions check presence or size only; they do not count as identifying uses.
	presenceAssertions = map[string]bool{"NoError": true, "Nil": true, "Empty": true, "Len": true}
)

// Analyzer reports rejection results asserted only for presence.
var Analyzer = &analysis.Analyzer{
	Name: "specificerror",
	Doc:  "report tests that only assert the presence of an error",
	Run:  run,
}

// assertion is a presence-only assertion call and the result it checks.
type assertion struct {
	call *ast.CallExpr
	name string
	arg  ast.Expr
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		if !strings.HasSuffix(pass.Fset.Position(file.Pos()).Filename, "_test.go") {
			continue
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Body != nil {
				checkFunc(pass, fn.Body)
			}
		}
	}
	return nil, nil //nolint:nilnil // The analyzer reports diagnostics and has no result value.
}

// checkFunc reports weak assertions in body whose checked variable has no identifying use there,
// closures included.
func checkFunc(pass *analysis.Pass, body *ast.BlockStmt) {
	assertions, neutral := collect(pass.TypesInfo, body)
	if len(assertions) == 0 {
		return
	}
	used := map[types.Object]bool{}
	for node := range ast.Preorder(body) {
		if id, ok := node.(*ast.Ident); ok && !neutral[id] {
			if obj := pass.TypesInfo.Uses[id]; obj != nil {
				used[obj] = true
			}
		}
	}
	for _, a := range assertions {
		if unobserved(pass.TypesInfo, a.arg, used) {
			pass.Reportf(a.call.Pos(), "%s only checks that a rejection occurred. Check the expected error with ErrorIs, ErrorAs, or EqualError", a.name)
		}
	}
}

// collect returns the weak assertions on rejection results in body and the identifiers that do not
// identify a value: assignment targets and arguments of presence-only assertions.
func collect(info *types.Info, body *ast.BlockStmt) ([]assertion, map[*ast.Ident]bool) {
	var assertions []assertion
	neutral := map[*ast.Ident]bool{}
	for node := range ast.Preorder(body) {
		switch node := node.(type) {
		case *ast.AssignStmt:
			for _, lhs := range node.Lhs {
				if id, ok := lhs.(*ast.Ident); ok {
					neutral[id] = true
				}
			}
		case *ast.CallExpr:
			a, ok := presenceAssertion(info, node)
			if !ok {
				continue
			}
			if id, ok := ast.Unparen(a.arg).(*ast.Ident); ok {
				neutral[id] = true
			}
			if weakAssertions[a.name] && types.Identical(info.TypeOf(a.arg), types.Universe.Lookup("error").Type()) {
				assertions = append(assertions, a)
			}
		default:
			continue
		}
	}
	return assertions, neutral
}

// unobserved reports whether nothing in the function identifies the value of arg.
func unobserved(info *types.Info, arg ast.Expr, used map[types.Object]bool) bool {
	switch arg := ast.Unparen(arg).(type) {
	case *ast.CallExpr:
		return true
	case *ast.Ident:
		obj := info.Uses[arg]
		return obj != nil && !used[obj]
	default:
		return false
	}
}

// presenceAssertion returns call as an assertion from presenceAssertions or weakAssertions.
func presenceAssertion(info *types.Info, call *ast.CallExpr) (assertion, bool) {
	fn, ok := typeutil.Callee(info, call).(*types.Func)
	if !ok || fn.Pkg() == nil || !assertionPackages[fn.Pkg().Path()] {
		return assertion{}, false
	}
	name := fn.Name()
	if !weakAssertions[name] && !presenceAssertions[name] {
		return assertion{}, false
	}
	index := 1
	if fn.Signature().Recv() != nil {
		index = 0
	}
	if len(call.Args) <= index {
		return assertion{}, false
	}
	return assertion{call: call, name: name, arg: call.Args[index]}, true
}
