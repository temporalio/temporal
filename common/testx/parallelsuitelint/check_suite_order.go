package parallelsuitelint

import (
	"go/ast"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// suiteDeclarations holds where a suite type, its Test function and its methods
// are declared in one file.
type suiteDeclarations struct {
	typeSpec   *ast.TypeSpec
	entrypoint *ast.FuncDecl
	methods    []*ast.FuncDecl
}

// checkSuiteOrder requires a suite type, its Test function and its methods to appear
// in that order within a file.
//
//	type thingSuite struct{ parallelsuite.Suite[*thingSuite] }                 // 1. type
//	func TestThing(t *testing.T) { parallelsuite.Run(t, &thingSuite{}) }       // 2. test
//	func (s *thingSuite) TestOne() {}                                          // 3. methods
//
// The reports are "declare the suite type before its Test function and methods" and
// "declare the Test function of the suite before its methods".
func checkSuiteOrder(pass *analysis.Pass) {
	for _, file := range pass.Files {
		suites := collectSuiteDeclarations(pass, file)
		for _, decls := range suites {
			reportSuiteOrder(pass, decls)
		}
	}
}

func collectSuiteDeclarations(pass *analysis.Pass, file *ast.File) map[*types.TypeName]*suiteDeclarations {
	suites := make(map[*types.TypeName]*suiteDeclarations)
	entry := func(name *types.TypeName) *suiteDeclarations {
		if suites[name] == nil {
			suites[name] = &suiteDeclarations{}
		}
		return suites[name]
	}
	for _, decl := range file.Decls {
		switch decl := decl.(type) {
		case *ast.GenDecl:
			for _, spec := range decl.Specs {
				typeSpec, ok := spec.(*ast.TypeSpec)
				if !ok {
					continue
				}
				if name, ok := pass.TypesInfo.Defs[typeSpec.Name].(*types.TypeName); ok && embedsSuite(name.Type(), make(map[types.Type]bool)) {
					entry(name).typeSpec = typeSpec
				}
			}
		case *ast.FuncDecl:
			if name := receiverSuite(pass, decl); name != nil {
				entry(name).methods = append(entry(name).methods, decl)
			} else if name := entrypointSuite(pass, decl); name != nil && entry(name).entrypoint == nil {
				entry(name).entrypoint = decl
			}
		default:
		}
	}
	return suites
}

// receiverSuite returns the suite type that fn is a method of, or nil.
func receiverSuite(pass *analysis.Pass, fn *ast.FuncDecl) *types.TypeName {
	if fn.Recv == nil || len(fn.Recv.List) != 1 {
		return nil
	}
	named, ok := types.Unalias(deref(pass.TypesInfo.TypeOf(fn.Recv.List[0].Type))).(*types.Named)
	if !ok || !embedsSuite(named, make(map[types.Type]bool)) {
		return nil
	}
	return named.Obj()
}

// entrypointSuite returns the suite type that a top-level Test function runs, or nil.
// A suite with several Test functions is ordered by the first.
func entrypointSuite(pass *analysis.Pass, fn *ast.FuncDecl) *types.TypeName {
	if fn.Recv != nil || fn.Body == nil || !strings.HasPrefix(fn.Name.Name, "Test") {
		return nil
	}
	var found *types.TypeName
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || found != nil || len(call.Args) < 2 || !suiteRunner(pass, calledFunction(pass, call.Fun)) {
			return found == nil
		}
		if named, ok := types.Unalias(deref(pass.TypesInfo.TypeOf(call.Args[1]))).(*types.Named); ok && embedsSuite(named, make(map[types.Type]bool)) {
			found = named.Obj()
		}
		return false
	})
	return found
}

func deref(t types.Type) types.Type {
	if ptr, ok := types.Unalias(t).(*types.Pointer); ok {
		return ptr.Elem()
	}
	return t
}

func reportSuiteOrder(pass *analysis.Pass, decls *suiteDeclarations) {
	first := token.NoPos
	if decls.typeSpec != nil {
		first = decls.typeSpec.Pos()
		if decls.entrypoint != nil && decls.entrypoint.Pos() < first {
			pass.Reportf(decls.entrypoint.Pos(), "declare the suite type before its Test function and methods")
		}
	}
	for _, method := range decls.methods {
		switch {
		case decls.typeSpec != nil && method.Pos() < first:
			pass.Reportf(method.Pos(), "declare the suite type before its Test function and methods")
		case decls.entrypoint != nil && method.Pos() < decls.entrypoint.Pos():
			pass.Reportf(method.Pos(), "declare the Test function of the suite before its methods")
		default:
		}
	}
}
