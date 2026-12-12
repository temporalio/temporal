package failpointlint

import (
	"go/ast"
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
		Doc:  "check failpoint declarations, registry nil guards, and the arguments of test-only failpoints",
		URL:  "https://pkg.go.dev/go.temporal.io/testx/failpointlint",
		Run:  run,
	}
}

func run(pass *analysis.Pass) (any, error) {
	path := pass.Pkg.Path()
	if path == failpointPath || path == failpointPath+"_test" {
		return nil, nil //nolint:nilnil // Analysis reports diagnostics and has no result value.
	}
	checkRegistryGuard := !strings.HasPrefix(path, failpointPath+"/")
	for _, file := range pass.Files {
		c := &checker{pass: pass}
		c.walk(file, checkRegistryGuard)
	}
	return nil, nil //nolint:nilnil // Analysis reports diagnostics and has no result value.
}

type checker struct {
	pass     *analysis.Pass
	stack    []ast.Node
	comments ast.CommentMap
}

func (c *checker) walk(file *ast.File, checkRegistryGuard bool) {
	testFile := strings.HasSuffix(c.pass.Fset.File(file.Pos()).Name(), "_test.go")
	ast.Inspect(file, func(n ast.Node) bool {
		if n == nil {
			c.stack = c.stack[:len(c.stack)-1]
			return true
		}
		c.stack = append(c.stack, n)
		switch n := n.(type) {
		case *ast.CallExpr:
			c.checkDeclaration(n, file)
			if testFile {
				return true
			}
			c.checkTestOnlyArgs(n)
			if checkRegistryGuard {
				if reg := c.registryArg(n); reg != nil && !c.guarded(reg) && (!lazyMethods[c.calledFunc(n).Name()] || !c.cheapArgs(n)) {
					c.report(n, reg)
				}
			}
		default:
		}
		return true
	})
}
