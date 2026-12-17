package failpointlint

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"
	"strings"
)

// keyDeclarations are the constructors that both packages have: each declares a key or an error in the catalog of
// the process, which panics on a second declaration.
var keyDeclarations = []string{"NewSwitch", "NewFaultKey", "NewValueKey", "DeclareError"}

// declarationFuncs are the declaring functions by package. The failpoint package also declares whole-call wrappers,
// which the facade does not offer.
var declarationFuncs = map[string]map[string]bool{
	failpointPath:         declarations(append(slices.Clone(keyDeclarations), "NewWrapper", "NewWrapper2")...),
	testOnlyFailpointPath: declarations(keyDeclarations...),
}

func declarations(names ...string) map[string]bool {
	set := make(map[string]bool, len(names))
	for _, name := range names {
		set[name] = true
	}
	return set
}

func (c *checker) checkDeclaration(call *ast.CallExpr, file *ast.File) {
	fn := c.calledFunc(call)
	if fn == nil || fn.Pkg() == nil || !declarationFuncs[fn.Pkg().Path()][fn.Name()] || fn.Type().(*types.Signature).Recv() != nil {
		return
	}
	if c.inPackageInitializer() || c.declarationSuppressed(file) {
		return
	}
	c.pass.ReportRangef(call, "declare failpoint keys at package level: a declaration inside a function panics when it runs twice and is invisible to rules until it runs")
}

func (c *checker) inPackageInitializer() bool {
	decl, ok := c.stack[1].(*ast.GenDecl)
	if !ok || decl.Tok != token.VAR {
		return false
	}
	// The stack starts with the file, var declaration, and value spec. The next node is
	// either the declared type or an initializer expression.
	spec, ok := c.stack[2].(*ast.ValueSpec)
	if !ok {
		return false
	}
	return c.stack[3] != spec.Type && !slices.ContainsFunc(c.stack[3:], isFunc)
}

func (c *checker) declarationSuppressed(file *ast.File) bool {
	if c.comments == nil {
		c.comments = ast.NewCommentMap(c.pass.Fset, file, file.Comments)
	}
	for _, node := range c.stack[1:] {
		for _, group := range c.comments[node] {
			for _, comment := range group.List {
				rest, ok := strings.CutPrefix(comment.Text, "//nolint:failpointlint")
				if !ok {
					continue
				}
				reason, ok := strings.CutPrefix(strings.TrimSpace(rest), "//")
				if ok && strings.TrimSpace(reason) != "" {
					return true
				}
			}
		}
	}
	return false
}
