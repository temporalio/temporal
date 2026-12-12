package parallelsuitelint

import (
	"go/ast"
	"slices"

	"golang.org/x/tools/go/analysis"
)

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
