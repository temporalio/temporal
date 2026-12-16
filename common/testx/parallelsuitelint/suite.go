package parallelsuitelint

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/analysis"
)

const suitePath = "go.temporal.io/testx/parallelsuite"

// embedsSuite reports whether t is, or embeds, a parallelsuite.Suite.
//
//	type suite struct{ parallelsuite.Suite[*suite] }
//	type wrapper struct{ suite } // also true: the Suite is embedded through suite
func embedsSuite(t types.Type, seen map[types.Type]bool) bool {
	return embeddedSuite(t, seen) != nil
}

// embeddedSuite returns the parallelsuite.Suite instance that t is or embeds, or nil.
// It looks through pointers, aliases and embedded fields, and uses seen to stop on
// recursive types.
//
//	*suite                                       // found: suite embeds Suite[*suite]
//	type alias = suite; *alias                   // found: aliases are resolved
//	struct{ helper parallelsuite.Suite[*other] } // nil: the field is named, not embedded
func embeddedSuite(t types.Type, seen map[types.Type]bool) *types.Named {
	t = types.Unalias(t)
	if seen[t] {
		return nil
	}
	seen[t] = true
	if ptr, ok := t.(*types.Pointer); ok {
		return embeddedSuite(ptr.Elem(), seen)
	}
	if named, ok := t.(*types.Named); ok {
		obj := named.Obj()
		if obj.Pkg() != nil && obj.Pkg().Path() == suitePath && obj.Name() == "Suite" {
			return named
		}
		t = named.Underlying()
	}
	if structure, ok := t.(*types.Struct); ok {
		for field := range structure.Fields() {
			if field.Embedded() {
				if suite := embeddedSuite(field.Type(), seen); suite != nil {
					return suite
				}
			}
		}
	}
	return nil
}

// suiteMethod reports whether selection picks an exported method that the suite type
// inherits from parallelsuite.Suite, so only the suite's own assertion and context
// methods are guarded.
//
//	s.Equal(1, 1) // true: promoted from Suite
//	s.T()         // true
//	s.helper()    // false: declared on the user's suite type
//
// A method the user declares with the same name as a Suite method is not promoted,
// so it is not guarded either.
func suiteMethod(selection *types.Selection) bool {
	suite := embeddedSuite(selection.Recv(), make(map[types.Type]bool))
	if suite == nil {
		return false
	}
	method, ok := selection.Obj().(*types.Func)
	if !ok || !method.Exported() {
		return false
	}
	methods := types.NewMethodSet(types.NewPointer(suite))
	member := methods.Lookup(method.Pkg(), method.Name())
	if member == nil {
		return false
	}
	return member.Obj().(*types.Func).Origin() == method.Origin()
}

// suiteExpression reports whether expr has a type that is, or embeds, a parallelsuite.Suite.
func suiteExpression(pass *analysis.Pass, expr ast.Expr) bool {
	return embedsSuite(pass.TypesInfo.TypeOf(expr), make(map[types.Type]bool))
}
