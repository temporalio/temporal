package failpointlint

import (
	"go/ast"
	"go/types"
)

func (c *checker) checkWrapperFromCtx(call *ast.CallExpr, file *ast.File) {
	reg := c.wrapperRegistryArg(call)
	if reg == nil {
		return
	}
	var name *ast.Ident
	switch arg := ast.Unparen(reg).(type) {
	case *ast.Ident:
		name = arg
	case *ast.SelectorExpr:
		name = arg.Sel
	default:
	}
	marker, ok := c.pass.TypesInfo.Uses[name].(*types.Var)
	if !ok || marker.Name() != "FromCtx" || marker.Pkg() == nil || marker.Parent() != marker.Pkg().Scope() {
		return
	}
	// An inline comment on a selector argument can be associated with its final identifier.
	if path := marker.Pkg().Path(); (path == failpointPath || path == testOnlyFailpointPath) && !c.suppressed(file, reg, name) {
		c.pass.ReportRangef(reg, "FromCtx only works with keys: a wrapper needs a concrete registry and would inject nothing")
	}
}

func (c *checker) wrapperRegistryArg(call *ast.CallExpr) ast.Expr {
	fn := c.calledFunc(call)
	if fn == nil || fn.Pkg() == nil {
		return nil
	}
	path, name := fn.Pkg().Path(), fn.Name()
	switch {
	case path == failpointPath && lazyMethods[name]:
		recv := fn.Signature().Recv()
		if recv == nil {
			return nil
		}
		if named, ok := recv.Type().(*types.Named); ok && (named.Obj().Name() == "Wrapper" || named.Obj().Name() == "Wrapper2") {
			return c.registryArg(call)
		}
	case path == failpointPath+"/failpointhttp" && name == "NewWrapper",
		path == failpointPath+"/failpointgrpc" && (name == "UnaryServerInterceptor" || name == "StreamServerInterceptor"):
		if fn.Signature().Recv() == nil && len(call.Args) > 0 {
			return call.Args[0]
		}
	default:
	}
	return nil
}
