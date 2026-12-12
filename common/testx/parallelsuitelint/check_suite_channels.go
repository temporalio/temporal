package parallelsuitelint

import (
	"go/ast"
	"go/token"
	"go/types"
	"strings"
	"unicode"

	"golang.org/x/tools/go/analysis"
)

// checkSuiteChannels reports bare channel operations in suite-owned scopes in files
// with a suite test. A suite receiver or parameter establishes the scope. Each
// enclosing literal must be a direct suite callback or be invoked immediately
// or by defer.
//
//	value := <-ch            // reported
//	value := s.Rcv(ch)       // expected
//	ch <- value              // reported
//	s.Snd(ch, value)         // expected
//
// Select communications, comma-ok receives, and receives from Done methods or
// time.Time channels can use the bare operators.
func checkSuiteChannels(pass *analysis.Pass) {
	for _, file := range pass.Files {
		if !suiteTestFile(pass, file) {
			continue
		}
		sourceFile := pass.Fset.File(file.FileStart)
		var source []byte
		ast.PreorderStack(file, nil, func(node ast.Node, stack []ast.Node) bool {
			var channel, value ast.Expr
			var arrow token.Pos
			var method, message string
			switch node := node.(type) {
			case *ast.UnaryExpr:
				if node.Op != token.ARROW || exemptReceive(pass, node) {
					return true
				}
				channel, arrow, method = node.X, node.OpPos, "Rcv"
				message = "use s.Rcv(ch) instead of a bare channel receive"
			case *ast.SendStmt:
				channel, value, arrow, method = node.Chan, node.Value, node.Arrow, "Snd"
				message = "use s.Snd(ch, v) instead of a bare channel send"
			default:
				return true
			}
			if selectCommunication(node, stack) {
				return true
			}
			binding, owned := suiteChannelScope(pass, stack)
			if !owned {
				return true
			}

			diagnostic := analysis.Diagnostic{Pos: node.Pos(), End: node.End(), Message: message}
			scope := channelFixScope(pass, file, binding, node.Pos())
			fixable := pass.ReadFile != nil && scope != nil &&
				suiteChannelCallCompiles(pass, scope, node.Pos(), method, channel, value)
			if fixable && source == nil {
				// Diagnostics remain available if the driver cannot provide source.
				source, _ = pass.ReadFile(sourceFile.Name())
			}
			if fixable && len(source) == sourceFile.Size() {
				start, end := sourceFile.Offset(node.Pos()), sourceFile.Offset(node.End())
				operator := sourceFile.Offset(arrow)
				right := strings.TrimLeftFunc(string(source[operator+2:end]), unicode.IsSpace)
				replacement := "s.Rcv(" + right + ")"
				if value != nil {
					left := strings.TrimRightFunc(string(source[start:operator]), unicode.IsSpace)
					replacement = "s.Snd(" + left + ", " + right + ")"
				}
				diagnostic.SuggestedFixes = []analysis.SuggestedFix{{
					Message: "Use s." + method,
					TextEdits: []analysis.TextEdit{{
						Pos: node.Pos(), End: node.End(), NewText: []byte(replacement),
					}},
				}}
			}
			pass.Report(diagnostic)
			return true
		})
	}
}

// suiteTestFile identifies suite test files by their receivers, types, or runner calls.
func suiteTestFile(pass *analysis.Pass, file *ast.File) bool {
	if !strings.HasSuffix(pass.Fset.File(file.FileStart).Name(), "_test.go") {
		return false
	}
	for node := range ast.Preorder(file) {
		switch node := node.(type) {
		case *ast.FuncDecl:
			if node.Recv != nil && suiteExpression(pass, node.Recv.List[0].Type) {
				return true
			}
		case *ast.TypeSpec:
			declared := pass.TypesInfo.Defs[node.Name].Type()
			if structure, ok := declared.Underlying().(*types.Struct); ok &&
				embedsSuite(structure, make(map[types.Type]bool)) {
				return true
			}
		case *ast.CallExpr:
			if suiteRunner(pass, calledFunction(pass, node.Fun)) {
				return true
			}
		default:
		}
	}
	return false
}

func exemptReceive(pass *analysis.Pass, receive *ast.UnaryExpr) bool {
	// The type checker records a tuple for a receive used in a comma-ok assignment.
	result := pass.TypesInfo.TypeOf(receive)
	if _, commaOK := result.(*types.Tuple); commaOK || isNamedType(result, "time", "Time") {
		return true
	}
	if call, ok := ast.Unparen(receive.X).(*ast.CallExpr); ok {
		method := calledFunction(pass, call.Fun)
		return method != nil && method.Name() == "Done" && !packageFunction(method)
	}
	return false
}

// selectCommunication reports whether the operation is the direct send or receive
// of a select case. Operations in its channel, value, or body can still block.
func selectCommunication(operation ast.Node, stack []ast.Node) bool {
	for i := len(stack) - 1; i >= 0; i-- {
		switch parent := stack[i].(type) {
		case *ast.ParenExpr, *ast.AssignStmt, *ast.ExprStmt:
			operation = parent
		case *ast.CommClause:
			return parent.Comm == operation
		default:
			return false
		}
	}
	return false
}

// suiteChannelScope walks outward across each function boundary to check ownership.
// It also returns the binding for a fix, if the active suite is named s.
func suiteChannelScope(pass *analysis.Pass, stack []ast.Node) (types.Object, bool) {
	var binding types.Object
	var hasCallbackSuite bool
	for i := len(stack) - 1; i >= 0; i-- {
		switch fn := stack[i].(type) {
		case *ast.FuncLit:
			parent := i - 1
			for {
				if _, paren := stack[parent].(*ast.ParenExpr); !paren {
					break
				}
				parent--
			}
			call, ok := stack[parent].(*ast.CallExpr)
			if !ok {
				return nil, false
			}
			// A plain go statement runs the literal's body in a goroutine and evaluates its
			// arguments in the calling goroutine.
			if parent > 0 {
				if _, async := stack[parent-1].(*ast.GoStmt); async {
					return nil, false
				}
			}
			usesOwnSuite, owned := suiteChannelCallback(pass, call, fn)
			if !owned {
				return nil, false
			}
			if !hasCallbackSuite && (usesOwnSuite || binding == nil) {
				binding = suiteBinding(pass, fn.Type.Params)
				hasCallbackSuite = usesOwnSuite
			}
		case *ast.FuncDecl:
			if !hasCallbackSuite && binding == nil {
				binding = suiteBinding(pass, fn.Recv)
				if binding == nil {
					binding = suiteBinding(pass, fn.Type.Params)
				}
			}
			if fn.Recv != nil && suiteExpression(pass, fn.Recv.List[0].Type) {
				return binding, true
			}
			for _, param := range fn.Type.Params.List {
				if suiteExpression(pass, param.Type) {
					return binding, true
				}
			}
			return nil, false
		default:
		}
	}
	return nil, false
}

func suiteChannelCallback(pass *analysis.Pass, call *ast.CallExpr, literal *ast.FuncLit) (usesOwnSuite, owned bool) {
	if ast.Unparen(call.Fun) == literal {
		return false, true
	}
	selector, _ := selectedFunction(pass, call)
	selection := pass.TypesInfo.Selections[selector]
	if selection == nil || selection.Kind() != types.MethodVal {
		return false, false
	}
	var index int
	switch selector.Sel.Name {
	case "Run", "RunSequential":
		index = 1
	case "Synctest", "Await", "Go", "AwaitTrue":
	default:
		return false, false
	}
	owned = index < len(call.Args) && ast.Unparen(call.Args[index]) == literal && suiteMethod(selection)
	return selector.Sel.Name != "AwaitTrue", owned
}

// channelFixScope returns the scope if s is a visible suite parameter or receiver.
func channelFixScope(pass *analysis.Pass, file *ast.File, binding types.Object, pos token.Pos) *types.Scope {
	if binding == nil {
		return nil
	}
	scope := pass.TypesInfo.Scopes[file].Innermost(pos)
	if scope == nil {
		return nil
	}
	if _, visible := scope.LookupParent("s", pos); visible != binding {
		return nil
	}
	return scope
}

// suiteChannelCallCompiles checks inference for the proposed generic method call.
// This also checks channel direction and confirms the method comes from Suite.
func suiteChannelCallCompiles(pass *analysis.Pass, scope *types.Scope, pos token.Pos, method string, channel, value ast.Expr) bool {
	selector := &ast.SelectorExpr{
		X:   &ast.Ident{NamePos: pos, Name: "s"},
		Sel: &ast.Ident{NamePos: pos, Name: method},
	}
	call := &ast.CallExpr{Fun: selector, Args: []ast.Expr{channel}}
	if value != nil {
		call.Args = append(call.Args, value)
	}

	// Use a fresh scope so an operand's function literal sees only variables
	// declared before the operation and cannot add scopes to the original package.
	pkg := types.NewPackage(pass.Pkg.Path(), pass.Pkg.Name())
	for node := range ast.Preorder(call) {
		ident, ok := node.(*ast.Ident)
		if !ok {
			continue
		}
		owner, obj := scope.LookupParent(ident.Name, pos)
		if obj == nil || owner == types.Universe {
			continue
		}
		if imported, ok := obj.(*types.PkgName); ok {
			obj = types.NewPkgName(imported.Pos(), pkg, imported.Name(), imported.Imported())
		}
		pkg.Scope().Insert(obj)
	}

	info := &types.Info{Selections: make(map[*ast.SelectorExpr]*types.Selection)}
	if err := types.CheckExpr(pass.Fset, pkg, token.NoPos, call, info); err != nil {
		return false
	}
	selection := info.Selections[selector]
	return selection != nil && suiteMethod(selection)
}
