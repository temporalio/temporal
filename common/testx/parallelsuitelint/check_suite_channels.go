package parallelsuitelint

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"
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
// The same walk dispatches select statements to checkSuiteSelect.
func checkSuiteChannels(pass *analysis.Pass, sealedSelectCases map[*ast.CommClause]bool) {
	for _, file := range pass.Files {
		if !suiteTestFile(pass, file) {
			continue
		}
		reporter := suiteChannelReporter{
			pass:       pass,
			file:       file,
			sourceFile: pass.Fset.File(file.FileStart),
		}
		ast.PreorderStack(file, nil, func(node ast.Node, stack []ast.Node) bool {
			if selectStmt, ok := node.(*ast.SelectStmt); ok {
				checkSuiteSelect(pass, file, selectStmt, stack, sealedSelectCases)
				return true
			}
			operation, ok := classifySuiteChannelOperation(pass, node)
			if !ok || selectCommunication(node, stack) {
				return true
			}
			binding, owned := suiteChannelScope(pass, stack)
			if !owned {
				return true
			}

			reporter.report(operation, binding)
			return true
		})
	}
}

// suiteChannelOperation describes a bare channel operation and its suite method replacement.
type suiteChannelOperation struct {
	node    ast.Node
	channel ast.Expr
	value   ast.Expr
	arrow   token.Pos
	method  string
	message string
}

// classifySuiteChannelOperation identifies sends and non-exempt receives.
func classifySuiteChannelOperation(pass *analysis.Pass, node ast.Node) (suiteChannelOperation, bool) {
	switch node := node.(type) {
	case *ast.UnaryExpr:
		if node.Op != token.ARROW || exemptReceive(pass, node) {
			return suiteChannelOperation{}, false
		}
		return suiteChannelOperation{
			node:    node,
			channel: node.X,
			arrow:   node.OpPos,
			method:  "Rcv",
			message: "use s.Rcv(ch) instead of a bare channel receive",
		}, true
	case *ast.SendStmt:
		return suiteChannelOperation{
			node:    node,
			channel: node.Chan,
			value:   node.Value,
			arrow:   node.Arrow,
			method:  "Snd",
			message: "use s.Snd(ch, v) instead of a bare channel send",
		}, true
	default:
		return suiteChannelOperation{}, false
	}
}

// suiteChannelReporter reports operations in one file and loads its source on demand.
type suiteChannelReporter struct {
	pass       *analysis.Pass
	file       *ast.File
	sourceFile *token.File
	source     []byte
}

// report emits the diagnostic and attaches a suggested fix when the suite call compiles and source is available.
func (r *suiteChannelReporter) report(operation suiteChannelOperation, binding types.Object) {
	node := operation.node
	diagnostic := analysis.Diagnostic{Pos: node.Pos(), End: node.End(), Message: operation.message}
	scope := channelFixScope(r.pass, r.file, binding, node.Pos())
	fixable := r.pass.ReadFile != nil && scope != nil &&
		suiteChannelCallCompiles(r.pass, scope, node.Pos(), operation.method, operation.channel, operation.value, nil)
	if fixable && r.source == nil {
		// Diagnostics remain available if the driver cannot provide source.
		r.source, _ = r.pass.ReadFile(r.sourceFile.Name())
	}
	if fixable && len(r.source) == r.sourceFile.Size() {
		diagnostic.SuggestedFixes = []analysis.SuggestedFix{operation.suggestedFix(r.sourceFile, r.source)}
	}
	r.pass.Report(diagnostic)
}

// suggestedFix builds the replacement from the original operand text around the arrow.
func (op suiteChannelOperation) suggestedFix(file *token.File, source []byte) analysis.SuggestedFix {
	start, end := file.Offset(op.node.Pos()), file.Offset(op.node.End())
	operator := file.Offset(op.arrow)
	right := strings.TrimLeftFunc(string(source[operator+2:end]), unicode.IsSpace)
	replacement := "s.Rcv(" + right + ")"
	if op.value != nil {
		left := strings.TrimRightFunc(string(source[start:operator]), unicode.IsSpace)
		replacement = "s.Snd(" + left + ", " + right + ")"
	}
	return analysis.SuggestedFix{
		Message: "Use s." + op.method,
		TextEdits: []analysis.TextEdit{{
			Pos: op.node.Pos(), End: op.node.End(), NewText: []byte(replacement),
		}},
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
	_, commaOK := pass.TypesInfo.TypeOf(receive).(*types.Tuple)
	return commaOK || receiveIsExit(pass, receive)
}

func receiveIsExit(pass *analysis.Pass, receive *ast.UnaryExpr) bool {
	result := pass.TypesInfo.TypeOf(receive)
	if tuple, ok := result.(*types.Tuple); ok {
		result = tuple.At(0).Type()
	}
	if isNamedType(result, "time", "Time") {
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
	for _, s := range slices.Backward(stack) {
		switch parent := s.(type) {
		case *ast.ParenExpr, *ast.AssignStmt, *ast.ExprStmt:
		case *ast.CommClause:
			return selectCaseOperation(parent.Comm) == operation
		default:
			return false
		}
	}
	return false
}

// selectCaseOperation returns the send or receive performed by a select case.
func selectCaseOperation(comm ast.Stmt) ast.Node {
	switch comm := comm.(type) {
	case *ast.SendStmt:
		return comm
	case *ast.ExprStmt:
		return ast.Unparen(comm.X)
	case *ast.AssignStmt:
		return ast.Unparen(comm.Rhs[0])
	default:
		return nil
	}
}

// suiteChannelScope walks outward across each function boundary to check ownership.
// It also returns the binding for a fix, if the active suite is named s.
func suiteChannelScope(pass *analysis.Pass, stack []ast.Node) (types.Object, bool) {
	var binding suiteChannelBinding
	for i, s := range slices.Backward(stack) {
		switch fn := s.(type) {
		case *ast.FuncLit:
			if !binding.acceptLiteral(pass, fn, stack[:i]) {
				return nil, false
			}
		case *ast.FuncDecl:
			return binding.resolveDecl(pass, fn)
		default:
		}
	}
	return nil, false
}

// suiteChannelBinding tracks the binding named s and whether a callback supplies its own suite.
type suiteChannelBinding struct {
	object           types.Object
	hasCallbackSuite bool
}

// acceptLiteral checks ownership of a function literal and updates the binding from its parameters.
func (b *suiteChannelBinding) acceptLiteral(pass *analysis.Pass, fn *ast.FuncLit, stack []ast.Node) bool {
	parent := len(stack) - 1
	for {
		if _, paren := stack[parent].(*ast.ParenExpr); !paren {
			break
		}
		parent--
	}
	call, ok := stack[parent].(*ast.CallExpr)
	if !ok {
		return false
	}
	// A plain go statement runs the literal's body in a goroutine and evaluates its
	// arguments in the calling goroutine.
	if parent > 0 {
		if _, async := stack[parent-1].(*ast.GoStmt); async {
			return false
		}
	}
	usesOwnSuite, owned := suiteChannelCallback(pass, call, fn)
	if !owned {
		return false
	}
	if !b.hasCallbackSuite && (usesOwnSuite || b.object == nil) {
		b.object = suiteBinding(pass, fn.Type.Params)
		b.hasCallbackSuite = usesOwnSuite
	}
	return true
}

// resolveDecl checks whether the declaration owns a suite and fills in a missing binding when possible.
func (b suiteChannelBinding) resolveDecl(pass *analysis.Pass, fn *ast.FuncDecl) (types.Object, bool) {
	if !b.hasCallbackSuite && b.object == nil {
		b.object = suiteBinding(pass, fn.Recv)
		if b.object == nil {
			b.object = suiteBinding(pass, fn.Type.Params)
		}
	}
	if fn.Recv != nil && suiteExpression(pass, fn.Recv.List[0].Type) {
		return b.object, true
	}
	for _, param := range fn.Type.Params.List {
		if suiteExpression(pass, param.Type) {
			return b.object, true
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

// suiteChannelCallCompiles type-checks the proposed generic method call.
// This also checks channel direction and confirms the method comes from Suite.
func suiteChannelCallCompiles(pass *analysis.Pass, scope *types.Scope, pos token.Pos, method string, channel, value, typeArg ast.Expr) bool {
	selector := &ast.SelectorExpr{
		X:   &ast.Ident{NamePos: pos, Name: "s"},
		Sel: &ast.Ident{NamePos: pos, Name: method},
	}
	call := &ast.CallExpr{Fun: selector, Args: []ast.Expr{channel}}
	if typeArg != nil {
		call.Fun = &ast.IndexExpr{X: selector, Index: typeArg}
	}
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
