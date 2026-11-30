package specificerror

import (
	"go/ast"
	"go/types"
	"maps"
	"strconv"
	"strings"

	"golang.org/x/tools/go/cfg"
)

type place struct {
	variable *types.Var
	fields   string
}

func (p place) contains(other place) bool {
	return p.variable == other.variable && (p.fields == other.fields || strings.HasPrefix(other.fields, p.fields+"/"))
}

func errorPlace(info *types.Info, expr ast.Expr) (place, bool) {
	switch expr := ast.Unparen(expr).(type) {
	case *ast.Ident:
		variable, ok := info.ObjectOf(expr).(*types.Var)
		return place{variable: variable}, ok
	case *ast.SelectorExpr:
		selection := info.Selections[expr]
		if selection == nil || selection.Kind() != types.FieldVal {
			return place{}, false
		}
		p, ok := errorPlace(info, expr.X)
		if !ok {
			return place{}, false
		}
		// Selection indices make promoted and explicitly qualified field accesses equivalent.
		for _, index := range selection.Index() {
			p.fields += "/" + strconv.Itoa(index)
		}
		return p, true
	default:
		return place{}, false
	}
}

type errorValue struct {
	place place
	write ast.Node
}

type valueSet map[errorValue]bool

type errorCheck struct {
	place  place
	values valueSet
}

type errorFlow struct {
	info     *types.Info
	initial  valueSet
	neutral  map[ast.Expr]bool
	receive  map[*ast.AssignStmt]bool
	checks   map[*ast.CallExpr]errorCheck
	observed valueSet
}

// collect returns the weak assertions and records the presence-only arguments
// that do not identify an error value.
func (f *errorFlow) collect(body *ast.BlockStmt) []assertion {
	var assertions []assertion
	for node := range ast.Preorder(body) {
		switch node := node.(type) {
		case *ast.CallExpr:
			a, ok := presenceAssertion(f.info, node)
			if !ok || !types.Identical(f.info.TypeOf(a.arg), types.Universe.Lookup("error").Type()) {
				continue
			}
			arg := ast.Unparen(a.arg)
			p, track := errorPlace(f.info, arg)
			if track {
				f.neutral[arg] = true
			}
			if !a.weak {
				continue
			}
			assertions = append(assertions, a)
			if track {
				f.initial[errorValue{place: p}] = true
				f.checks[a.call] = errorCheck{place: p, values: make(valueSet)}
			}
		case *ast.RangeStmt:
			f.neutral[node.Key] = true
			f.neutral[node.Value] = true
		case *ast.CommClause:
			if assign, ok := node.Comm.(*ast.AssignStmt); ok {
				f.receive[assign] = true
				for _, lhs := range assign.Lhs {
					f.neutral[lhs] = true
				}
			}
		default:
		}
	}
	return assertions
}

func (f *errorFlow) scan(body *ast.BlockStmt, initial valueSet) {
	graph := cfg.New(body, func(*ast.CallExpr) bool { return true })
	entry := graph.Blocks[0]
	incoming := map[*cfg.Block]valueSet{entry: maps.Clone(initial)}
	queue := []*cfg.Block{entry}
	for len(queue) > 0 {
		block := queue[0]
		queue = queue[1:]
		state := maps.Clone(incoming[block])
		f.enter(block, state)
		for _, node := range block.Nodes {
			f.visit(node, state)
		}
		for _, next := range block.Succs {
			values, seen := incoming[next]
			if !seen {
				incoming[next] = maps.Clone(state)
				queue = append(queue, next)
				continue
			}
			size := len(values)
			maps.Copy(values, state)
			if len(values) > size {
				queue = append(queue, next)
			}
		}
	}
}

func (f *errorFlow) enter(block *cfg.Block, state valueSet) {
	// The CFG lists range targets and select receives before the branch that writes them.
	switch block.Kind {
	case cfg.KindRangeBody:
		if stmt, ok := block.Stmt.(*ast.RangeStmt); ok {
			f.write(state, stmt.Key, stmt)
			f.write(state, stmt.Value, stmt)
		}
	case cfg.KindSelectCaseBody:
		if clause, ok := block.Stmt.(*ast.CommClause); ok {
			if assign, ok := clause.Comm.(*ast.AssignStmt); ok {
				for _, lhs := range assign.Lhs {
					f.write(state, lhs, assign)
				}
			}
		}
	default:
	}
}

func (f *errorFlow) visit(node ast.Node, state valueSet) {
	ast.Inspect(node, func(node ast.Node) bool {
		switch node := node.(type) {
		case *ast.AssignStmt:
			f.visitAssignment(node, state)
			return false
		case *ast.ValueSpec:
			for _, rhs := range node.Values {
				f.visit(rhs, state)
			}
			for _, name := range node.Names {
				f.write(state, name, node)
			}
			return false
		case *ast.FuncLit:
			f.scan(node.Body, state)
			return false
		case *ast.CallExpr:
			f.recordCheck(node, state)
		case ast.Expr:
			return f.visitRead(node, state)
		default:
		}
		return true
	})
}

func (f *errorFlow) visitAssignment(node *ast.AssignStmt, state valueSet) {
	for _, rhs := range node.Rhs {
		f.visit(rhs, state)
	}
	if f.receive[node] {
		return
	}
	for _, lhs := range node.Lhs {
		f.write(state, lhs, node)
	}
}

func (f *errorFlow) recordCheck(call *ast.CallExpr, state valueSet) {
	check, tracked := f.checks[call]
	if !tracked {
		return
	}
	for value := range state {
		if value.place == check.place {
			check.values[value] = true
		}
	}
}

func (f *errorFlow) visitRead(expr ast.Expr, state valueSet) bool {
	if f.neutral[ast.Unparen(expr)] {
		return false
	}
	p, ok := errorPlace(f.info, expr)
	if !ok {
		return true
	}
	for value := range state {
		if p.contains(value.place) {
			f.observed[value] = true
		}
	}
	return false
}

func (f *errorFlow) write(state valueSet, target ast.Expr, site ast.Node) {
	p, ok := errorPlace(f.info, target)
	if !ok {
		return
	}
	for value := range state {
		if p.contains(value.place) {
			delete(state, value)
		}
	}
	for value := range f.initial {
		if p.contains(value.place) {
			state[errorValue{place: value.place, write: site}] = true
		}
	}
}

// unobserved reports whether none of the values reaching an assertion has
// an identifying use.
func (f *errorFlow) unobserved(call *ast.CallExpr) bool {
	values := f.checks[call].values
	for value := range values {
		if f.observed[value] {
			return false
		}
	}
	return len(values) > 0
}
