package main

import (
	_ "embed"
	"fmt"
	"reflect"
	"slices"

	"go.temporal.io/server/chasm/lib/all"
	"go.temporal.io/server/cmd/tools/codegen"
	"go.temporal.io/server/common/log"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

//go:embed visitor.tmpl
var visitorTemplate string

// visitorCase is one case of the generated type switch.
type visitorCase struct {
	Type string
	// Stmts are rendered Go statements that visit o, the message being visited.
	Stmts []string
}

// visitorData is the input to visitor.tmpl.
type visitorData struct {
	Imports []importSpec
	// Cases have something to visit, Empty types only need to be accepted.
	Cases []visitorCase
	Empty []string
	// All is every type with a case, for internalTypes.
	All []string
	// Hints are the cases of requestHints.
	Hints []hintCase
}

// hintCase is one case of requestHints. Namespace and Archetype are the expressions it returns,
// and HasNamespace is whether the request has a namespace_id field.
type hintCase struct {
	Type         string
	Namespace    string
	HasNamespace bool
	Archetype    string
}

// visitorReserved are identifiers the generated file uses, which import aliases must not shadow
// or be shadowed by.
var visitorReserved = []string{
	"proxy", "context", "fmt", "proto", "reflect", "walker", "path", "internalTypes", "requestHints",
	"WithNamespaceID", "withExecutionArchetypeID",
	"w", "p", "o", "ctx", "obj", "objs", "err", "i", "k", "v", "msg",
}

// generateVisitor writes visitor_gen.go to outDir.
func generateVisitor(outDir string) {
	registry, err := all.NewNilRegistry(log.NewNoopLogger())
	codegen.FatalIfErr(err)
	roots, err := walkRoots(registry)
	codegen.FatalIfErr(err)
	msgs, err := buildWalk(roots, defaultWalkConfig())
	codegen.FatalIfErr(err)
	requests, err := adminServiceRequests()
	codegen.FatalIfErr(err)
	data, err := renderVisitor(msgs, requests)
	codegen.FatalIfErr(err)
	writeFormatted(visitorTemplate, data, outDir, "visitor")
}

// renderVisitor resolves the Go types of msgs and renders the template input. requests are the
// AdminService requests that requestHints considers.
func renderVisitor(msgs []walkMessage, requests []protoreflect.MessageDescriptor) (visitorData, error) {
	goTypes := make([]reflect.Type, len(msgs))
	pathSet := map[string]struct{}{}
	for i, wm := range msgs {
		t, err := goTypeOf(wm.desc)
		if err != nil {
			return visitorData{}, err
		}
		if err := checkImportAllowed(t); err != nil {
			return visitorData{}, err
		}
		goTypes[i] = t
		pathSet[t.Elem().PkgPath()] = struct{}{}
	}

	paths := make([]string, 0, len(pathSet))
	for p := range pathSet {
		paths = append(paths, p)
	}
	slices.Sort(paths)
	aliases := importAliases(paths, visitorReserved...)

	var data visitorData
	for _, p := range paths {
		data.Imports = append(data.Imports, importSpec{Alias: aliases[p], Path: p})
	}
	for i, wm := range msgs {
		t := goTypes[i]
		typeExpr := "*" + aliases[t.Elem().PkgPath()] + "." + t.Elem().Name()
		data.All = append(data.All, typeExpr)

		var stmts []string
		if wm.hook != "" {
			stmts = append(stmts, checkErr(fmt.Sprintf("w.%s(ctx, p, o)", wm.hook)))
		}
		for _, wf := range wm.fields {
			stmt, err := renderField(t, wf)
			if err != nil {
				return visitorData{}, err
			}
			stmts = append(stmts, stmt)
		}
		if len(stmts) == 0 {
			data.Empty = append(data.Empty, typeExpr)
			continue
		}
		ctxStmts, err := renderContext(t, wm)
		if err != nil {
			return visitorData{}, err
		}
		// The MessageHook sees the namespace and archetype recorded above, and its context is
		// used for everything inside the message.
		ctxStmts = append(ctxStmts, enterStmt)
		stmts = append(ctxStmts, stmts...)
		data.Cases = append(data.Cases, visitorCase{Type: typeExpr, Stmts: stmts})
	}

	hints, err := renderHints(requests, aliases)
	if err != nil {
		return visitorData{}, err
	}
	data.Hints = hints
	return data, nil
}

// renderHints renders the requestHints cases for requests. Requests are walk roots, so their
// packages are already imported.
func renderHints(requests []protoreflect.MessageDescriptor, aliases map[string]string) ([]hintCase, error) {
	var hints []hintCase
	for _, md := range requests {
		hint, ok, err := renderHint(md, aliases)
		if err != nil {
			return nil, err
		}
		if ok {
			hints = append(hints, hint)
		}
	}
	return hints, nil
}

// renderHint renders the requestHints case for the AdminService request md. ok is false if md
// has neither a namespace_id nor an archetype_id field.
func renderHint(md protoreflect.MessageDescriptor, aliases map[string]string) (hintCase, bool, error) {
	namespace, err := namespaceField(md)
	if err != nil {
		return hintCase{}, false, err
	}
	archetype, err := archetypeField(md)
	if err != nil {
		return hintCase{}, false, err
	}
	if !namespace && !archetype {
		return hintCase{}, false, nil
	}

	t, err := goTypeOf(md)
	if err != nil {
		return hintCase{}, false, err
	}
	alias, ok := aliases[t.Elem().PkgPath()]
	if !ok {
		return hintCase{}, false, fmt.Errorf("no import for request %s", md.FullName())
	}
	namespaceExpr, archetypeExpr := `""`, "0"
	if namespace {
		if namespaceExpr, err = getterCall(t, md, namespaceIDField); err != nil {
			return hintCase{}, false, err
		}
	}
	if archetype {
		if archetypeExpr, err = getterCall(t, md, archetypeIDField); err != nil {
			return hintCase{}, false, err
		}
	}
	return hintCase{
		Type:         "*" + alias + "." + t.Elem().Name(),
		Namespace:    namespaceExpr,
		HasNamespace: namespace,
		Archetype:    archetypeExpr,
	}, true, nil
}

// getterCall returns the call of o's getter for the named field, checking that t has it.
func getterCall(t reflect.Type, md protoreflect.MessageDescriptor, name protoreflect.Name) (string, error) {
	getter := "Get" + goCamelCase(string(name))
	if _, ok := t.MethodByName(getter); !ok {
		return "", fmt.Errorf("go type %s of %s has no getter %s", t, md.FullName(), getter)
	}
	return "o." + getter + "()", nil
}

// goTypeOf returns the generated Go pointer type of md.
func goTypeOf(md protoreflect.MessageDescriptor) (reflect.Type, error) {
	mt, err := protoregistry.GlobalTypes.FindMessageByName(md.FullName())
	if err != nil {
		return nil, fmt.Errorf("finding Go type of %s: %w", md.FullName(), err)
	}
	t := reflect.TypeOf(mt.Zero().Interface())
	if t.Kind() != reflect.Pointer || t.Elem().PkgPath() == "" {
		return nil, fmt.Errorf("go type of %s is %s, want a pointer to a named generated struct", md.FullName(), t)
	}
	return t, nil
}

// actionCalls are the calls that visit a value of each element-wise action, formatted with the
// path and value expressions.
var actionCalls = map[fieldAction]string{
	actionPayload:    "w.visitPayloadInPlace(ctx, %s, o, %s)",
	actionPublic:     "w.visitPublic(ctx, %s, %s)",
	actionAny:        "w.visitAny(ctx, %s, %s)",
	actionInternal:   "w.visit(ctx, %s, %s)",
	actionEventBatch: "w.visitEventBatch(ctx, %s, %s)",
	actionOpaqueBlob: "w.opaque(ctx, %s, %[2]s.GetData())",
}

// enterStmt calls the MessageHook on entering o, replacing ctx for the rest of the case.
const enterStmt = "ctx, err := w.enter(ctx, p, o)\nif err != nil {\n\treturn err\n}"

func checkErr(call string) string {
	return fmt.Sprintf("if err := %s; err != nil {\n\treturn err\n}", call)
}

// renderContext renders the statements that record o's namespace ID and archetype in the context
// of the rest of its case. ctx is redeclared in the case's scope, so neither leaks to the next
// object in the visit.
func renderContext(t reflect.Type, wm walkMessage) ([]string, error) {
	var stmts []string
	declare := ":="
	if wm.namespace {
		get, err := getterCall(t, wm.desc, namespaceIDField)
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, fmt.Sprintf("ctx %s WithNamespaceID(ctx, %s)", declare, get))
		declare = "="
	}
	if wm.archetype {
		// AdminService requests pair archetype_id with an archetype name, and there 0 only
		// means workflow when the name is empty too. withExecutionArchetypeID would get that
		// wrong, so such a message needs a decision before it can record its archetype.
		if wm.desc.Fields().ByName(archetypeNameField) != nil {
			return nil, fmt.Errorf("%s has both %s and %s; decide what an archetype_id of 0 means for it",
				wm.desc.FullName(), archetypeIDField, archetypeNameField)
		}
		get, err := getterCall(t, wm.desc, archetypeIDField)
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, fmt.Sprintf("ctx %s withExecutionArchetypeID(ctx, %s)", declare, get))
	}
	return stmts, nil
}

// renderField renders the statement that visits one field of o, whose Go type is t.
func renderField(t reflect.Type, wf walkField) (string, error) {
	fd := wf.desc
	goName := goCamelCase(string(fd.Name()))
	getter := "Get" + goName
	if _, ok := t.MethodByName(getter); !ok {
		return "", fmt.Errorf("go type %s of %s has no getter %s for field %s",
			t, fd.ContainingMessage().FullName(), getter, fd.Name())
	}
	get := "o." + getter + "()"
	field := fmt.Sprintf("p.field(%q, %q)", goName, fd.FullName())

	switch wf.action {
	case actionHook:
		return checkErr(fmt.Sprintf("w.%s(ctx, %s, %s)", wf.hook, field, get)), nil
	case actionOpaqueRaw:
		return checkErr(fmt.Sprintf("w.opaque(ctx, %s, %s)", field, get)), nil
	default:
		stmt, err := renderElements(fd, wf.action, get, field)
		if err != nil || !wf.searchAttributes {
			return stmt, err
		}
		return fmt.Sprintf("if !w.skipSearchAttributes() {\n%s\n}", stmt), nil
	}
}

// renderElements renders a visit of each element of a map, list, or singular field. get is the
// getter call and field the path of the field.
func renderElements(fd protoreflect.FieldDescriptor, action fieldAction, get, field string) (string, error) {
	callFmt, ok := actionCalls[action]
	if !ok {
		return "", fmt.Errorf("field %s has unexpected action %d", fd.FullName(), action)
	}
	switch {
	case fd.IsMap():
		call := fmt.Sprintf(callFmt, field+".key(k)", "v")
		return fmt.Sprintf("for k, v := range %s {\n%s\n}", get, checkErr(call)), nil
	case fd.IsList():
		call := fmt.Sprintf(callFmt, field+".index(i)", "v")
		return fmt.Sprintf("for i, v := range %s {\n%s\n}", get, checkErr(call)), nil
	default:
		call := fmt.Sprintf(callFmt, field, "v")
		return fmt.Sprintf("if v := %s; v != nil {\n%s\n}", get, checkErr(call)), nil
	}
}
