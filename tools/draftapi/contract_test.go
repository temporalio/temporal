package draftapi

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	_ "go.temporal.io/api/errordetails/v1"
	_ "go.temporal.io/api/operatorservice/v1"
	protometapb "go.temporal.io/api/protometa/v1"
	_ "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/draft/testfixture"
	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/checker"
	"golang.org/x/tools/go/packages"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

// TestAPIContract checks that named Go references agree with the linked descriptors.
// It covers messages, fields, oneofs, enums, services, and RPCs.
func TestAPIContract(t *testing.T) {
	source, expected := apiContractSource(t)

	serverRoot, err := filepath.Abs("../..")
	require.NoError(t, err)
	cfg := &packages.Config{
		Context:    t.Context(),
		Dir:        serverRoot,
		BuildFlags: []string{"-tags", "test_dep"},
		Mode:       packages.NeedModule,
	}
	server, err := packages.Load(cfg, "./tools/draftapi")
	require.NoError(t, err)
	require.Len(t, server, 1)
	require.Empty(t, server[0].Errors)
	require.NotNil(t, server[0].Module)

	// Use an API import path so the analyzer inspects the fixture alongside the real API.
	fixtureDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(fixtureDir, "go.mod"), []byte("module "+contractFixtureImport+"\n"), 0600))
	workFile := filepath.Join(t.TempDir(), "go.work")
	work := fmt.Sprintf("go %s\nuse %q\nuse %q\n", server[0].Module.GoVersion, serverRoot, fixtureDir)
	require.NoError(t, os.WriteFile(workFile, []byte(work), 0600))

	contractDir := filepath.Join(serverRoot, "tools/draftapi/testdata/contract")
	cfg.Mode = packages.LoadAllSyntax
	cfg.Env = append(os.Environ(), "GOWORK="+workFile)
	cfg.Overlay = map[string][]byte{filepath.Join(contractDir, "contract.go"): []byte(source)}
	for _, name := range []string{"filter.pb.go", "filter_grpc.pb.go"} {
		contents, err := os.ReadFile(filepath.Join(serverRoot, "common/draft/testfixture", name))
		require.NoError(t, err)
		cfg.Overlay[filepath.Join(fixtureDir, name)] = contents
	}
	pkgs, err := packages.Load(cfg, "./tools/draftapi/testdata/contract")
	require.NoError(t, err)
	require.Len(t, pkgs, 1)
	require.Zero(t, packages.PrintErrors(pkgs))

	graph, err := checker.Analyze([]*analysis.Analyzer{Analyzer}, pkgs, nil)
	require.NoError(t, err)
	root := graph.Roots[0]
	require.NoError(t, root.Err)

	actual := map[int]string{}
	for _, diagnostic := range root.Diagnostics {
		pos := root.Package.Fset.Position(diagnostic.Pos)
		_, details, ok := strings.Cut(diagnostic.Message, " (")
		require.True(t, ok, "%s: %s", pos, diagnostic.Message)
		feature, _, ok := strings.Cut(details, "); acknowledge with ")
		require.True(t, ok && feature != "", "%s: %s", pos, diagnostic.Message)
		require.NotContains(t, actual, pos.Line, "%s: multiple diagnostics for one reference", pos)
		actual[pos.Line] = feature
	}
	lines := strings.Split(source, "\n")
	reportedOrExpected := maps.Clone(expected)
	maps.Copy(reportedOrExpected, actual)
	for _, line := range slices.Sorted(maps.Keys(reportedOrExpected)) {
		if expected[line] != actual[line] {
			t.Errorf("contract.go:%d %s: want draft features %v, got %v", line, strings.TrimSpace(lines[line-1]), expected[line], actual[line])
		}
	}
	require.True(t, slices.ContainsFunc(root.AllPackageFacts(), func(fact analysis.PackageFact) bool {
		return fact.Package.Path() == "go.temporal.io/api/protometa/v1"
	}), "missing draft schema facts from the linked API")
	require.NotEmpty(t, root.AllObjectFacts(), "missing draft object facts from API dependencies")
}

const contractFixtureImport = "go.temporal.io/api/drafttest"

// apiContractSource generates the referencing package and the feature expected per line.
func apiContractSource(t *testing.T) (string, map[int]string) {
	t.Helper()
	aliases := map[string]string{}
	fixturePkg := reflect.TypeFor[testfixture.Message]().PkgPath()
	alias := func(pkgPath string) string {
		if pkgPath == fixturePkg {
			pkgPath = contractFixtureImport
		}
		if aliases[pkgPath] == "" {
			aliases[pkgPath] = fmt.Sprintf("p%d", len(aliases))
		}
		return aliases[pkgPath]
	}
	type entry struct {
		code    string
		feature string
	}
	var body []entry
	add := func(code string, descriptors ...protoreflect.Descriptor) {
		var feature string
		if len(descriptors) > 0 {
			feature = contractFeature(descriptors[0])
		}
		body = append(body, entry{code, feature})
	}
	visitEnums := func(enums protoreflect.EnumDescriptors) {
		for i := 0; i < enums.Len(); i++ {
			enum := enums.Get(i)
			typ, err := protoregistry.GlobalTypes.FindEnumByName(enum.FullName())
			require.NoError(t, err)
			goType := reflect.TypeOf(typ.New(0))
			pkg := alias(goType.PkgPath())
			add(fmt.Sprintf("var _ %s.%s", pkg, goType.Name()), enum)
			var prefix string
			if parent, ok := enum.Parent().(protoreflect.MessageDescriptor); ok {
				prefix = goMessageType(t, parent).Name() + "_"
			} else if goType.PkgPath() == fixturePkg {
				// The API module removes the type prefix from top-level enum values.
				prefix = goType.Name() + "_"
			}
			for j := 0; j < enum.Values().Len(); j++ {
				value := enum.Values().Get(j)
				add(fmt.Sprintf("var _ = %s.%s%s", pkg, prefix, value.Name()), value)
			}
		}
	}
	var visitMessages func(protoreflect.MessageDescriptors)
	visitMessages = func(messages protoreflect.MessageDescriptors) {
		for i := 0; i < messages.Len(); i++ {
			message := messages.Get(i)
			visitMessages(message.Messages())
			visitEnums(message.Enums())
			if message.IsMapEntry() {
				continue
			}
			goType := goMessageType(t, message)
			pkg := alias(goType.PkgPath())
			add("func _() {")
			add(fmt.Sprintf("	var m *%s.%s", pkg, goType.Name()), message)
			add("	_ = m")
			for j := 0; j < message.Oneofs().Len(); j++ {
				oneof := message.Oneofs().Get(j)
				if !oneof.IsSynthetic() {
					add(fmt.Sprintf("	_ = m.Get%s()", generatedOneofField(t, goType, oneof).Name), oneof)
				}
			}
			for j := 0; j < message.Fields().Len(); j++ {
				field := message.Fields().Get(j)
				fieldOwner := goType
				if oneof := field.ContainingOneof(); oneof != nil && !oneof.IsSynthetic() {
					fieldOwner = oneofWrapperType(t, goType, field)
				}
				add(fmt.Sprintf("	_ = m.Get%s()", generatedFieldName(t, fieldOwner, field)), field)
				if fieldOwner != goType {
					add(fmt.Sprintf("	_ = %s.%s{}", pkg, fieldOwner.Name()), field)
				}
			}
			add("}")
		}
	}
	visitServices := func(services protoreflect.ServiceDescriptors) {
		for i := 0; i < services.Len(); i++ {
			service := services.Get(i)
			name := string(service.Name())
			file := service.ParentFile()
			pkgPath, _, _ := strings.Cut(file.Options().(*descriptorpb.FileOptions).GetGoPackage(), ";")
			pkg := alias(pkgPath)
			for _, serviceType := range []string{name + "Client", name + "Server", "Unimplemented" + name + "Server", "Unsafe" + name + "Server"} {
				add(fmt.Sprintf("var _ %s.%s", pkg, serviceType), service)
			}
			for _, symbol := range []string{"New" + name + "Client", "Register" + name + "Server", name + "_ServiceDesc"} {
				add(fmt.Sprintf("var _ = %s.%s", pkg, symbol), service)
			}
			add("func _() {")
			add(fmt.Sprintf("	var client %s.%sClient", pkg, name), service)
			add(fmt.Sprintf("	var server %s.%sServer", pkg, name), service)
			add(fmt.Sprintf("	var unimplemented %s.Unimplemented%sServer", pkg, name), service)
			for j := 0; j < service.Methods().Len(); j++ {
				method := service.Methods().Get(j)
				methodName := string(method.Name())
				add(fmt.Sprintf("	_ = %s.%s_%s_FullMethodName", pkg, name, methodName), method)
				add(fmt.Sprintf("	_ = client.%s", methodName), method)
				add(fmt.Sprintf("	_ = server.%s", methodName), method)
				add(fmt.Sprintf("	_ = unimplemented.%s", methodName), method)
			}
			add("\t_, _, _ = client, server, unimplemented")
			add("}")
		}
	}
	protoregistry.GlobalFiles.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		if strings.HasPrefix(string(file.Package()), "temporal.api.") {
			visitMessages(file.Messages())
			visitEnums(file.Enums())
			visitServices(file.Services())
		}
		return true
	})
	require.NotEmpty(t, body)

	var b strings.Builder
	b.WriteString("package contract\n\nimport (\n")
	for _, pkgPath := range slices.Sorted(maps.Keys(aliases)) {
		fmt.Fprintf(&b, "\t%s %q\n", aliases[pkgPath], pkgPath)
	}
	b.WriteString(")\n\n")
	line := strings.Count(b.String(), "\n") + 1
	expected := map[int]string{}
	for _, e := range body {
		b.WriteString(e.code + "\n")
		if e.feature != "" {
			expected[line] = e.feature
		}
		line++
	}
	return b.String(), expected
}

// contractFeature reads all permitted annotations and follows declaration containment.
func contractFeature(d protoreflect.Descriptor) string {
	var option protoreflect.ExtensionType
	parent := d.Parent()
	switch d := d.(type) {
	case protoreflect.MessageDescriptor:
		option = protometapb.E_DraftMessage
	case protoreflect.FieldDescriptor:
		option = protometapb.E_Draft
		if oneof := d.ContainingOneof(); oneof != nil && !oneof.IsSynthetic() {
			parent = oneof
		}
	case protoreflect.EnumDescriptor:
		option = protometapb.E_DraftEnum
	case protoreflect.EnumValueDescriptor:
		option = protometapb.E_DraftEnumValue
	case protoreflect.OneofDescriptor:
		option = protometapb.E_DraftOneof
	case protoreflect.ServiceDescriptor:
		option = protometapb.E_DraftService
	case protoreflect.MethodDescriptor:
		option = protometapb.E_DraftMethod
	default:
		return ""
	}
	if feature, _ := proto.GetExtension(d.Options(), option).(string); feature != "" {
		return feature
	}
	return contractFeature(parent)
}

func goMessageType(t *testing.T, message protoreflect.MessageDescriptor) reflect.Type {
	t.Helper()
	messageType, err := protoregistry.GlobalTypes.FindMessageByName(message.FullName())
	require.NoError(t, err)
	return reflect.TypeOf(messageType.Zero().Interface()).Elem()
}

// oneofWrapperType reads the concrete wrapper type assigned by the generated message.
func oneofWrapperType(t *testing.T, goType reflect.Type, field protoreflect.FieldDescriptor) reflect.Type {
	t.Helper()
	value := reflect.New(goType)
	message := value.Interface().(proto.Message).ProtoReflect()
	message.Set(field, message.NewField(field))
	member := generatedOneofField(t, goType, field.ContainingOneof())
	return value.Elem().FieldByIndex(member.Index).Elem().Type().Elem()
}

func generatedFieldName(t *testing.T, goType reflect.Type, field protoreflect.FieldDescriptor) string {
	t.Helper()
	number := strconv.Itoa(int(field.Number()))
	for member := range goType.Fields() {
		tag := strings.SplitN(member.Tag.Get("protobuf"), ",", 3)
		if len(tag) > 1 && tag[1] == number {
			return member.Name
		}
	}
	t.Fatalf("no generated field for %s", field.FullName())
	return ""
}

func generatedOneofField(t *testing.T, goType reflect.Type, oneof protoreflect.OneofDescriptor) reflect.StructField {
	t.Helper()
	for member := range goType.Fields() {
		if member.Tag.Get("protobuf_oneof") == string(oneof.Name()) {
			return member
		}
	}
	t.Fatalf("no generated oneof for %s", oneof.FullName())
	return reflect.StructField{}
}
