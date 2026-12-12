package main

import (
	_ "embed"
	"fmt"
	"slices"

	"go.temporal.io/server/cmd/tools/codegen"
	"google.golang.org/protobuf/reflect/protoreflect"
)

//go:embed service.tmpl
var serviceTemplate string

const adminServicePkg = "go.temporal.io/server/api/adminservice/v1"

// serviceReserved are identifiers the generated file uses, which import aliases must not shadow
// or be shadowed by.
var serviceReserved = []string{
	"context", "io", "adminServiceProxyServer", "AdminServiceProxyOptions", "NewAdminServiceProxyServer",
	"s", "ctx", "cancel", "server", "client", "errs", "err", "in", "in0", "out", "streamResult",
}

// serviceMethod is one RPC of the generated proxy. In and Out are the request and response
// types as Go expressions.
type serviceMethod struct {
	Name string
	In   string
	Out  string
}

// serviceData is the input to service.tmpl.
type serviceData struct {
	Imports []importSpec
	// ServicePkg is the alias of the AdminService package.
	ServicePkg string
	Unary      []serviceMethod
	Bidi       []serviceMethod
}

// generateService writes service_gen.go to outDir.
func generateService(outDir string) {
	methods, err := adminServiceMethods()
	codegen.FatalIfErr(err)
	data, err := renderService(methods)
	codegen.FatalIfErr(err)
	writeFormatted(serviceTemplate, data, outDir, "service")
}

// renderService renders the template input for the methods of the AdminService. It fails on
// client-only and server-only streaming methods, which the template does not support.
func renderService(methods protoreflect.MethodDescriptors) (serviceData, error) {
	pathSet := map[string]struct{}{adminServicePkg: {}}
	for i := range methods.Len() {
		md := methods.Get(i)
		for _, m := range []protoreflect.MessageDescriptor{md.Input(), md.Output()} {
			t, err := goTypeOf(m)
			if err != nil {
				return serviceData{}, err
			}
			pathSet[t.Elem().PkgPath()] = struct{}{}
		}
	}
	paths := make([]string, 0, len(pathSet))
	for p := range pathSet {
		paths = append(paths, p)
	}
	slices.Sort(paths)
	aliases := importAliases(paths, serviceReserved...)

	data := serviceData{ServicePkg: aliases[adminServicePkg]}
	for _, p := range paths {
		data.Imports = append(data.Imports, importSpec{Alias: aliases[p], Path: p})
	}
	for i := range methods.Len() {
		md := methods.Get(i)
		in, err := goTypeOf(md.Input())
		if err != nil {
			return serviceData{}, err
		}
		out, err := goTypeOf(md.Output())
		if err != nil {
			return serviceData{}, err
		}
		m := serviceMethod{
			Name: string(md.Name()),
			In:   "*" + aliases[in.Elem().PkgPath()] + "." + in.Elem().Name(),
			Out:  "*" + aliases[out.Elem().PkgPath()] + "." + out.Elem().Name(),
		}
		switch {
		case !md.IsStreamingClient() && !md.IsStreamingServer():
			data.Unary = append(data.Unary, m)
		case md.IsStreamingClient() && md.IsStreamingServer():
			data.Bidi = append(data.Bidi, m)
		default:
			return serviceData{}, fmt.Errorf(
				"method %s is client-only or server-only streaming, which service.tmpl does not support",
				md.FullName())
		}
	}
	return data, nil
}
