// Command genproxy generates the payload visitor package go.temporal.io/server/proxy.
package main

import (
	"bytes"
	"flag"
	"go/format"
	"os"
	"path/filepath"

	"go.temporal.io/server/cmd/tools/codegen"
)

func main() {
	outFlag := flag.String("out", ".", "output directory")
	flag.Parse()

	generateChasmSchema(*outFlag)
	generateVisitor(*outFlag)
	generateService(*outFlag)
}

// writeFormatted executes tmpl with data, gofmts the result, and writes it to
// outDir/<name>_gen.go.
func writeFormatted(tmpl string, data any, outDir, name string) {
	var buf bytes.Buffer
	codegen.FatalIfErr(codegen.GenerateTemplateToWriter(tmpl, data, &buf))

	src, err := format.Source(buf.Bytes())
	if err != nil {
		codegen.Fatalf("formatting generated %s: %v\n%s", name, err, buf.String())
	}
	codegen.FatalIfErr(os.WriteFile(filepath.Join(outDir, name+"_gen.go"), src, 0o644)) //nolint:gosec // generated source
}
