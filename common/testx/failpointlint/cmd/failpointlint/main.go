package main

import (
	"go.temporal.io/testx/failpointlint"
	"golang.org/x/tools/go/analysis/singlechecker"
)

func main() {
	singlechecker.Main(failpointlint.Analyzer)
}
