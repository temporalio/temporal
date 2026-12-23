// Package discover resolves lane packages and lists their sharding units.
package discover

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"os/exec"
	"slices"
	"strings"

	"go.temporal.io/testx/testshard/internal/lanes"
)

// PackageLister runs go list for the given tags and patterns.
type PackageLister func(context.Context, []string, []string) (string, error)

// GoList returns the matching import paths with their internal and external test file counts.
func GoList(ctx context.Context, tags, patterns []string) (string, error) {
	if len(patterns) == 0 {
		return "", nil
	}
	args := appendBuildTags([]string{"list"}, tags)
	args = append(args, "-f", "{{.ImportPath}}|{{len .TestGoFiles}}|{{len .XTestGoFiles}}")
	return goList(ctx, args, patterns)
}

func goList(ctx context.Context, args, patterns []string) (string, error) {
	cmd := exec.CommandContext(ctx, "go", append(args, patterns...)...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("go list %v: %w\n%s", patterns, err, stderr.String())
	}
	return string(out), nil
}

// Packages returns the sorted set of included packages with tests after removing excluded paths.
func Packages(ctx context.Context, lane lanes.Lane, list PackageLister) ([]string, error) {
	included, err := list(ctx, lane.Tags, lane.Packages)
	if err != nil {
		return nil, err
	}
	excluded, err := list(ctx, lane.Tags, lane.Exclude)
	if err != nil {
		return nil, err
	}
	packages := make(map[string]bool)
	for row := range strings.FieldsSeq(included) {
		pkg, counts, ok := strings.Cut(row, "|")
		if !ok {
			return nil, fmt.Errorf("invalid go list output %q", row)
		}
		if counts != "0|0" {
			packages[pkg] = true
		}
	}
	for row := range strings.FieldsSeq(excluded) {
		pkg, _, _ := strings.Cut(row, "|")
		delete(packages, pkg)
	}
	return slices.Sorted(maps.Keys(packages)), nil
}

// Inspect reports which of the lane's test binaries depend on testshard.
func Inspect(ctx context.Context, lane lanes.Lane) (map[string]bool, error) {
	packages, err := Packages(ctx, lane, GoList)
	if err != nil {
		return nil, err
	}
	return Participation(ctx, lane, packages)
}

// Participation checks whether the given packages with tests use testshard.
func Participation(ctx context.Context, lane lanes.Lane, packages []string) (map[string]bool, error) {
	participates := make(map[string]bool, len(packages))
	if len(packages) == 0 {
		return participates, nil
	}
	// The synthetic main package has the full dependency list for the test binary,
	// including dependencies introduced by external tests.
	args := appendBuildTags([]string{"list", "-test"}, lane.Tags)
	args = append(args, "-f", `{{if eq .Name "main"}}{{.ImportPath}}|{{join .Deps " "}}{{end}}`)
	output, err := goList(ctx, args, packages)
	if err != nil {
		return nil, err
	}
	deps := make(map[string]string)
	for line := range strings.Lines(output) {
		path, imports, _ := strings.Cut(strings.TrimSpace(line), "|")
		deps[path] = imports
	}
	for _, pkg := range packages {
		participates[pkg] = slices.Contains(strings.Fields(deps[pkg+".test"]), "go.temporal.io/testx/testshard")
	}
	return participates, CheckSplitAll(lane.Split, participates)
}

// CheckSplitAll rejects packages that cannot honor a lane-wide split.
func CheckSplitAll(mode lanes.SplitMode, participates map[string]bool) error {
	if mode == lanes.SplitAll {
		for _, pkg := range slices.Sorted(maps.Keys(participates)) {
			if !participates[pkg] {
				return fmt.Errorf("package %s cannot be split: its tests do not use testshard", pkg)
			}
		}
	}
	return nil
}
