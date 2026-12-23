package lanes

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"os/exec"
	"slices"
	"strings"
)

// GoList returns the import paths that match the given patterns under the lane's tags.
func GoList(ctx context.Context, tags, patterns []string) (string, error) {
	if len(patterns) == 0 {
		return "", nil
	}
	args := []string{"list"}
	if len(tags) != 0 {
		args = append(args, "-tags", strings.Join(tags, ","))
	}
	cmd := exec.CommandContext(ctx, "go", append(args, patterns...)...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("go list %v: %w\n%s", patterns, err, stderr.String())
	}
	return string(out), nil
}

// PackageList returns the sorted set of included import paths after removing the excluded paths.
func PackageList(included, excluded string) []string {
	packages := make(map[string]bool)
	for pkg := range strings.FieldsSeq(included) {
		packages[pkg] = true
	}
	for pkg := range strings.FieldsSeq(excluded) {
		delete(packages, pkg)
	}
	return slices.Sorted(maps.Keys(packages))
}
