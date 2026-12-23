package discover

import (
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"go.temporal.io/testx/testshard"
	"go.temporal.io/testx/testshard/internal/lanes"
)

// DefaultTimeout is the test timeout for each list-mode binary.
const DefaultTimeout = 10 * time.Second

// UnitLister runs list mode for packages whose participation value is true.
type UnitLister func(ctx context.Context, participates map[string]bool, tags []string, configFile string, timeout time.Duration) (map[string]map[string]bool, error)

// ListUnits runs only participating test binaries and reads their shared list file.
func ListUnits(ctx context.Context, participates map[string]bool, tags []string, configFile string, timeout time.Duration) (map[string]map[string]bool, error) {
	var packages []string
	for _, pkg := range slices.Sorted(maps.Keys(participates)) {
		if participates[pkg] {
			packages = append(packages, pkg)
		}
	}
	if len(packages) == 0 {
		return nil, nil
	}
	configFile, err := filepath.Abs(configFile)
	if err != nil {
		return nil, fmt.Errorf("resolving test sharding manifest path: %w", err)
	}
	tempRoot, err := filepath.Abs(os.TempDir())
	if err != nil {
		return nil, fmt.Errorf("resolving temporary directory path: %w", err)
	}
	dir, err := os.MkdirTemp(tempRoot, "testshard-list-")
	if err != nil {
		return nil, fmt.Errorf("creating list-mode temporary directory: %w", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	listFile := filepath.Join(dir, "units.tsv")
	if err := os.WriteFile(listFile, nil, 0o600); err != nil {
		return nil, fmt.Errorf("creating sharding unit list: %w", err)
	}

	// Disable the result cache because list mode must write the units on every run.
	args := appendBuildTags([]string{"test", "-count=1", "-timeout", timeout.String()}, tags)
	run := exec.CommandContext(ctx, "go", append(args, packages...)...)
	run.Env = listEnv(run.Environ(), listFile, configFile)
	if output, err := run.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("listing sharding units: %w\n%s", err, output)
	}
	return lanes.ReadUnits(listFile)
}

func appendBuildTags(args, tags []string) []string {
	if len(tags) == 0 {
		return args
	}
	return append(args, "-tags", strings.Join(tags, ","))
}

func listEnv(env []string, listFile, configFile string) []string {
	child := make([]string, 0, len(env)+2)
	for _, entry := range env {
		key, _, _ := strings.Cut(entry, "=")
		switch key {
		case "TESTSHARD_COUNT", "TESTSHARD_INDEX", testshard.ListFileEnv, lanes.ConfigFileEnv:
		default:
			child = append(child, entry)
		}
	}
	return append(child, testshard.ListFileEnv+"="+listFile, lanes.ConfigFileEnv+"="+configFile)
}
