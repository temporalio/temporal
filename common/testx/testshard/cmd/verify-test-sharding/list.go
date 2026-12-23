package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"go.temporal.io/testx/testshard"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type unitLister func(ctx context.Context, lane lanes.Lane, configFile string, timeout time.Duration) (map[string]map[string]bool, error)

func listUnits(ctx context.Context, lane lanes.Lane, configFile string, timeout time.Duration) (map[string]map[string]bool, error) {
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
	defer os.RemoveAll(dir)
	listFile := filepath.Join(dir, "units.tsv")
	if err := os.WriteFile(listFile, nil, 0o600); err != nil {
		return nil, fmt.Errorf("creating sharding unit list: %w", err)
	}
	included, err := lanes.GoList(ctx, lane.Tags, lane.Packages)
	if err != nil {
		return nil, err
	}
	excluded, err := lanes.GoList(ctx, lane.Tags, lane.Exclude)
	if err != nil {
		return nil, err
	}
	for i, pkg := range lanes.PackageList(included, excluded) {
		binary := filepath.Join(dir, fmt.Sprintf("%d.test", i))
		if err := listPackageUnits(ctx, pkg, lane.Tags, binary, listFile, configFile, timeout); err != nil {
			return nil, err
		}
	}
	return lanes.ReadUnits(listFile)
}

func listPackageUnits(ctx context.Context, pkg string, tags []string, binary, listFile, configFile string, timeout time.Duration) error {
	build := exec.CommandContext(ctx, "go", testBuildArgs(pkg, tags, binary)...)
	if output, err := build.CombinedOutput(); err != nil {
		return fmt.Errorf("building test binary for package %q: %w\n%s", pkg, err, output)
	}
	if _, err := os.Stat(binary); errors.Is(err, fs.ErrNotExist) {
		// go test -c leaves no binary for a package without tests.
		return nil
	}
	defer os.Remove(binary)

	list := exec.CommandContext(ctx, "go", packageDirArgs(pkg, tags)...)
	var stderr bytes.Buffer
	list.Stderr = &stderr
	dir, err := list.Output()
	if err != nil {
		return fmt.Errorf("finding test directory for package %q: %w\n%s%s", pkg, err, dir, stderr.Bytes())
	}

	run := exec.CommandContext(ctx, binary, "-test.timeout="+timeout.String())
	run.Dir = strings.TrimSuffix(string(dir), "\n")
	run.Env = listEnv(run.Environ(), listFile, configFile)
	if output, err := run.CombinedOutput(); err != nil {
		return fmt.Errorf("listing sharding units for package %q: %w\n%s", pkg, err, output)
	}
	return nil
}

func testBuildArgs(pkg string, tags []string, binary string) []string {
	args := appendBuildTags([]string{"test", "-c"}, tags)
	return append(args, "-o", binary, pkg)
}

func packageDirArgs(pkg string, tags []string) []string {
	args := appendBuildTags([]string{"list"}, tags)
	return append(args, "-f", "{{.Dir}}", pkg)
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
			continue
		}
		child = append(child, entry)
	}
	return append(child, testshard.ListFileEnv+"="+listFile, lanes.ConfigFileEnv+"="+configFile)
}
