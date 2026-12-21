package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"time"

	"go.temporal.io/testx/github"
	"go.temporal.io/testx/junit"
	"go.temporal.io/testx/testshard/internal/lanes"
)

const maxProblemsPerVariant = 50

var errVerification = errors.New("test sharding verification failed")

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	err := run(ctx, os.Args[1:], os.Stdout, listUnits)
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != errVerification {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(1)
}

func run(ctx context.Context, args []string, output io.Writer, list unitLister) error {
	flags := flag.NewFlagSet("verify-test-sharding", flag.ContinueOnError)
	file := flags.String("file", cmp.Or(os.Getenv(lanes.ConfigFileEnv), lanes.DefaultConfigFile), "Test sharding configuration file")
	laneName := flags.String("lane", "", "Lane to verify (required)")
	expectedFile := flags.String("expected", "", "Read expected sharding units from this file and skip the dry run")
	listOnly := flags.Bool("list-only", false, "Print the expected unit count and exit before checking shard reports")
	listTimeout := flags.Duration("list-timeout", 10*time.Second, "Test timeout for each package's list-mode run. Keep the budget small so expensive setup stays after SkipUnlessInTestShard. A timeout panic names the tests that were still running.")
	runID := flags.String("run", os.Getenv("GITHUB_RUN_ID"), "GitHub Actions run ID (default: GITHUB_RUN_ID)")
	pattern := flags.String("artifact-pattern", "", "Glob matching artifacts containing JUnit XML (default: junit-xml--*shard*--<lane>-test)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *laneName == "" {
		return errors.New("-lane is required")
	}
	config, err := lanes.ReadConfig(*file)
	if err != nil {
		return err
	}
	lane, ok := config.Lanes[*laneName]
	if !ok {
		return fmt.Errorf("unknown lane %q in %s", *laneName, *file)
	}
	var expected map[string]map[string]bool
	if *expectedFile != "" {
		expected, err = lanes.ReadUnits(*expectedFile)
		if err != nil {
			return fmt.Errorf("reading -expected: %w", err)
		}
	} else {
		if *listTimeout <= 0 {
			return errors.New("-list-timeout must be positive")
		}
		expected, err = list(ctx, lane, *file, *listTimeout)
		if err != nil {
			return err
		}
	}
	if *listOnly {
		count := 0
		for _, pkg := range lane.Packages {
			count += len(expected[pkg])
		}
		_, err := fmt.Fprintf(output, "%s: %d sharding units\n", *laneName, count)
		return err
	}
	if flags.NArg() == 0 {
		return verifyRun(ctx, output, *runID, cmp.Or(*pattern, lanes.ArtifactPattern(*laneName)), lane.Packages, expected)
	}
	reports, err := readDirectories(flags.Args())
	if err != nil {
		return err
	}
	return printVerification(output, "offline", reports, lane.Packages, expected)
}

func readDirectories(dirs []string) ([]shardReport, error) {
	reports := make([]shardReport, 0, len(dirs))
	for _, dir := range dirs {
		var paths []string
		err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if path == dir && !entry.IsDir() {
				return fmt.Errorf("%q is not a directory", dir)
			}
			if entry.Type().IsRegular() && github.IsXML(path) {
				paths = append(paths, path)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		report, err := readShardReport(dir, paths)
		if err != nil {
			return nil, err
		}
		reports = append(reports, report)
	}
	return reports, nil
}

func readShardReport(name string, paths []string) (shardReport, error) {
	shard := shardReport{name: name}
	for _, path := range paths {
		report, err := junit.Read(path)
		if err != nil {
			return shardReport{}, fmt.Errorf("shard %q, reading %s: %w", name, path, err)
		}
		shard.reports = append(shard.reports, report)
	}
	return shard, nil
}

func printVerification(output io.Writer, variant string, reports []shardReport, packages []string, expected map[string]map[string]bool) error {
	units, problems := verify(reports, packages, expected)
	if len(problems) == 0 {
		_, _ = fmt.Fprintf(output, "%s: OK (%d shards, %d units checked)\n", variant, len(reports), units)
		return nil
	}
	_, _ = fmt.Fprintf(output, "%s:\n", variant)
	for _, problem := range problems[:min(len(problems), maxProblemsPerVariant)] {
		_, _ = fmt.Fprintf(output, "  %s\n", problem)
	}
	if remaining := len(problems) - maxProblemsPerVariant; remaining > 0 {
		_, _ = fmt.Fprintf(output, "  ... and %d more\n", remaining)
	}
	return errVerification
}
