package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"

	"go.temporal.io/testx/testshard/internal/discover"
	"go.temporal.io/testx/testshard/internal/lanes"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr, discover.GoList))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer, goList discover.PackageLister) int {
	flags := flag.NewFlagSet("list-shard-packages", flag.ContinueOnError)
	flags.SetOutput(stderr)
	file := flags.String("file", cmp.Or(os.Getenv(lanes.ConfigFileEnv), lanes.DefaultConfigFile), "Test sharding manifest")
	laneName := flags.String("lane", "", "Lane to list (required)")
	indexFlag := flags.String("index", os.Getenv("TESTSHARD_INDEX"), "Zero-based shard index (default: TESTSHARD_INDEX)")
	countFlag := flags.String("count", os.Getenv("TESTSHARD_COUNT"), "Shard count (default: TESTSHARD_COUNT)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	index, indexErr := strconv.Atoi(*indexFlag)
	count, countErr := strconv.Atoi(*countFlag)
	if *laneName == "" || flags.NArg() != 0 || indexErr != nil || countErr != nil || index < 0 || index >= count {
		_, _ = fmt.Fprintln(stderr, "specify -lane and an index in [0, count) using flags or TESTSHARD_INDEX and TESTSHARD_COUNT")
		return 2
	}
	config, err := lanes.ReadConfig(*file)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	if _, ok := config.Lanes[*laneName]; !ok {
		_, _ = fmt.Fprintf(stderr, "unknown lane %q in %s\n", *laneName, *file)
		return 2
	}
	return printPackages(ctx, stdout, stderr, config, *laneName, *file, index, count, goList)
}

func printPackages(ctx context.Context, stdout, stderr io.Writer, config lanes.Config, name, file string, index, count int, goList discover.PackageLister) int {
	lane := config.Lanes[name]
	resolved, err := discover.Packages(ctx, lane, goList)
	if err == nil && lane.Split == lanes.SplitAll {
		_, err = discover.Participation(ctx, lane, resolved)
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	plan, notice, err := lanes.LoadPlan(name, lane, file, count)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	if notice != "" {
		_, _ = fmt.Fprintln(stderr, notice)
	}
	packages := shardPackages(resolved, plan, index)
	if len(packages) == 0 {
		_, _ = fmt.Fprintf(stderr, "lane %q has no packages on shard %d of %d (zero-based index)\n", name, index, count)
		return 3
	}
	for _, pkg := range packages {
		if _, err := config.LaneForPackage(pkg); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
	}
	for _, pkg := range packages {
		if _, err := fmt.Fprintln(stdout, pkg); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
	}
	return 0
}

func shardPackages(resolved []string, plan *lanes.Plan, index int) []string {
	var packages []string
	for _, pkg := range resolved {
		if plan.RunsPackage(index, pkg) {
			packages = append(packages, pkg)
		}
	}
	return packages
}
