package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"maps"
	"math"
	"os"
	"os/signal"
	"path"
	"slices"
	"time"

	"go.temporal.io/testx/github"
	"go.temporal.io/testx/testshard/internal/discover"
	"go.temporal.io/testx/testshard/internal/lanes"
)

// minImprovement is the minimum relative improvement of the busiest shard that replaces the timings.
const minImprovement = 0.05

// defaultSplitMinShare is the minimum fraction of ideal shard load that warrants splitting a package.
const defaultSplitMinShare = 0.25

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("optimize-test-sharding", flag.ContinueOnError)
	file := flags.String("file", cmp.Or(os.Getenv(lanes.ConfigFileEnv), lanes.DefaultConfigFile), "Test sharding configuration file")
	workflow := flags.String("workflow", "", "GitHub Actions workflow name or file")
	pattern := flags.String("artifact-pattern", "", "Glob matching artifacts containing JUnit XML (default: junit-xml--*shard*--<lane>-test)")
	laneName := flags.String("lane", "", "Optimize only this lane (default: every lane)")
	branch := flags.String("branch", "main", "Branch to sample (empty for any branch)")
	event := flags.String("event", "push", "Workflow event to sample")
	requireAllShards := flags.Bool("require-all-shards", false, "Require one matching artifact per shard in each sampled run")
	skipEmptyRuns := flags.Bool("skip-empty-runs", false, "Skip runs with no matching artifacts")
	variantWeight := flags.String("variant-weight", weightMax, "How to combine the durations of a unit across variants such as databases: max balances the slowest variant, mean the average one")
	minShare := flags.Float64("split-min-share", defaultSplitMinShare, "Minimum fraction of ideal shard load a package must reach to split in auto mode")
	days := flags.Int("days", 7, "Age limit for successful runs")
	runs := flags.Int("runs", 200, "Maximum number of successful runs")
	if err := flags.Parse(args); err != nil {
		return err
	}

	if *days < 1 || *runs < 1 {
		return errors.New("-days and -runs must be positive")
	}
	if !(*minShare >= 0 && *minShare < math.Inf(1)) {
		return errors.New("-split-min-share must be finite and non-negative")
	}
	combine, err := parseVariantWeight(*variantWeight)
	if err != nil {
		return err
	}
	if *workflow == "" {
		return errors.New("-workflow is required")
	}
	config, err := lanes.ReadConfig(*file)
	if err != nil {
		return err
	}
	laneNames, err := selectLanes(config, *laneName)
	if err != nil {
		return err
	}
	for _, name := range laneNames {
		artifactPattern := cmp.Or(*pattern, lanes.ArtifactPattern(name))
		if _, err := path.Match(artifactPattern, ""); err != nil {
			return fmt.Errorf("invalid artifact pattern %q: %w", artifactPattern, err)
		}
		if *pattern != "" {
			break
		}
	}
	created := ">=" + time.Now().UTC().AddDate(0, 0, -*days).Format(time.DateOnly)
	repo, err := github.CurrentRepository(ctx)
	if err != nil {
		return err
	}
	sampled, err := github.ListRuns(ctx, github.RunListOptions{
		Repo:     repo,
		Workflow: *workflow,
		Branch:   *branch,
		Event:    *event,
		Status:   "success",
		Created:  created,
		Limit:    *runs,
	})
	if err != nil {
		return err
	}
	if len(sampled) == 0 {
		return errors.New("no successful workflow runs in the sampling window")
	}
	timingsFile := lanes.TimingsPath(*file)
	current, err := lanes.ReadTimings(timingsFile)
	if err != nil {
		return err
	}
	updated, changed := configuredTimings(config, current)
	for _, name := range laneNames {
		timings, laneChanged, err := optimizeLane(ctx, repo, sampled, name, config.Lanes[name], current[name], laneOptions{
			pattern:          cmp.Or(*pattern, lanes.ArtifactPattern(name)),
			requireAllShards: *requireAllShards,
			skipEmptyRuns:    *skipEmptyRuns,
			combineVariants:  combine,
			configFile:       *file,
			minShare:         *minShare,
			list:             discover.ListUnits,
		})
		if err != nil {
			return fmt.Errorf("lane %q: %w", name, err)
		}
		if laneChanged {
			updated[name] = timings
			changed = true
		}
	}
	if changed {
		return lanes.WriteTimings(timingsFile, updated)
	}
	return nil
}

func configuredTimings(config lanes.Config, current map[string]lanes.Timings) (map[string]lanes.Timings, bool) {
	updated := make(map[string]lanes.Timings, len(config.Lanes))
	for name := range config.Lanes {
		if timings, ok := current[name]; ok {
			updated[name] = timings
		}
	}
	return updated, len(updated) != len(current)
}

type laneOptions struct {
	pattern          string
	requireAllShards bool
	skipEmptyRuns    bool
	combineVariants  variantCombiner
	configFile       string
	minShare         float64
	list             discover.UnitLister
}

func optimizeLane(ctx context.Context, repo string, runs []github.Run, name string, lane lanes.Lane, current lanes.Timings, opts laneOptions) (lanes.Timings, bool, error) {
	packages, err := discover.Inspect(ctx, lane)
	if err != nil {
		return nil, false, err
	}
	var units map[string]map[string]bool
	if lane.Split != lanes.SplitNone {
		units, err = opts.list(ctx, packages, lane.Tags, opts.configFile, discover.DefaultTimeout)
		if err != nil {
			return nil, false, err
		}
	}

	current = lane.FilterTimings(current)
	samples, shards, err := sampleRuns(ctx, repo, runs, name, lane.Split, current, packages, units, opts)
	if err != nil {
		return nil, false, err
	}
	observed := observedTimings(samples, median)
	candidate, err := candidateTimings(lane.Split, shards, packages, units, observed, opts.minShare)
	if err != nil {
		return nil, false, err
	}
	timings, changed := updateTimings(name, lane.Split, shards, current, candidate, observed)
	return timings, changed, nil
}

func sampleRuns(ctx context.Context, repo string, runs []github.Run, name string, mode lanes.SplitMode, current lanes.Timings, packages map[string]bool, listed map[string]map[string]bool, opts laneOptions) (map[testUnit][]float64, int, error) {
	samples := make(map[testUnit][]float64)
	shards := 0
	ratios := make(map[string][]float64)
	for _, run := range runs {
		id := run.DatabaseID
		log.Printf("Loading workflow run %d for lane %q", id, name)
		result, err := runDurations(ctx, repo, id, opts.pattern, packages, listed, opts.requireAllShards)
		if opts.skipEmptyRuns && errors.Is(err, github.ErrNoMatchingArtifacts) {
			log.Printf("Skipping workflow run %d: %v", id, err)
			continue
		}
		if err != nil {
			return nil, 0, fmt.Errorf("loading workflow run %d: %w", id, err)
		}
		units := opts.combineVariants(result.variants)
		if shards == 0 {
			shards = result.shards // The newest run decides, because the runs come newest first.
		}
		for unit, seconds := range units {
			samples[unit] = append(samples[unit], seconds)
		}
		for variant, units := range result.variants {
			if ratio, ok := balanceRatio(result.shards, mode, current, units); ok {
				ratios[variant] = append(ratios[variant], ratio)
			}
		}
	}
	if shards == 0 {
		return nil, 0, errors.New("no sampled shard reports")
	}
	logBalance(name, ratios)
	return samples, shards, nil
}

func selectLanes(config lanes.Config, name string) ([]string, error) {
	if name == "" {
		return slices.Sorted(maps.Keys(config.Lanes)), nil
	}
	if _, ok := config.Lanes[name]; !ok {
		return nil, fmt.Errorf("lane %q is not configured", name)
	}
	return []string{name}, nil
}
