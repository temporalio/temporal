package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"maps"
	"os"
	"os/signal"
	"path"
	"slices"
	"time"

	"go.temporal.io/testx/github"
	"go.temporal.io/testx/testshard"
)

// minImprovement is the minimum relative improvement of the busiest shard that replaces the timings.
const minImprovement = 0.05

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("optimize-test-sharding", flag.ContinueOnError)
	file := flags.String("file", cmp.Or(os.Getenv(testshard.ConfigFileEnv), testshard.DefaultConfigFile), "Test sharding configuration file")
	workflow := flags.String("workflow", "", "GitHub Actions workflow name or file")
	pattern := flags.String("artifact-pattern", "", "Glob matching artifacts containing JUnit XML (default: junit-xml--*shard*--<lane>-test)")
	laneName := flags.String("lane", "", "Optimize only this lane (default: every lane)")
	branch := flags.String("branch", "main", "Branch to sample (empty for any branch)")
	event := flags.String("event", "push", "Workflow event to sample")
	requireAllShards := flags.Bool("require-all-shards", false, "Require one matching artifact per shard in each sampled run")
	skipEmptyRuns := flags.Bool("skip-empty-runs", false, "Skip runs with no matching artifacts")
	variantWeight := flags.String("variant-weight", weightMax, "How to combine the durations of a unit across variants such as databases: max balances the slowest variant, mean the average one")
	days := flags.Int("days", 7, "Age limit for successful runs")
	runs := flags.Int("runs", 200, "Maximum number of successful runs")
	if err := flags.Parse(args); err != nil {
		return err
	}

	if *days < 1 || *runs < 1 {
		return errors.New("-days and -runs must be positive")
	}
	if _, err := combineVariants(nil, *variantWeight); err != nil {
		return err
	}
	if *workflow == "" {
		return errors.New("-workflow is required")
	}
	config, err := testshard.ReadConfig(*file)
	if err != nil {
		return err
	}
	lanes, err := selectLanes(config, *laneName)
	if err != nil {
		return err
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
	timingsFile := testshard.TimingsPath(*file)
	current, err := testshard.ReadTimings(timingsFile)
	if err != nil {
		return err
	}
	updated := make(map[string]testshard.Timings, len(current))
	for name, timings := range current {
		updated[name] = timings
	}
	changed := false
	for _, name := range lanes {
		timings, laneChanged, err := optimizeLane(ctx, repo, sampled, name, config.Lanes[name], current[name], laneOptions{
			pattern:          cmp.Or(*pattern, laneArtifactPattern(name)),
			requireAllShards: *requireAllShards,
			skipEmptyRuns:    *skipEmptyRuns,
			variantWeight:    *variantWeight,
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
		if err := testshard.WriteTimings(timingsFile, updated); err != nil {
			return err
		}
	}
	return writeGitHubOutputs(timingsFile, changed)
}

// writeGitHubOutputs reports the timings file and whether it changed as
// step outputs. It does nothing outside GitHub Actions.
func writeGitHubOutputs(file string, changed bool) error {
	name := os.Getenv("GITHUB_OUTPUT")
	if name == "" {
		return nil
	}
	return appendOutputs(name, file, changed)
}

func appendOutputs(outputFile, file string, changed bool) error {
	f, err := os.OpenFile(outputFile, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(f, "file=%s\nchanged=%t\n", file, changed); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// laneArtifactPattern names the JUnit artifacts that the lane's shard jobs upload.
func laneArtifactPattern(lane string) string {
	return "junit-xml--*shard*--" + lane + "-test"
}

type laneOptions struct {
	pattern          string
	requireAllShards bool
	skipEmptyRuns    bool
	variantWeight    string
}

func optimizeLane(ctx context.Context, repo string, runs []github.Run, name string, lane testshard.Lane, current testshard.Timings, opts laneOptions) (testshard.Timings, bool, error) {
	if _, err := path.Match(opts.pattern, ""); err != nil {
		return nil, false, fmt.Errorf("invalid artifact pattern: %w", err)
	}
	samples := make(map[testUnit][]float64)
	shards := 0
	ratios := make(map[string][]float64)
	for _, run := range runs {
		id := run.DatabaseID
		log.Printf("Loading workflow run %d for lane %q", id, name)
		result, err := runDurations(ctx, repo, id, opts.pattern, lane.Packages, opts.requireAllShards, opts.variantWeight)
		if opts.skipEmptyRuns && errors.Is(err, errNoMatchingArtifacts) {
			log.Printf("Skipping workflow run %d: %v", id, err)
			continue
		}
		if err != nil {
			return nil, false, fmt.Errorf("loading workflow run %d: %w", id, err)
		}
		if shards == 0 {
			shards = result.shards // The newest run decides, because the runs come newest first.
		}
		for unit, seconds := range result.units {
			samples[unit] = append(samples[unit], seconds)
		}
		for variant, units := range result.variants {
			if ratio, ok := balanceRatio(result.shards, current, units); ok {
				ratios[variant] = append(ratios[variant], ratio)
			}
		}
	}
	logBalance(name, ratios)
	return updateTimings(name, lane, shards, current, samples, minImprovement)
}

func selectLanes(config testshard.Config, name string) ([]string, error) {
	if name == "" {
		return slices.Sorted(maps.Keys(config.Lanes)), nil
	}
	if _, ok := config.Lanes[name]; !ok {
		return nil, fmt.Errorf("lane %q is not configured", name)
	}
	return []string{name}, nil
}
