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

const (
	// saltTries is the number of salts to try per lane.
	saltTries = 10000
	// minImprovement is the minimum relative improvement required to replace a salt.
	minImprovement = 0.05
)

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
	depth := flags.Int("depth", 2, "Maximum test name depth (1 for top-level tests, 2 for suite methods)")
	days := flags.Int("days", 7, "Age limit for successful runs")
	runs := flags.Int("runs", 200, "Maximum number of successful runs")
	if err := flags.Parse(args); err != nil {
		return err
	}

	if *depth < 1 || *days < 1 || *runs < 1 {
		return errors.New("-depth, -days, and -runs must be positive")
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
	salts := make(map[string]string)
	for _, name := range lanes {
		lane := config.Lanes[name]
		laneChanged, err := optimizeLane(ctx, repo, sampled, name, &lane, laneOptions{
			pattern:          cmp.Or(*pattern, laneArtifactPattern(name)),
			depth:            *depth,
			requireAllShards: *requireAllShards,
			skipEmptyRuns:    *skipEmptyRuns,
		})
		if err != nil {
			return fmt.Errorf("lane %q: %w", name, err)
		}
		if laneChanged {
			salts[name] = lane.Salt
		}
	}
	if len(salts) > 0 {
		if err := testshard.WriteSalts(*file, salts); err != nil {
			return err
		}
	}
	return writeGitHubOutputs(*file, len(salts) > 0)
}

// writeGitHubOutputs reports the configuration file and whether it changed as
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
	depth            int
	requireAllShards bool
	skipEmptyRuns    bool
}

func optimizeLane(ctx context.Context, repo string, runs []github.Run, name string, lane *testshard.Lane, opts laneOptions) (bool, error) {
	if _, err := path.Match(opts.pattern, ""); err != nil {
		return false, fmt.Errorf("invalid artifact pattern: %w", err)
	}
	expectedShards := 0
	if opts.requireAllShards {
		expectedShards = lane.Shards
	}
	samples := make(map[testUnit][]float64)
	for _, run := range runs {
		id := run.DatabaseID
		log.Printf("Loading workflow run %d for lane %q", id, name)
		durations, err := runDurations(ctx, repo, id, opts.pattern, lane.Packages, opts.depth, expectedShards)
		if opts.skipEmptyRuns && errors.Is(err, errNoMatchingArtifacts) {
			log.Printf("Skipping workflow run %d: %v", id, err)
			continue
		}
		if err != nil {
			return false, fmt.Errorf("loading workflow run %d: %w", id, err)
		}
		for unit, seconds := range durations {
			samples[unit] = append(samples[unit], seconds)
		}
	}
	updated, changed, err := updateSalt(name, *lane, samples, saltTries, minImprovement)
	*lane = updated
	return changed, err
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
