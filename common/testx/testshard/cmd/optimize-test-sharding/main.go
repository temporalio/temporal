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

	"go.temporal.io/testx/testshard"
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
	repo := flags.String("repo", os.Getenv("GITHUB_REPOSITORY"), "GitHub repository (defaults to the current repository)")
	workflow := flags.String("workflow", "", "GitHub Actions workflow name or file")
	pattern := flags.String("artifact-pattern", "", "Glob matching artifacts containing JUnit XML")
	pkg := flags.String("package", "", "Optimize only this ungrouped Go import path")
	group := flags.String("group", "", "Optimize only this named package group")
	branch := flags.String("branch", "main", "Branch to sample (empty for any branch)")
	event := flags.String("event", "push", "Workflow event to sample")
	shards := flags.Int("shards", 0, "Positive shard count")
	requireAllShards := flags.Bool("require-all-shards", false, "Require one matching artifact per shard in each sampled run")
	skipEmptyRuns := flags.Bool("skip-empty-runs", false, "Skip runs with no matching artifacts")
	depth := flags.Int("depth", 2, "Maximum test name depth (1 for top-level tests, 2 for suite methods)")
	tries := flags.Int("tries", 10000, "Number of salts to try")
	days := flags.Int("days", 7, "Age limit for successful runs")
	runs := flags.Int("runs", 200, "Maximum number of successful runs")
	threshold := flags.Float64("threshold", 0.05, "Minimum relative improvement required")
	if err := flags.Parse(args); err != nil {
		return err
	}

	if *shards < 1 || *depth < 1 || *tries < 1 || *days < 1 || *runs < 1 {
		return errors.New("-shards, -depth, -tries, -days, and -runs must be positive")
	}
	if *workflow == "" || *pattern == "" {
		return errors.New("-workflow and -artifact-pattern are required")
	}
	if *threshold < 0 || *threshold > 1 {
		return errors.New("-threshold must be in [0, 1]")
	}
	if _, err := path.Match(*pattern, ""); err != nil {
		return fmt.Errorf("invalid artifact pattern: %w", err)
	}
	config, err := testshard.ReadConfig(*file)
	if err != nil {
		return err
	}
	selected, err := selectPackages(config, *pkg, *group)
	if err != nil {
		return err
	}
	expectedArtifacts := 0
	if *requireAllShards {
		expectedArtifacts = *shards
	}
	created := ">=" + time.Now().UTC().AddDate(0, 0, -*days).Format(time.DateOnly)
	client := githubClient{repo: *repo}
	ids, err := client.successfulRuns(ctx, *workflow, *branch, *event, created, *runs)
	if err != nil {
		return err
	}
	samples := make(map[testUnit][]float64)
	for _, id := range ids {
		log.Printf("Loading workflow run %d", id)
		durations, err := client.runDurations(ctx, id, *pattern, selected, *depth, expectedArtifacts)
		if *skipEmptyRuns && errors.Is(err, errNoMatchingArtifacts) {
			log.Printf("Skipping workflow run %d: %v", id, err)
			continue
		}
		if err != nil {
			return fmt.Errorf("loading workflow run %d: %w", id, err)
		}
		for unit, seconds := range durations {
			samples[unit] = append(samples[unit], seconds)
		}
	}
	changed, err := updateSalts(config, selected, samples, *shards, *tries, *threshold)
	if err != nil || !changed {
		return err
	}
	return testshard.WriteConfig(*file, config)
}

func selectPackages(config testshard.Config, pkg, group string) ([]string, error) {
	switch {
	case pkg != "" && group != "":
		return nil, errors.New("-package and -group are mutually exclusive")
	case pkg != "":
		settings, ok := config.Packages[pkg]
		if !ok {
			return nil, fmt.Errorf("package %q is not configured", pkg)
		}
		if settings.Group != "" {
			return nil, fmt.Errorf("package %q shares a salt with group %q; select it with -group", pkg, settings.Group)
		}
		return []string{pkg}, nil
	case group != "":
		var selected []string
		for pkg, settings := range config.Packages {
			if settings.Group == group {
				selected = append(selected, pkg)
			}
		}
		if len(selected) == 0 {
			return nil, fmt.Errorf("group %q has no configured packages", group)
		}
		slices.Sort(selected)
		return selected, nil
	default:
		return slices.Sorted(maps.Keys(config.Packages)), nil
	}
}
