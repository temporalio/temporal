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
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	file := flag.String("file", cmp.Or(os.Getenv(testshard.SaltFileEnv), testshard.DefaultSaltFile), "Sharding salt manifest")
	repo := flag.String("repo", os.Getenv("GITHUB_REPOSITORY"), "GitHub repository (defaults to the current repository)")
	workflow := flag.String("workflow", "", "GitHub Actions workflow name or file")
	pattern := flag.String("artifact-pattern", "", "Glob matching artifacts containing JUnit XML")
	pkg := flag.String("package", "", "Optimize only this Go import path (defaults to every configured package)")
	branch := flag.String("branch", "main", "Branch to sample")
	event := flag.String("event", "push", "Workflow event to sample")
	shards := flag.Int("shards", 0, "Positive shard count")
	depth := flag.Int("depth", 2, "Maximum test name depth (1 for top-level tests, 2 for suite methods)")
	tries := flag.Int("tries", 10000, "Number of salts to try")
	days := flag.Int("days", 7, "Age limit for successful runs")
	runs := flag.Int("runs", 200, "Maximum number of successful runs")
	threshold := flag.Float64("threshold", 0.05, "Minimum relative improvement required")
	flag.Parse()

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
	salts, err := testshard.ReadSalts(*file)
	if err != nil {
		return err
	}
	selected := slices.Sorted(maps.Keys(salts.Packages))
	if *pkg != "" {
		if _, ok := salts.Packages[*pkg]; !ok {
			return fmt.Errorf("package %q is not configured in %s", *pkg, *file)
		}
		selected = []string{*pkg}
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
		durations, err := client.runDurations(ctx, id, *pattern, selected, *depth)
		if err != nil {
			return fmt.Errorf("loading workflow run %d: %w", id, err)
		}
		for unit, seconds := range durations {
			samples[unit] = append(samples[unit], seconds)
		}
	}
	changed, err := updateSalts(salts, selected, samples, *shards, *tries, *threshold)
	if err != nil || !changed {
		return err
	}
	return testshard.WriteSalts(*file, salts)
}
