package mutationtest

import (
	"context"
	"path/filepath"
	"time"

	"go.temporal.io/testx/mutationtest/operators"
)

func (s *mutationSuite) TestGenerateMutantsOnlyEmitsCoveredUniqueMutations() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 30*time.Second)
	defer cancel()
	repoDir := copySmokeFixture(s.T())
	selectedOperators, err := operators.Resolve("", "")
	s.NoError(err)
	discovery, err := prepareMutationDiscovery(ctx, repoDir, []string{"value.go"}, config{
		testTags: "test_dep",
		timeout:  5 * time.Second,
	}, filepath.Join(s.T().TempDir(), "coverage.out"), selectedOperators)
	s.NoError(err)

	var records []mutantRecord
	stats, err := discovery.generate(ctx, func(record mutantRecord) error {
		records = append(records, record)
		return nil
	})
	s.NoError(err)
	s.NotEmpty(records)
	s.Zero(stats.duplicates)
	for index, record := range records {
		s.Equal(index+1, record.id)
		s.Equal("value.go", record.file)
		s.NotContains(string(record.source), "return input - 1")
	}
}

func (s *mutationSuite) TestGenerateMutantsDeduplicatesEquivalentOutput() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 30*time.Second)
	defer cancel()
	repoDir := copySmokeFixture(s.T())
	targets, err := loadTargets(ctx, repoDir, []string{"value.go"}, "test_dep")
	s.NoError(err)
	coverage, _, err := collectCoverage(ctx, repoDir, targets, config{
		testTags: "test_dep",
		timeout:  5 * time.Second,
	}, filepath.Join(s.T().TempDir(), "coverage.out"))
	s.NoError(err)
	selectedOperators, err := operators.Resolve("expression/comparison", "")
	s.NoError(err)
	stats, err := generateMutantsWithOperators(
		ctx,
		targets,
		coverage,
		[]operators.Operator{selectedOperators[0], selectedOperators[0]},
		func(mutantRecord) error { return nil },
	)
	s.NoError(err)
	s.Equal(1, stats.generated)
	s.Equal(1, stats.duplicates)
}
