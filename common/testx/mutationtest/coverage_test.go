package mutationtest

import (
	"context"
	"go/ast"
	"path/filepath"
	"time"
)

func (s *mutationSuite) TestCollectCoverageMapsCoveredNodesAndReportsUncoveredBlocks() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 30*time.Second)
	defer cancel()
	repoDir := copySmokeFixture(s.T())
	targets, err := loadTargets(ctx, repoDir, []string{"value.go"}, "test_dep")
	s.NoError(err)

	coverage, uncovered, err := collectCoverage(ctx, repoDir, targets, config{
		testTags: "test_dep",
		timeout:  5 * time.Second,
	}, filepath.Join(s.T().TempDir(), "coverage.out"))
	s.NoError(err)
	s.NotEmpty(uncovered)
	s.Equal("value.go", uncovered[0].file)

	var valueReturn, untestedReturn ast.Node
	ast.Inspect(targets[0].syntax, func(node ast.Node) bool {
		function, ok := node.(*ast.FuncDecl)
		if !ok || function.Body == nil || len(function.Body.List) == 0 {
			return true
		}
		switch function.Name.Name {
		case "value":
			valueReturn = function.Body.List[0]
		case "untested":
			untestedReturn = function.Body.List[0]
		default:
		}
		return true
	})
	s.True(coverage.covers(targets[0], valueReturn.Pos()))
	s.False(coverage.covers(targets[0], untestedReturn.Pos()))
}

func (s *mutationSuite) TestCollectCoverageRejectsFailingBaseline() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 30*time.Second)
	defer cancel()
	repoDir := copyFixture(s.T(), "baseline-failure")
	targets, err := loadTargets(ctx, repoDir, []string{"value.go"}, "test_dep")
	s.NoError(err)

	_, _, err = collectCoverage(ctx, repoDir, targets, config{
		testTags: "test_dep",
		timeout:  5 * time.Second,
	}, filepath.Join(s.T().TempDir(), "coverage.out"))
	s.ErrorContains(err, "baseline failed")
}
