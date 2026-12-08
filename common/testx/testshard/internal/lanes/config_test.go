package lanes_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type configSuite struct {
	parallelsuite.Suite[*configSuite]
}

func TestConfig(t *testing.T) {
	parallelsuite.Run(t, &configSuite{})
}

func (s *configSuite) TestPackageSettings(parallelsuite.Sequential) {
	const one, two = "example.com/project/one", "example.com/project/two"
	root := s.T().TempDir()
	path := filepath.Join(root, lanes.DefaultConfigFile)
	s.NoError(os.MkdirAll(filepath.Dir(path), 0755))
	s.NoError(os.WriteFile(path, []byte(`lanes:
  first: {packages: [example.com/project/one]}
  second: {packages: [example.com/project/two]}
`), 0600))
	s.NoError(lanes.WriteTimings(lanes.TimingsPath(path), map[string]lanes.Timings{"first": {one: {"TestOne": 1}}, "second": {two: {"TestTwo": 1}}}))
	work := filepath.Join(root, "one")
	s.NoError(os.Mkdir(work, 0755))
	s.T().Chdir(work)
	s.T().Setenv(lanes.ConfigFileEnv, "")

	assigner, notice, err := lanes.PackageAssigner(one, 5)
	s.NoError(err)
	s.Equal(lanes.NewAssigner(5, lanes.Timings{one: {"TestOne": 1}}), assigner)
	s.Empty(notice)

	override := filepath.Join(root, "override.yml")
	s.NoError(os.WriteFile(override, []byte("lanes:\n  other: {packages: [example.com/project/two]}\n"), 0600))
	overrideTimings := filepath.Join(root, lanes.TimingsFile)
	s.NoError(lanes.WriteTimings(overrideTimings, map[string]lanes.Timings{"other": {two: {"TestOverride": 1}}}))
	s.T().Setenv(lanes.ConfigFileEnv, override)
	assigner, notice, err = lanes.PackageAssigner(two, 5)
	s.NoError(err)
	s.Equal(lanes.NewAssigner(5, lanes.Timings{two: {"TestOverride": 1}}), assigner)
	s.Empty(notice)

	s.NoError(os.Remove(overrideTimings))
	assigner, notice, err = lanes.PackageAssigner(two, 5)
	s.NoError(err)
	s.Equal(lanes.NewAssigner(5, nil), assigner)
	s.NotEmpty(notice)
	assigner, notice, err = lanes.PackageAssigner(two, 1)
	s.NoError(err)
	s.Equal(lanes.NewAssigner(1, nil), assigner)
	s.Empty(notice)
	_, _, err = lanes.PackageAssigner(one, 5)
	s.ErrorContains(err, "no sharding settings for package")
}

func (s *configSuite) TestPackageAssignerRequiresLaneTimingsInExistingFile(parallelsuite.Sequential) {
	const pkg = "example.com/one"
	path := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.NoError(os.WriteFile(path, []byte("lanes: {a: {packages: ["+pkg+"]}}"), 0600))
	s.T().Setenv(lanes.ConfigFileEnv, path)
	timingsPath := lanes.TimingsPath(path)
	for name, timings := range map[string]map[string]lanes.Timings{
		"missing lane": {"other": {pkg: {"TestOne": 1}}},
		"empty lane":   {"a": {}},
	} {
		s.RunSequential(name, func(s *configSuite) {
			s.NoError(lanes.WriteTimings(timingsPath, timings))
			_, _, err := lanes.PackageAssigner(pkg, 2)
			s.EqualError(err, fmt.Sprintf(`no timings for lane "a" in %s: generate them with optimize-test-sharding`, timingsPath))

			assigner, notice, err := lanes.PackageAssigner(pkg, 1)
			s.NoError(err)
			s.Equal(lanes.NewAssigner(1, nil), assigner)
			s.Empty(notice)
		})
	}
}

func (s *configSuite) TestLanePackagesShareShards(parallelsuite.Sequential) {
	path := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.NoError(os.WriteFile(path, []byte(`lanes:
  integration:
    packages: [example.com/one, example.com/two]
`), 0600))
	timings := lanes.Timings{"example.com/one": {"TestOne": 1}, "example.com/two": {"TestTwo": 1}}
	s.NoError(lanes.WriteTimings(lanes.TimingsPath(path), map[string]lanes.Timings{"integration": timings}))
	s.T().Setenv(lanes.ConfigFileEnv, path)

	for _, pkg := range []string{"example.com/one", "example.com/two"} {
		assigner, _, err := lanes.PackageAssigner(pkg, 5)
		s.NoError(err)
		s.Equal(lanes.NewAssigner(5, timings), assigner)
	}
}

func (s *configSuite) TestReadConfigRejectsInvalidLanes() {
	for name, tc := range map[string]struct{ yaml, want string }{
		"no lanes":           {"lanes: {}", "at least one lane"},
		"no packages":        {"lanes: {a: {}}", "at least one package"},
		"package in 2 lanes": {"lanes: {a: {packages: [p]}, b: {packages: [p]}}", "is in lanes"},
		"unknown lane field": {"lanes: {a: {packages: [p], shards: 2}}", "field shards not found"},
	} {
		s.Run(name, func(s *configSuite) {
			path := filepath.Join(s.T().TempDir(), "test-shard.yml")
			s.NoError(os.WriteFile(path, []byte(tc.yaml), 0600))
			_, err := lanes.ReadConfig(path)
			s.ErrorContains(err, tc.want)
		})
	}
}
