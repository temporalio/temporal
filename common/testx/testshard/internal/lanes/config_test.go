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
	s.NoError(lanes.WriteTimings(lanes.TimingsPath(path), map[string]lanes.Timings{"first": {one: {Tests: map[string]int64{"TestOne": 1}}}, "second": {two: {Tests: map[string]int64{"TestTwo": 1}}}}))
	work := filepath.Join(root, "one")
	s.NoError(os.Mkdir(work, 0755))
	s.T().Chdir(work)
	s.T().Setenv(lanes.ConfigFileEnv, "")

	plan, notice, err := lanes.PackagePlan(one, 5)
	s.NoError(err)
	s.Equal(lanes.NewPlan(5, lanes.SplitAuto, lanes.Timings{one: {Tests: map[string]int64{"TestOne": 1}}}), plan)
	s.Empty(notice)

	override := filepath.Join(root, "override.yml")
	s.NoError(os.WriteFile(override, []byte("lanes:\n  other: {packages: [example.com/project/two]}\n"), 0600))
	overrideTimings := filepath.Join(root, lanes.TimingsFile)
	s.NoError(lanes.WriteTimings(overrideTimings, map[string]lanes.Timings{"other": {two: {Tests: map[string]int64{"TestOverride": 1}}}}))
	s.T().Setenv(lanes.ConfigFileEnv, override)
	plan, notice, err = lanes.PackagePlan(two, 5)
	s.NoError(err)
	s.Equal(lanes.NewPlan(5, lanes.SplitAuto, lanes.Timings{two: {Tests: map[string]int64{"TestOverride": 1}}}), plan)
	s.Empty(notice)

	s.NoError(os.Remove(overrideTimings))
	plan, notice, err = lanes.PackagePlan(two, 5)
	s.NoError(err)
	s.Equal(lanes.NewPlan(5, lanes.SplitAuto, nil), plan)
	s.NotEmpty(notice)
	plan, notice, err = lanes.PackagePlan(two, 1)
	s.NoError(err)
	s.Equal(lanes.NewPlan(1, lanes.SplitAuto, nil), plan)
	s.Empty(notice)
	_, _, err = lanes.PackagePlan(one, 5)
	s.ErrorContains(err, "no sharding settings for package")
}

func (s *configSuite) TestPackagePlanRequiresLaneTimingsInExistingFile(parallelsuite.Sequential) {
	const pkg = "example.com/one"
	path := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.NoError(os.WriteFile(path, []byte("lanes: {a: {packages: ["+pkg+"], split: all}}"), 0600))
	s.T().Setenv(lanes.ConfigFileEnv, path)
	timingsPath := lanes.TimingsPath(path)
	for name, timings := range map[string]map[string]lanes.Timings{
		"missing lane": {"other": {pkg: {Tests: map[string]int64{"TestOne": 1}}}},
		"empty lane":   {"a": {}},
	} {
		s.RunSequential(name, func(s *configSuite) {
			s.NoError(lanes.WriteTimings(timingsPath, timings))
			_, _, err := lanes.PackagePlan(pkg, 2)
			s.EqualError(err, fmt.Sprintf(`no timings for lane "a" in %s: generate them with optimize-test-sharding`, timingsPath))

			plan, notice, err := lanes.PackagePlan(pkg, 1)
			s.NoError(err)
			s.Equal(lanes.NewPlan(1, lanes.SplitAll, nil), plan)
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
	timings := lanes.Timings{"example.com/one": {Tests: map[string]int64{"TestOne": 1}}, "example.com/two": {Tests: map[string]int64{"TestTwo": 1}}}
	s.NoError(lanes.WriteTimings(lanes.TimingsPath(path), map[string]lanes.Timings{"integration": timings}))
	s.T().Setenv(lanes.ConfigFileEnv, path)

	for _, pkg := range []string{"example.com/one", "example.com/two"} {
		plan, _, err := lanes.PackagePlan(pkg, 5)
		s.NoError(err)
		s.Equal(lanes.NewPlan(5, lanes.SplitAuto, timings), plan)
	}
}

func (s *configSuite) TestReadConfigRejectsInvalidLanes() {
	for name, tc := range map[string]struct{ yaml, want string }{
		"no lanes":           {"lanes: {}", "at least one lane"},
		"no packages":        {"lanes: {a: {}}", "at least one package"},
		"empty lane name":    {`lanes: {"": {packages: [example.com/one]}}`, "empty lane name"},
		"empty pattern":      {`lanes: {a: {packages: [""]}}`, "invalid package pattern"},
		"empty prefix":       {`lanes: {a: {packages: ["/..."]}}`, "invalid package pattern"},
		"embedded wildcard":  {`lanes: {a: {packages: ["example.com/x..."]}}`, "invalid package pattern"},
		"invalid exclusion":  {`lanes: {a: {packages: [example.com/one], exclude: [example.com/.../sub]}}`, "invalid package pattern"},
		"invalid split":      {`lanes: {a: {packages: [example.com/one], split: sometimes}}`, "invalid split mode"},
		"empty split":        {`lanes: {a: {packages: [example.com/one], split: ""}}`, "invalid split mode"},
		"unknown lane field": {"lanes: {a: {packages: [p], shards: 2}}", "field shards not found"},
		"tags not a list":    {"lanes: {a: {packages: [p], tags: test_dep}}", "cannot unmarshal"},
		"empty tag":          {`lanes: {a: {packages: [p], tags: [""]}}`, "invalid build tag"},
		"tag with space":     {`lanes: {a: {packages: [p], tags: ["a b"]}}`, "invalid build tag"},
		"tag with tab":       {`lanes: {a: {packages: [p], tags: ["a\tb"]}}`, "invalid build tag"},
		"tag with comma":     {`lanes: {a: {packages: [p], tags: ["a,b"]}}`, "invalid build tag"},
		"tag as a number":    {"lanes: {a: {packages: [p], tags: [3]}}", "invalid build tag"},
		"null tag":           {"lanes: {a: {packages: [p], tags: [null]}}", "invalid build tag"},
		"duplicate tags":     {"lanes: {a: {packages: [p], tags: [test_dep, test_dep]}}", `duplicate build tag "test_dep"`},
	} {
		s.Run(name, func(s *configSuite) {
			path := filepath.Join(s.T().TempDir(), "test-shard.yml")
			s.NoError(os.WriteFile(path, []byte(tc.yaml), 0600))
			_, err := lanes.ReadConfig(path)
			s.ErrorContains(err, tc.want)
		})
	}
}

func (s *configSuite) TestPatternMatching() {
	for _, tc := range []struct {
		name, pattern, pkg string
		want               bool
	}{
		{"exact", "example.com/one", "example.com/one", true},
		{"exact excludes descendants", "example.com/one", "example.com/one/sub", false},
		{"recursive includes root", "example.com/one/...", "example.com/one", true},
		{"recursive includes descendant", "example.com/one/...", "example.com/one/a/b", true},
		{"recursive requires path boundary", "example.com/one/...", "example.com/onetwo", false},
		{"bare wildcard", "...", "example.com/other", true},
	} {
		s.Run(tc.name, func(s *configSuite) {
			lane := lanes.Lane{Packages: []string{tc.pattern}}
			s.Equal(tc.want, lane.Contains(tc.pkg))
		})
	}
}

func (s *configSuite) TestLaneResolution() {
	path := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.NoError(os.WriteFile(path, []byte(`lanes:
  a:
    packages: [example.com/repo/...]
    exclude: [example.com/repo/e2e/..., example.com/repo/ignored]
  b:
    packages: [example.com/repo/e2e/..., example.com/repo/shared]
`), 0o600))
	config, err := lanes.ReadConfig(path)
	s.NoError(err)
	s.Run("overlapping lanes", func(s *configSuite) {
		_, err := config.LaneForPackage("example.com/repo/shared")
		s.ErrorContains(err, `package "example.com/repo/shared" is in lanes "a" and "b"`)
	})
	for _, tc := range []struct{ pkg, lane string }{
		{"example.com/repo", "a"},
		{"example.com/repo/e2e", "b"},
		{"example.com/repo/e2e/sub", "b"},
		{"example.com/repo/ignored/child", "a"},
		{"example.com/repo/ignored", ""},
		{"example.com/other", ""},
	} {
		s.Run(tc.pkg, func(s *configSuite) {
			name, err := config.LaneForPackage(tc.pkg)
			if tc.lane == "" {
				s.ErrorIs(err, lanes.ErrPackageNotConfigured)
			} else {
				s.NoError(err)
			}
			s.Equal(tc.lane, name)
		})
	}
}

func (s *configSuite) TestLoadPlanWithoutLaneTimings() {
	const pkg = "example.com/pkg"
	for _, mode := range []lanes.SplitMode{lanes.SplitAuto, lanes.SplitNone, lanes.SplitAll} {
		s.Run(string(mode), func(s *configSuite) {
			path := filepath.Join(s.T().TempDir(), "test-shard.yml")
			lane := lanes.Lane{Packages: []string{pkg}, Split: mode}
			plan, notice, err := lanes.LoadPlan("unit", lane, path, 4)
			s.NoError(err)
			s.Contains(notice, "No timings file")
			s.Equal(mode == lanes.SplitAll, plan.Split(pkg))

			if mode != lanes.SplitAll {
				s.NoError(lanes.WriteTimings(lanes.TimingsPath(path), map[string]lanes.Timings{"other": {pkg: {MS: 1}}}))
				plan, notice, err = lanes.LoadPlan("unit", lane, path, 4)
				s.NoError(err)
				s.Empty(notice)
				s.Equal(lanes.Index(pkg, 4), plan.Shard(pkg, "TestOne"))
			}
		})
	}
}

func (s *configSuite) TestReadConfigTags() {
	path := filepath.Join(s.T().TempDir(), "test-shard.yml")
	s.NoError(os.WriteFile(path, []byte(`lanes:
  tagged: {packages: [p], tags: [disable_grpc_modules, test_dep]}
  untagged: {packages: [q]}
  empty_tags: {packages: [r], tags: []}
`), 0600))
	config, err := lanes.ReadConfig(path)
	s.NoError(err)
	s.Equal(lanes.Config{Lanes: map[string]lanes.Lane{
		"tagged":     {Packages: []string{"p"}, Tags: []string{"disable_grpc_modules", "test_dep"}},
		"untagged":   {Packages: []string{"q"}},
		"empty_tags": {Packages: []string{"r"}, Tags: []string{}},
	}}, config)
}
