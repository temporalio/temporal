// Package lanes holds the lane configuration, timing table, and assignment shared by the
// sharding runtime and optimizer. It is internal because the table format and assignment may change.
package lanes

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode"

	"gopkg.in/yaml.v3"
)

// DefaultConfigFile is relative to the repository root.
const DefaultConfigFile = ".github/test-shard.yml"

// ConfigFileEnv overrides the configuration file path used by the sharding runtime and optimizer.
const ConfigFileEnv = "TESTSHARD_CONFIG_FILE"

// Config describes the sharded CI lanes of a repository.
type Config struct {
	Lanes map[string]Lane `yaml:"lanes"`
}

// Lane is a set of Go packages that run in the same shard jobs. The packages
// share the timings and the shard count, which the CI workflow decides.
type Lane struct {
	Packages []string  `yaml:"packages"`
	Exclude  []string  `yaml:"exclude,omitempty"`
	Tags     buildTags `yaml:"tags,omitempty"`
	Split    SplitMode `yaml:"split,omitempty"`
}

// SplitMode controls which packages are split into tests. The zero value uses the timings.
type SplitMode string

const (
	SplitAuto SplitMode = "auto"
	SplitAll  SplitMode = "all"
	SplitNone SplitMode = "none"
)

func (m *SplitMode) UnmarshalYAML(node *yaml.Node) error {
	var mode string
	if err := node.Decode(&mode); err != nil {
		return err
	}
	switch SplitMode(mode) {
	case SplitAuto, SplitAll, SplitNone:
		*m = SplitMode(mode)
		return nil
	default:
		return fmt.Errorf("invalid split mode %q", mode)
	}
}

// Contains reports whether pkg is included in the lane.
func (l Lane) Contains(pkg string) bool {
	return matchesAny(l.Packages, pkg) && !matchesAny(l.Exclude, pkg)
}

// FilterTimings returns the entries for packages in the lane.
func (l Lane) FilterTimings(timings Timings) Timings {
	active := make(Timings)
	for pkg, timing := range timings {
		if l.Contains(pkg) {
			active[pkg] = timing
		}
	}
	return active
}

func matchesAny(patterns []string, pkg string) bool {
	return slices.ContainsFunc(patterns, func(pattern string) bool {
		if pattern == "..." {
			return true
		}
		if prefix, ok := strings.CutSuffix(pattern, "/..."); ok {
			return pkg == prefix || strings.HasPrefix(pkg, prefix+"/")
		}
		return pkg == pattern
	})
}

func validPattern(pattern string) bool {
	if pattern == "..." {
		return true
	}
	path := strings.TrimSuffix(pattern, "/...")
	if strings.Contains(path, "...") || strings.HasPrefix(path, "-") ||
		strings.ContainsAny(path, "\\:@*?[]") || strings.IndexFunc(path, unicode.IsSpace) >= 0 {
		return false
	}
	return !slices.ContainsFunc(strings.Split(path, "/"), func(element string) bool {
		return element == "" || element == "." || element == ".."
	})
}

type buildTags []string

func (tags *buildTags) UnmarshalYAML(node *yaml.Node) error {
	var values []any
	if err := node.Decode(&values); err != nil {
		return err
	}
	parsed := make(buildTags, 0, len(values))
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		tag, ok := value.(string)
		if !ok || tag == "" || strings.ContainsRune(tag, ',') || strings.IndexFunc(tag, unicode.IsSpace) >= 0 {
			return fmt.Errorf("invalid build tag %v: tags must be non-empty strings without whitespace or commas", value)
		}
		if seen[tag] {
			return fmt.Errorf("duplicate build tag %q", tag)
		}
		seen[tag] = true
		parsed = append(parsed, tag)
	}
	*tags = parsed
	return nil
}

// ReadConfig loads lane settings from a configuration file.
func ReadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var config Config
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&config); err != nil && !errors.Is(err, io.EOF) {
		return Config{}, fmt.Errorf("parsing %s: %w", path, err)
	}
	if len(config.Lanes) == 0 {
		return Config{}, fmt.Errorf("%s requires at least one lane", path)
	}
	for name, lane := range config.Lanes {
		if err := validateLane(name, lane); err != nil {
			return Config{}, fmt.Errorf("%s: %w", path, err)
		}
	}
	return config, nil
}

func validateLane(name string, lane Lane) error {
	if strings.TrimSpace(name) == "" {
		return errors.New("empty lane name")
	}
	if len(lane.Packages) == 0 {
		return fmt.Errorf("lane %q requires at least one package", name)
	}
	for _, patterns := range [][]string{lane.Packages, lane.Exclude} {
		for _, pattern := range patterns {
			if !validPattern(pattern) {
				return fmt.Errorf("lane %q has invalid package pattern %q", name, pattern)
			}
		}
	}
	return nil
}

// ErrPackageNotConfigured indicates that no lane owns the package.
var ErrPackageNotConfigured = errors.New("no sharding settings for package")

// ErrNoConfig indicates that the upward search found no sharding manifest.
var ErrNoConfig = errors.New("no test sharding manifest was found")

// PackagePlan returns the plan of the lane that owns pkg, for the given shard count.
// It also returns a notice when a lane with multiple shards is seeding its timings.
func PackagePlan(pkg string, total int) (*Plan, string, error) {
	config, name, path, err := packageSettings(pkg)
	if err != nil {
		return nil, "", err
	}
	return LoadPlan(name, config.Lanes[name], path, total)
}

// LoadPlan reads the timings next to the manifest and builds a plan for the lane.
func LoadPlan(name string, lane Lane, path string, total int) (*Plan, string, error) {
	timingsPath := TimingsPath(path)
	timings, err := readTimings(timingsPath)
	missing := errors.Is(err, fs.ErrNotExist)
	if err != nil && !missing {
		return nil, "", err
	}
	active := lane.FilterTimings(timings[name])
	var notice string
	if total > 1 {
		if missing {
			unit := "package path"
			if lane.Split == SplitAll {
				unit = "test name"
			}
			notice = fmt.Sprintf("No timings file at %q. Lane %q is sharded by %s hash. Run optimize-test-sharding on recent runs to balance it.", timingsPath, name, unit)
		} else if lane.Split == SplitAll && len(active) == 0 {
			return nil, "", fmt.Errorf("no timings for lane %q in %s: generate them with optimize-test-sharding", name, timingsPath)
		}
	}
	return NewPlan(total, lane.Split, active), notice, nil
}

// PackageLane returns the name of the lane that owns pkg and the manifest path.
func PackageLane(pkg string) (name, path string, err error) {
	_, name, path, err = packageSettings(pkg)
	return name, path, err
}

func packageSettings(pkg string) (config Config, lane, path string, err error) {
	config, path, err = findConfig()
	if err != nil {
		return Config{}, "", "", err
	}
	lane, err = config.LaneForPackage(pkg)
	if err != nil {
		return Config{}, "", "", fmt.Errorf("%s: %w", path, err)
	}
	return config, lane, path, nil
}

// LaneForPackage returns the unique lane that owns pkg.
func (c Config) LaneForPackage(pkg string) (string, error) {
	var owner string
	for _, name := range slices.Sorted(maps.Keys(c.Lanes)) {
		if !c.Lanes[name].Contains(pkg) {
			continue
		}
		if owner != "" {
			return "", fmt.Errorf("package %q is in lanes %q and %q", pkg, owner, name)
		}
		owner = name
	}
	if owner == "" {
		return "", fmt.Errorf("%w %q", ErrPackageNotConfigured, pkg)
	}
	return owner, nil
}

func findConfig() (Config, string, error) {
	if path := os.Getenv(ConfigFileEnv); path != "" {
		config, err := ReadConfig(path)
		return config, path, err
	}
	wd, err := os.Getwd()
	if err != nil {
		return Config{}, "", err
	}
	dir := wd
	for {
		path := filepath.Join(dir, DefaultConfigFile)
		config, err := ReadConfig(path)
		if !errors.Is(err, fs.ErrNotExist) {
			return config, path, err
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return Config{}, "", fmt.Errorf("%w in %q or its parents", ErrNoConfig, wd)
		}
		dir = parent
	}
}
