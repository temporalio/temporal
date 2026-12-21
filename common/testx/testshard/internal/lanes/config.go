// Package lanes holds the lane configuration, timing table, and assignment shared by the
// sharding runtime and optimizer. It is internal because the table format and assignment may change.
package lanes

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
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
	Tags     buildTags `yaml:"tags,omitempty"`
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
	owners := make(map[string]string)
	for name, lane := range config.Lanes {
		if strings.TrimSpace(name) == "" {
			return Config{}, fmt.Errorf("%s has an empty lane name", path)
		}
		if len(lane.Packages) == 0 {
			return Config{}, fmt.Errorf("%s: lane %q requires at least one package", path, name)
		}
		for _, pkg := range lane.Packages {
			if strings.TrimSpace(pkg) == "" {
				return Config{}, fmt.Errorf("%s: lane %q has an empty package path", path, name)
			}
			if owner, ok := owners[pkg]; ok {
				return Config{}, fmt.Errorf("%s: package %q is in lanes %q and %q", path, pkg, owner, name)
			}
			owners[pkg] = name
		}
	}
	return config, nil
}

// ErrPackageNotConfigured indicates that no lane owns the package.
var ErrPackageNotConfigured = errors.New("no sharding settings for package")

// ErrNoConfig indicates that the upward search found no sharding manifest.
var ErrNoConfig = errors.New("no test sharding manifest was found")

// PackageAssigner returns the assigner of the lane that owns pkg, for the given shard count.
// It also returns a notice when a lane with multiple shards is seeding its timings.
func PackageAssigner(pkg string, total int) (*Assigner, string, error) {
	name, path, err := PackageLane(pkg)
	if err != nil {
		return nil, "", err
	}
	timingsPath := TimingsPath(path)
	timings, err := readTimings(timingsPath)
	missing := errors.Is(err, fs.ErrNotExist)
	if err != nil && !missing {
		return nil, "", err
	}
	if total > 1 {
		if missing {
			notice := fmt.Sprintf("No timings file at %q. Lane %q is sharded by test name hash. Run optimize-test-sharding on recent runs to balance it.", timingsPath, name)
			return NewAssigner(total, nil), notice, nil
		}
		if len(timings[name]) == 0 {
			return nil, "", fmt.Errorf("no timings for lane %q in %s: generate them with optimize-test-sharding", name, timingsPath)
		}
	}
	return NewAssigner(total, timings[name]), "", nil
}

// PackageLane returns the name of the lane that owns pkg and the manifest path.
func PackageLane(pkg string) (name, path string, err error) {
	config, path, err := findConfig()
	if err != nil {
		return "", "", err
	}
	for name, lane := range config.Lanes {
		if slices.Contains(lane.Packages, pkg) {
			return name, path, nil
		}
	}
	return "", "", fmt.Errorf("%w %q in %s", ErrPackageNotConfigured, pkg, path)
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
