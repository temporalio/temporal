package testshard

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// DefaultConfigFile is relative to the repository root.
const DefaultConfigFile = ".github/test-shard.yml"

// ConfigFileEnv overrides the configuration file path used by FromTestEnv and FromEnvForPackage.
const ConfigFileEnv = "TESTSHARD_CONFIG_FILE"

// Config describes the sharded CI lanes of a repository.
type Config struct {
	Lanes map[string]Lane `yaml:"lanes"`
}

// Lane is a set of Go packages that run in the same shard jobs. The packages
// share the shard count and salt.
type Lane struct {
	Shards   int      `yaml:"shards"`
	Salt     string   `yaml:"salt"`
	Packages []string `yaml:"packages"`
}

// ReadConfig loads lane settings from a configuration file.
func ReadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var config Config
	if err := yaml.Unmarshal(data, &config); err != nil {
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
		if lane.Shards < 1 {
			return Config{}, fmt.Errorf("%s: lane %q requires a positive shard count", path, name)
		}
		if strings.TrimSpace(lane.Salt) == "" {
			return Config{}, fmt.Errorf("%s: lane %q requires a salt", path, name)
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

var errPackageNotConfigured = errors.New("no sharding settings for package")

// packageAssigner returns the assigner of the lane that owns pkg, for the given shard count.
func packageAssigner(pkg string, total int) (*Assigner, error) {
	if path := os.Getenv(ConfigFileEnv); path != "" {
		return readPackageAssigner(path, pkg, total)
	}
	dir, err := os.Getwd()
	if err != nil {
		return nil, err
	}
	for {
		path := filepath.Join(dir, DefaultConfigFile)
		assigner, err := readPackageAssigner(path, pkg, total)
		if !errors.Is(err, os.ErrNotExist) {
			return assigner, err
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return nil, fmt.Errorf("cannot find %s for package %q: %w", DefaultConfigFile, pkg, os.ErrNotExist)
		}
		dir = parent
	}
}

func readPackageAssigner(path, pkg string, total int) (*Assigner, error) {
	config, err := ReadConfig(path)
	if err != nil {
		return nil, err
	}
	for name, lane := range config.Lanes {
		if !slices.Contains(lane.Packages, pkg) {
			continue
		}
		lanes, err := ReadTimings(TimingsPath(path))
		if err != nil {
			return nil, err
		}
		return NewAssigner(lane.Salt, total, lanes[name]), nil
	}
	return nil, fmt.Errorf("%w %q in %s", errPackageNotConfigured, pkg, path)
}
