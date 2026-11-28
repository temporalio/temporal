package testshard

import (
	"bytes"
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

// WriteSalts atomically replaces the salts of the named lanes and keeps the
// file's comments and permissions.
func WriteSalts(path string, salts map[string]string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return fmt.Errorf("parsing %s: %w", path, err)
	}
	if len(doc.Content) == 0 {
		return fmt.Errorf("%s is empty", path)
	}
	lanes := mappingValue(doc.Content[0], "lanes")
	for name, salt := range salts {
		node := mappingValue(mappingValue(lanes, name), "salt")
		if node == nil {
			return fmt.Errorf("%s has no salt for lane %q", path, name)
		}
		node.Value = salt
	}
	var buf bytes.Buffer
	encoder := yaml.NewEncoder(&buf)
	encoder.SetIndent(2)
	if err := encoder.Encode(&doc); err != nil {
		return err
	}
	if err := encoder.Close(); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".test-shard-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(file.Name()) }()
	if err := file.Chmod(info.Mode().Perm()); err != nil {
		_ = file.Close()
		return err
	}
	if _, err := file.Write(buf.Bytes()); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

// mappingValue returns the value stored under key in a YAML mapping node, or nil.
func mappingValue(node *yaml.Node, key string) *yaml.Node {
	if node == nil || node.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value == key {
			return node.Content[i+1]
		}
	}
	return nil
}

var errPackageNotConfigured = errors.New("no sharding salt for package")

func packageSalt(pkg string) (string, error) {
	if path := os.Getenv(ConfigFileEnv); path != "" {
		return readPackageSalt(path, pkg)
	}
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		path := filepath.Join(dir, DefaultConfigFile)
		salt, err := readPackageSalt(path, pkg)
		if !errors.Is(err, os.ErrNotExist) {
			return salt, err
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("cannot find %s for package %q: %w", DefaultConfigFile, pkg, os.ErrNotExist)
		}
		dir = parent
	}
}

func readPackageSalt(path, pkg string) (string, error) {
	config, err := ReadConfig(path)
	if err != nil {
		return "", err
	}
	for _, lane := range config.Lanes {
		if slices.Contains(lane.Packages, pkg) {
			return lane.Salt, nil
		}
	}
	return "", fmt.Errorf("%w %q in %s", errPackageNotConfigured, pkg, path)
}
