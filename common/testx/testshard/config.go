package testshard

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// DefaultConfigFile is relative to the repository root.
const DefaultConfigFile = ".github/test-shard.json"

// ConfigFileEnv overrides the configuration file path used by FromTestEnv and FromEnvForPackage.
const ConfigFileEnv = "TESTSHARD_CONFIG_FILE"

// Config maps exact Go import paths to their sharding settings.
type Config struct {
	Packages map[string]PackageConfig `json:"packages"`
	Groups   map[string]GroupConfig   `json:"groups,omitempty"`
}

// PackageConfig holds the sharding settings for one package.
type PackageConfig struct {
	Salt  string `json:"salt,omitempty"`
	Group string `json:"group,omitempty"`
}

// GroupConfig holds the shared salt for packages that run in the same shard jobs.
type GroupConfig struct {
	Salt string `json:"salt"`
}

// ReadConfig loads package sharding settings from a configuration file.
func ReadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var config Config
	if err := json.Unmarshal(data, &config); err != nil {
		return Config{}, fmt.Errorf("parsing %s: %w", path, err)
	}
	if len(config.Packages) == 0 {
		return Config{}, fmt.Errorf("%s requires at least one package", path)
	}
	for name, group := range config.Groups {
		if strings.TrimSpace(name) == "" || strings.TrimSpace(group.Salt) == "" {
			return Config{}, fmt.Errorf("%s has an empty group name or salt", path)
		}
	}
	for pkg, settings := range config.Packages {
		if strings.TrimSpace(pkg) == "" {
			return Config{}, fmt.Errorf("%s has an empty package path", path)
		}
		if (strings.TrimSpace(settings.Salt) == "") == (settings.Group == "") {
			return Config{}, fmt.Errorf("%s: package %q requires exactly one salt or group", path, pkg)
		}
		if _, ok := config.Groups[settings.Group]; settings.Group != "" && !ok {
			return Config{}, fmt.Errorf("%s: package %q references unknown group %q", path, pkg, settings.Group)
		}
	}
	return config, nil
}

// WriteConfig atomically replaces the configuration file and keeps its permissions.
func WriteConfig(path string, config Config) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(config, "", "  ")
	if err != nil {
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
	if _, err := file.Write(append(data, '\n')); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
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
	settings, ok := config.Packages[pkg]
	if !ok {
		return "", fmt.Errorf("%w %q in %s", errPackageNotConfigured, pkg, path)
	}
	if settings.Group != "" {
		return config.Groups[settings.Group].Salt, nil
	}
	return settings.Salt, nil
}
