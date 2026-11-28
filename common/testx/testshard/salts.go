package testshard

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// DefaultSaltFile is relative to the repository root.
const DefaultSaltFile = ".github/test-shard-salt.json"

// SaltFileEnv overrides the manifest path used by FromEnvForPackage.
const SaltFileEnv = "TESTSHARD_SALT_FILE"

// Salts maps exact Go import paths to the salts used to shard those packages.
type Salts struct {
	Packages map[string]string `json:"packages"`
}

// ReadSalts loads the package salts from a manifest.
func ReadSalts(path string) (Salts, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Salts{}, err
	}
	var salts Salts
	if err := json.Unmarshal(data, &salts); err != nil {
		return Salts{}, fmt.Errorf("parsing %s: %w", path, err)
	}
	if len(salts.Packages) == 0 {
		return Salts{}, fmt.Errorf("%s requires at least one package", path)
	}
	for pkg, salt := range salts.Packages {
		if strings.TrimSpace(pkg) == "" || strings.TrimSpace(salt) == "" {
			return Salts{}, fmt.Errorf("%s has an empty package path or salt", path)
		}
	}
	return salts, nil
}

// WriteSalts atomically replaces the manifest and keeps its permissions.
func WriteSalts(path string, salts Salts) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(salts, "", "  ")
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".test-shard-salt-*")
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

func packageSalt(pkg string) (string, error) {
	if path := os.Getenv(SaltFileEnv); path != "" {
		return readPackageSalt(path, pkg)
	}
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		path := filepath.Join(dir, DefaultSaltFile)
		salt, err := readPackageSalt(path, pkg)
		if !errors.Is(err, os.ErrNotExist) {
			return salt, err
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("cannot find %s for package %q: %w", DefaultSaltFile, pkg, os.ErrNotExist)
		}
		dir = parent
	}
}

func readPackageSalt(path, pkg string) (string, error) {
	salts, err := ReadSalts(path)
	if err != nil {
		return "", err
	}
	salt, ok := salts.Packages[pkg]
	if !ok {
		return "", fmt.Errorf("no sharding salt for package %q in %s", pkg, path)
	}
	return salt, nil
}
