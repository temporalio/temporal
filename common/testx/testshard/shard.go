// Package testshard distributes tests across CI shards using full test names and a salt.
package testshard

import (
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// Selections live until their owning test's cleanup, including all of its subtests.
var selectedTests sync.Map

// Shard selects tests for one shard. Its zero value selects every test.
type Shard struct {
	index int
	total int
	salt  string
}

// FromEnv reads TESTSHARD_COUNT and the zero-based TESTSHARD_INDEX.
// Sharding is disabled when either variable is empty.
// A non-empty salt is required when sharding is enabled.
// The salt is appended to the full test name before hashing with 32-bit FNV-1a.
func FromEnv(salt string) (Shard, error) {
	return fromEnv(func() (string, error) { return salt, nil })
}

// FromEnvForPackage uses the salt configured for pkg, its exact Go import path.
// It searches parent directories for [DefaultConfigFile] unless [ConfigFileEnv] is set.
// When sharding is disabled, it does not read a manifest.
func FromEnvForPackage(pkg string) (Shard, error) {
	return fromEnv(func() (string, error) { return packageSalt(pkg) })
}

var testEnvShard = sync.OnceValues(fromTestEnv)

// FromTestEnv uses the current Go test binary's import path to select its salt.
// Test binaries outside the configuration run unsharded. It caches the result
// for the lifetime of the test binary.
func FromTestEnv() (Shard, error) {
	return testEnvShard()
}

const shardCountEnv, shardIndexEnv = "TESTSHARD_COUNT", "TESTSHARD_INDEX"

func fromTestEnv() (Shard, error) {
	if os.Getenv(shardCountEnv) == "" || os.Getenv(shardIndexEnv) == "" {
		return Shard{}, nil
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return Shard{}, errors.New("missing Go test binary build information")
	}
	// go test builds a main package whose import path ends in .test.
	pkg, ok := strings.CutSuffix(info.Path, ".test")
	if !ok || pkg == "" {
		return Shard{}, fmt.Errorf("cannot determine test package from build path %q", info.Path)
	}
	salt, err := packageSalt(pkg)
	if errors.Is(err, errPackageNotConfigured) || (errors.Is(err, os.ErrNotExist) && os.Getenv(ConfigFileEnv) == "") {
		return Shard{}, nil
	}
	if err != nil {
		return Shard{}, err
	}
	return FromEnv(salt)
}

func fromEnv(resolveSalt func() (string, error)) (Shard, error) {
	totalStr := os.Getenv(shardCountEnv)
	indexStr := os.Getenv(shardIndexEnv)
	if totalStr == "" || indexStr == "" {
		return Shard{}, nil
	}
	total, err := strconv.Atoi(totalStr)
	if err != nil {
		return Shard{}, fmt.Errorf("parsing %s: %w", shardCountEnv, err)
	}
	if total < 1 {
		return Shard{}, fmt.Errorf("%s must be positive: %d", shardCountEnv, total)
	}
	index, err := strconv.Atoi(indexStr)
	if err != nil {
		return Shard{}, fmt.Errorf("parsing %s: %w", shardIndexEnv, err)
	}
	if index < 0 || index >= total {
		return Shard{}, fmt.Errorf("%s out of bounds: %d must be in [0, %d)", shardIndexEnv, index, total)
	}
	salt, err := resolveSalt()
	if err != nil {
		return Shard{}, err
	}
	if salt == "" {
		return Shard{}, errors.New("sharding salt is required")
	}
	return Shard{index: index, total: total, salt: salt}, nil
}

// SkipUnlessInShard reads shard configuration and skips t if it belongs to another shard.
// Invalid configuration fails the test.
func SkipUnlessInShard(t *testing.T, salt string) {
	t.Helper()
	shard, err := FromEnv(salt)
	if err != nil {
		t.Fatal(err)
	}
	shard.SkipUnlessInShard(t)
}

// SkipUnlessInTestShard uses [FromTestEnv] and skips t if it belongs to another shard.
// Invalid configuration fails the test.
func SkipUnlessInTestShard(t *testing.T) {
	t.Helper()
	shard, err := FromTestEnv()
	if err != nil {
		t.Fatal(err)
	}
	shard.SkipUnlessInShard(t)
}

// ShouldRunTest reports whether the full test name should run on this shard.
func (s Shard) ShouldRunTest(testName string) bool {
	return s.total == 0 || alreadySelected(testName) || s.testIndex(testName) == s.index
}

// SkipUnlessInShard skips t if its full name belongs to another shard.
// Once selected, t and its descendants retain that decision across later sharding checks.
func (s Shard) SkipUnlessInShard(t *testing.T) {
	t.Helper()
	if s.total == 0 || alreadySelected(t.Name()) {
		return
	}
	index := s.testIndex(t.Name())
	if index != s.index {
		t.Skipf("Skipping %s in test shard %d/%d (it runs in %d)", t.Name(), s.index+1, s.total, index+1)
	}
	selectedTests.Store(t.Name(), struct{}{})
	t.Cleanup(func() { selectedTests.Delete(t.Name()) })
	t.Logf("Running %s in test shard %d/%d", t.Name(), s.index+1, s.total)
}

func (s Shard) testIndex(name string) int {
	return Index(name, s.salt, s.total)
}

// Index returns the zero-based shard for a test name. Count must be positive.
//
// It maps the hash to a shard with its high bits. The low bits of FNV-1a only
// depend on the low bits of the input, so a plain modulo would assign tests to
// shards the same way for every salt when the count is a power of two.
func Index(name, salt string, count int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(name + salt))
	return int(uint64(h.Sum32()) * uint64(count) >> 32)
}

func alreadySelected(name string) bool {
	for {
		if _, ok := selectedTests.Load(name); ok {
			return true
		}
		index := strings.LastIndexByte(name, '/')
		if index < 0 {
			return false
		}
		name = name[:index]
	}
}
