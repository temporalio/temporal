// Package testshard distributes tests across CI shards using full test names and a timing table.
package testshard

import (
	"errors"
	"fmt"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"testing"

	"go.temporal.io/testx/testshard/internal/lanes"
)

// Selections live until their owning test's cleanup, including all of its subtests.
var selectedTests sync.Map

// shard selects tests for one shard. Its zero value selects every test.
type shard struct {
	index    int
	total    int
	pkg      string
	assigner *lanes.Assigner
	listFile string
}

var testEnvShard = sync.OnceValues(fromTestEnv)

// ValidateTestEnv checks the shard configuration for the current Go test binary
// and caches the result for its lifetime. When TESTSHARD_COUNT and TESTSHARD_INDEX
// are set, or when TESTSHARD_LIST_FILE is set, a missing manifest is an error.
// Packages outside the manifest run unsharded.
func ValidateTestEnv() error {
	_, err := testEnvShard()
	return err
}

const shardCountEnv, shardIndexEnv = "TESTSHARD_COUNT", "TESTSHARD_INDEX"

// ListFileEnv specifies the file to which tests append their sharding units in list mode.
const ListFileEnv = "TESTSHARD_LIST_FILE"

// fromTestEnv uses the current Go test binary's import path to select its lane.
// It searches parent directories for [lanes.DefaultConfigFile] unless
// [lanes.ConfigFileEnv] is set. It reads a manifest only when sharding or listing is enabled.
func fromTestEnv() (shard, error) {
	listFile := os.Getenv(ListFileEnv)
	if listFile != "" && (os.Getenv(shardCountEnv) != "" || os.Getenv(shardIndexEnv) != "") {
		return shard{}, fmt.Errorf("%s cannot be combined with %s or %s", ListFileEnv, shardCountEnv, shardIndexEnv)
	}
	index, total, err := parseShardEnv()
	if err != nil || (total == 0 && listFile == "") {
		return shard{}, err
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return shard{}, errors.New("missing Go test binary build information")
	}
	// go test builds a main package whose import path ends in .test.
	pkg, ok := strings.CutSuffix(info.Path, ".test")
	if !ok || pkg == "" {
		return shard{}, fmt.Errorf("cannot determine test package from build path %q", info.Path)
	}
	s, err := configureShard(pkg, index, total, listFile)
	if errors.Is(err, lanes.ErrNoConfig) {
		env := shardCountEnv + "/" + shardIndexEnv
		if listFile != "" {
			env = ListFileEnv
		}
		return shard{}, fmt.Errorf("sharding was requested through %s but %w (expected %s). Set %s to specify a manifest",
			env, err, lanes.DefaultConfigFile, lanes.ConfigFileEnv)
	}
	if errors.Is(err, lanes.ErrPackageNotConfigured) {
		return shard{}, nil
	}
	if err != nil {
		return shard{}, err
	}
	return s, nil
}

func configureShard(pkg string, index, total int, listFile string) (shard, error) {
	if listFile != "" {
		_, _, err := lanes.PackageLane(pkg)
		return shard{pkg: pkg, listFile: listFile}, err
	}
	assigner, notice, err := lanes.PackageAssigner(pkg, total)
	if notice != "" {
		_, _ = fmt.Fprintln(os.Stderr, notice)
	}
	return shard{index: index, total: total, pkg: pkg, assigner: assigner}, err
}

// parseShardEnv reads the shard count and zero-based index. Sharding is disabled
// when either variable is empty.
func parseShardEnv() (index, total int, err error) {
	totalStr := os.Getenv(shardCountEnv)
	indexStr := os.Getenv(shardIndexEnv)
	if totalStr == "" || indexStr == "" {
		return 0, 0, nil
	}
	total, err = strconv.Atoi(totalStr)
	if err != nil {
		return 0, 0, fmt.Errorf("parsing %s: %w", shardCountEnv, err)
	}
	if total < 1 {
		return 0, 0, fmt.Errorf("%s must be positive: %d", shardCountEnv, total)
	}
	index, err = strconv.Atoi(indexStr)
	if err != nil {
		return 0, 0, fmt.Errorf("parsing %s: %w", shardIndexEnv, err)
	}
	if index < 0 || index >= total {
		return 0, 0, fmt.Errorf("%s out of bounds: %d must be in [0, %d)", shardIndexEnv, index, total)
	}
	return index, total, nil
}

// SkipUnlessInTestShard skips t if its full name belongs to another shard.
// Tests with a recorded timing use their lane's assignment. Other tests are
// assigned by their full name. Invalid configuration fails the test.
// In list mode, it records the sharding unit and skips the test.
func SkipUnlessInTestShard(t *testing.T) {
	t.Helper()
	shard, err := testEnvShard()
	if err != nil {
		t.Fatal(err)
	}
	shard.skipUnlessInShard(t)
}

// skipUnlessInShard skips t if its full name belongs to another shard.
// Once selected, t and its descendants retain that decision across later sharding checks.
func (s shard) skipUnlessInShard(t *testing.T) {
	t.Helper()
	if (s.total == 0 && s.listFile == "") || alreadySelected(t.Name()) {
		return
	}
	if s.listFile != "" {
		if err := lanes.AppendUnit(s.listFile, s.pkg, t.Name()); err != nil {
			t.Fatalf("recording sharding unit %s: %v", t.Name(), err)
		}
		// Skipping the outermost caller prevents its descendants from becoming units.
		t.Skipf("Listing %s for test sharding", t.Name())
	}
	index := s.testIndex(t.Name())
	if index != s.index {
		t.Skip(lanes.SkipMessage(t.Name(), s.index+1, s.total, index+1))
	}
	selectedTests.Store(t.Name(), struct{}{})
	t.Cleanup(func() { selectedTests.Delete(t.Name()) })
	t.Logf("Running %s in test shard %d/%d", t.Name(), s.index+1, s.total)
}

func (s shard) testIndex(name string) int {
	return s.assigner.Shard(s.pkg, name)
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
