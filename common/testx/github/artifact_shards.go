package github

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

var (
	labeledShardIndex  = regexp.MustCompile(`(?:^|[-_])shard[-_]?([0-9]+)(?:[-_]|$)`)
	trailingShardIndex = regexp.MustCompile(`[-_]([0-9]+)$`)
	tripleDash         = regexp.MustCompile(`-{3,}`)
)

// ShardIndex parses the zero-based shard index in an artifact name, preferring a labeled
// index over a trailing number.
func ShardIndex(artifactName string) (int, bool) {
	_, text := splitArtifactShard(artifactName)
	index, err := strconv.Atoi(text)
	return index, err == nil
}

func splitArtifactShard(name string) (variant, index string) {
	if parts := strings.SplitN(name, "--", 5); len(parts) == 5 {
		name = parts[4]
	}
	if match := labeledShardIndex.FindStringSubmatchIndex(name); match != nil {
		return name[:match[0]] + "-" + name[match[1]:], name[match[2]:match[3]]
	}
	if match := trailingShardIndex.FindStringSubmatchIndex(name); match != nil {
		return name[:match[0]], name[match[2]:match[3]]
	}
	return name, ""
}

// ValidateShardArtifacts requires exactly one artifact for each of the count zero-based shards.
func ValidateShardArtifacts(artifacts []Artifact, count int) error {
	if len(artifacts) != count {
		return fmt.Errorf("expected %d shard artifacts, found %d", count, len(artifacts))
	}
	seen := make(map[int]string, count)
	for _, artifact := range artifacts {
		_, indexText := splitArtifactShard(artifact.Name)
		if indexText == "" {
			return fmt.Errorf("artifact %q is missing a shard index", artifact.Name)
		}
		index, err := strconv.Atoi(indexText)
		if err != nil || index >= count {
			return fmt.Errorf("artifact %q has a shard index outside [0, %d)", artifact.Name, count)
		}
		if previous, ok := seen[index]; ok {
			return fmt.Errorf("multiple artifacts for shard %d: %q and %q", index, previous, artifact.Name)
		}
		seen[index] = artifact.Name
	}
	return nil
}

// GroupByVariant groups the artifacts of one run by what they share besides the shard index and
// the job, for example the database that the shards ran against.
func GroupByVariant(artifacts []Artifact) map[string][]Artifact {
	variants := make(map[string][]Artifact)
	for _, artifact := range artifacts {
		name, _ := splitArtifactShard(artifact.Name)
		name = tripleDash.ReplaceAllString(name, "--")
		variants[name] = append(variants[name], artifact)
	}
	return variants
}
