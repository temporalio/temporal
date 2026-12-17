package matching

import (
	"cmp"
	"slices"

	enumspb "go.temporal.io/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

const deploymentMergeSampleLimit = 10

type deploymentMergeKey struct {
	taskQueueType int32
	deployment    string
	kind          string
	buildID       string
}

type deploymentMergeValue struct {
	present bool
	message revisionedProto
}

func (v deploymentMergeValue) revision() int64 {
	if v.message == nil {
		return 0
	}
	return v.message.GetRevisionNumber()
}

func (v deploymentMergeValue) matches(other deploymentMergeValue) bool {
	if !other.present {
		return false
	}
	// Cloning a protobuf map can turn a nil value into an empty message without changing its content.
	if v.message == nil || other.message == nil {
		return proto.Size(v.message) == 0 && proto.Size(other.message) == 0
	}
	return proto.Equal(v.message, other.message)
}

type deploymentMergeEntry struct {
	key        deploymentMergeKey
	values     [3]deploymentMergeValue
	outcome    string
	resultFrom string
}

func summarizeDeploymentMerge(incoming, cached, result *persistencespb.TaskQueueUserData) map[string]any {
	entries := indexDeploymentMergeEntries([3]*persistencespb.TaskQueueUserData{incoming, cached, result})
	if len(entries) == 0 {
		return nil
	}

	counts := make(map[string]int)
	sample := make([]deploymentMergeEntry, 0, min(deploymentMergeSampleLimit, len(entries)))
	for key, values := range entries {
		outcome, resultFrom := classifyDeploymentMerge(values[0], values[1], values[2])
		counts[outcome]++
		if outcome == "unchanged" {
			continue
		}
		entry := deploymentMergeEntry{key: key, values: values, outcome: outcome, resultFrom: resultFrom}
		index, _ := slices.BinarySearchFunc(sample, entry, compareDeploymentMergeEntries)
		if index == deploymentMergeSampleLimit {
			continue
		}
		if len(sample) == deploymentMergeSampleLimit {
			sample = sample[:deploymentMergeSampleLimit-1]
		}
		sample = slices.Insert(sample, index, entry)
	}

	fields := make([]map[string]any, 0, len(sample))
	for _, entry := range sample {
		fields = append(fields, entry.fields())
	}
	return map[string]any{
		"counts":    counts,
		"entries":   fields,
		"truncated": len(entries)-counts["unchanged"] > len(sample),
	}
}

func indexDeploymentMergeEntries(snapshots [3]*persistencespb.TaskQueueUserData) map[deploymentMergeKey][3]deploymentMergeValue {
	entries := make(map[deploymentMergeKey][3]deploymentMergeValue)
	for side, snapshot := range snapshots {
		add := func(key deploymentMergeKey, message revisionedProto) {
			values := entries[key]
			values[side] = deploymentMergeValue{present: true, message: message}
			entries[key] = values
		}
		for taskQueueType, data := range snapshot.GetPerType() {
			for name, deployment := range data.GetDeploymentData().GetDeploymentsData() {
				key := deploymentMergeKey{taskQueueType: taskQueueType, deployment: name}
				if routing := deployment.GetRoutingConfig(); routing != nil {
					key.kind = "routing_config"
					add(key, routing)
				}
				key.kind = "version"
				for buildID, version := range deployment.GetVersions() {
					key.buildID = buildID
					if version == nil {
						add(key, nil)
					} else {
						add(key, version)
					}
				}
			}
		}
	}
	return entries
}

func classifyDeploymentMerge(incoming, cached, result deploymentMergeValue) (outcome, resultFrom string) {
	if !result.present {
		switch {
		case !cached.present:
			return "incoming_only_discarded", ""
		case !incoming.present:
			return "cached_only_dropped", ""
		default:
			return "unexpected", ""
		}
	}

	matchesIncoming := result.matches(incoming)
	matchesCached := result.matches(cached)
	switch {
	case matchesIncoming && matchesCached:
		return "unchanged", ""
	case !matchesIncoming && !matchesCached:
		return "unexpected", ""
	case !cached.present:
		return "added_from_incoming", ""
	case !incoming.present:
		return "cached_only_kept", ""
	}

	if matchesIncoming {
		return classifyDeploymentMergeRevision(incoming, cached, "incoming", "newer_incoming_taken", "older_incoming_taken")
	}
	return classifyDeploymentMergeRevision(cached, incoming, "cached", "newer_cached_kept", "older_cached_kept")
}

func classifyDeploymentMergeRevision(selected, other deploymentMergeValue, side, newer, older string) (outcome, resultFrom string) {
	switch cmp.Compare(selected.revision(), other.revision()) {
	case 1:
		return newer, ""
	case -1:
		return older, ""
	default:
		return "same_revision_differs", side
	}
}

func compareDeploymentMergeEntries(a, b deploymentMergeEntry) int {
	return cmp.Or(
		cmp.Compare(deploymentMergePriority(a.outcome), deploymentMergePriority(b.outcome)),
		cmp.Compare(a.key.taskQueueType, b.key.taskQueueType),
		cmp.Compare(a.key.deployment, b.key.deployment),
		cmp.Compare(a.key.kind, b.key.kind),
		cmp.Compare(a.key.buildID, b.key.buildID),
	)
}

func deploymentMergePriority(outcome string) int {
	switch outcome {
	case "unexpected":
		return 0
	case "same_revision_differs":
		return 1
	case "older_incoming_taken", "older_cached_kept":
		return 2
	case "cached_only_dropped":
		return 3
	case "cached_only_kept":
		return 4
	case "incoming_only_discarded":
		return 5
	default:
		return 6
	}
}

func (entry deploymentMergeEntry) fields() map[string]any {
	key := entry.key
	fields := map[string]any{
		"task_queue_type": cmp.Or(enumspb.TaskQueueType_name[key.taskQueueType], enumspb.TaskQueueType(key.taskQueueType).String()),
		"kind":            key.kind,
		"deployment":      key.deployment,
		"outcome":         entry.outcome,
	}
	if key.kind == "version" {
		fields["build_id"] = key.buildID
	}
	for i, field := range [3]string{"incoming_revision", "cached_revision", "result_revision"} {
		value := entry.values[i]
		if value.present {
			if value.message == nil {
				fields[field] = nil
			} else {
				fields[field] = value.revision()
			}
		}
	}
	if entry.resultFrom != "" {
		fields["result_from"] = entry.resultFrom
	}
	return fields
}
