package main

import (
	_ "embed"

	"go.temporal.io/server/cmd/tools/codegen"
)

type (
	settingType struct {
		Name      string
		GoType    string
		IsGeneric bool
		Uncached  bool
	}
	settingPrecedence struct {
		Name                   string
		GoArgs                 string
		ConstraintCombinations []constraintCombination
	}

	constraintCombination []constraintField

	constraintField struct {
		Name  string
		Value string
	}

	dynamicConfigData struct {
		Types       []settingType
		Precedences []settingPrecedence
	}
)

var (
	//go:embed dynamic_config.tmpl
	dynamicConfigTemplate string

	namespace       = constraintField{"Namespace", "namespace"}
	namespaceID     = constraintField{"NamespaceID", "namespaceID.String()"}
	taskQueue       = constraintField{"TaskQueueName", "taskQueue"}
	taskQueueType   = constraintField{"TaskQueueType", "taskQueueType"}
	shardID         = constraintField{"ShardID", "shardID"}
	historyTaskType = constraintField{"TaskType", "taskType"}
	destination     = constraintField{"Destination", "destination"}
	chasmTaskType   = constraintField{"ChasmTaskType", "chasmTaskType"}

	data = dynamicConfigData{
		Types: []settingType{
			{
				Name:     "Bool",
				GoType:   "bool",
				Uncached: true,
			},
			{
				Name:     "Int",
				GoType:   "int",
				Uncached: true,
			},
			{
				Name:     "Float",
				GoType:   "float64",
				Uncached: true,
			},
			{
				Name:     "String",
				GoType:   "string",
				Uncached: true,
			},
			{
				Name:   "Duration",
				GoType: "time.Duration",
			},
			{
				Name:     "Map",
				GoType:   "map[string]any",
				Uncached: true,
			},
			{
				Name:      "Typed",
				GoType:    "<generic>",
				IsGeneric: true, // this one is treated differently
			},
		},
		Precedences: []settingPrecedence{
			{
				Name:                   "Global",
				GoArgs:                 "",
				ConstraintCombinations: []constraintCombination{{}},
			},
			{
				Name:                   "Namespace",
				GoArgs:                 "namespace string",
				ConstraintCombinations: []constraintCombination{{namespace}, {}},
			},
			{
				Name:                   "NamespaceID",
				GoArgs:                 "namespaceID namespace.ID",
				ConstraintCombinations: []constraintCombination{{namespaceID}, {}},
			},
			{
				Name:   "TaskQueue",
				GoArgs: "namespace string, taskQueue string, taskQueueType enumspb.TaskQueueType",
				// A task-queue-name-only filter applies to a single task queue name across all
				// namespaces, with higher precedence than a namespace-only filter. This is intended to
				// be used by the default partition count and is probably not useful otherwise.
				ConstraintCombinations: []constraintCombination{
					{namespace, taskQueue, taskQueueType},
					{namespace, taskQueue},
					{taskQueue},
					{namespace},
					{},
				},
			},
			{
				Name:                   "ShardID",
				GoArgs:                 "shardID int32",
				ConstraintCombinations: []constraintCombination{{shardID}, {}},
			},
			{
				Name:                   "TaskType",
				GoArgs:                 "taskType enumsspb.TaskType",
				ConstraintCombinations: []constraintCombination{{historyTaskType}, {}},
			},
			{
				Name:   "Destination",
				GoArgs: "namespace string, destination string",
				ConstraintCombinations: []constraintCombination{
					{namespace, destination},
					{destination},
					{namespace},
					{},
				},
			},
			{
				Name:                   "ChasmTaskType",
				GoArgs:                 "chasmTaskType string",
				ConstraintCombinations: []constraintCombination{{chasmTaskType}, {}},
			},
		}}
)

func main() {
	codegen.GenerateTemplateToFile(dynamicConfigTemplate, data, "", "setting")
}
