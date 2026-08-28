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
	}
	settingPrecedence struct {
		Name                   string
		GoArgs                 string
		ConstraintCombinations []constraintCombination
		PropertyFnArgs         []string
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
				Name:   "Bool",
				GoType: "bool",
			},
			{
				Name:   "Int",
				GoType: "int",
			},
			{
				Name:   "Float",
				GoType: "float64",
			},
			{
				Name:   "String",
				GoType: "string",
			},
			{
				Name:   "Duration",
				GoType: "time.Duration",
			},
			{
				Name:   "Map",
				GoType: "map[string]any",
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
				PropertyFnArgs:         []string{"constraints.Namespace"},
				GoArgs:                 "namespace string",
				ConstraintCombinations: []constraintCombination{{namespace}, {}},
			},
			{
				Name:                   "NamespaceID",
				PropertyFnArgs:         []string{"namespace.ID(constraints.NamespaceID)"},
				GoArgs:                 "namespaceID namespace.ID",
				ConstraintCombinations: []constraintCombination{{namespaceID}, {}},
			},
			{
				Name:   "TaskQueue",
				GoArgs: "namespace string, taskQueue string, taskQueueType enumspb.TaskQueueType",
				PropertyFnArgs: []string{
					"constraints.Namespace",
					"constraints.TaskQueueName",
					"constraints.TaskQueueType",
				},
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
				PropertyFnArgs:         []string{"constraints.ShardID"},
				GoArgs:                 "shardID int32",
				ConstraintCombinations: []constraintCombination{{shardID}, {}},
			},
			{
				Name:                   "TaskType",
				PropertyFnArgs:         []string{"constraints.TaskType"},
				GoArgs:                 "taskType enumsspb.TaskType",
				ConstraintCombinations: []constraintCombination{{historyTaskType}, {}},
			},
			{
				Name:           "Destination",
				PropertyFnArgs: []string{"constraints.Namespace", "constraints.Destination"},
				GoArgs:         "namespace string, destination string",
				ConstraintCombinations: []constraintCombination{
					{namespace, destination},
					{destination},
					{namespace},
					{},
				},
			},
			{
				Name:                   "ChasmTaskType",
				PropertyFnArgs:         []string{"constraints.ChasmTaskType"},
				GoArgs:                 "chasmTaskType string",
				ConstraintCombinations: []constraintCombination{{chasmTaskType}, {}},
			},
		}}
)

func main() {
	codegen.GenerateTemplateToFile(dynamicConfigTemplate, data, "", "setting")
}
