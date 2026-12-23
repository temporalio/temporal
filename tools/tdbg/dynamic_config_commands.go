package tdbg

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/fatih/color"
	"github.com/urfave/cli/v2"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"
)

const dynamicConfigMaxReceiveSize = 16 << 20

var dynamicConfigDumpNote = fmt.Sprintf(
	"Note: This YAML dump contains configured values. Values from a file-based dynamic config client can be reloaded in that format. Dump responses are limited to %d MiB; larger responses cause the command to fail without writing YAML.",
	dynamicConfigMaxReceiveSize/(1<<20),
)

const dynamicConfigConstraintAliasNote = `Note: Constraint aliases: "taskType" -> runtime "TaskQueueType"; "historyTaskType" -> runtime "TaskType".`

var (
	dynamicConfigTaskTypeDescriptionPattern = regexp.MustCompile(
		`(^|[,{[:space:]][[:space:]]*)TaskType:`,
	)
	dynamicConfigTaskQueueTypeDescriptionPattern = regexp.MustCompile(
		`(^|[,{[:space:]][[:space:]]*)TaskQueueType:`,
	)
)

func newDynamicConfigCommands(clientFactory ClientFactory) []*cli.Command {
	return []*cli.Command{
		{
			Name:      "describe",
			Usage:     "Describe one dynamic config setting",
			UsageText: "tdbg dynamic-config describe [command options]\ntdbg dc describe [command options]",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:     FlagDynamicConfigKey,
					Aliases:  []string{"k"},
					Usage:    "Dynamic config key",
					Required: true,
				},
			},
			Action: func(c *cli.Context) error {
				return describeDynamicConfigSetting(c, clientFactory)
			},
		},
		{
			Name:      "dump-configured",
			Usage:     "Dump all configured dynamic config values",
			UsageText: "tdbg dynamic-config dump-configured [command options]\ntdbg dc dump-configured [command options]",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:  FlagOutputFilename,
					Usage: "Write YAML to this file (defaults to stdout)",
				},
			},
			Action: func(c *cli.Context) error {
				return dumpDynamicConfigValues(c, clientFactory)
			},
		},
	}
}

func describeDynamicConfigSetting(c *cli.Context, clientFactory ClientFactory) error {
	ctx, cancel := newContext(c)
	defer cancel()
	response, err := clientFactory.AdminClient(c).DescribeDynamicConfigSetting(
		ctx,
		&adminservice.DescribeDynamicConfigSettingRequest{Key: c.String(FlagDynamicConfigKey)},
	)
	if err != nil {
		return fmt.Errorf("unable to describe dynamic config setting: %w", err)
	}

	output, err := yaml.Marshal(struct {
		Key                   string `yaml:"key"`
		ValueType             string `yaml:"valueType"`
		ConstraintDescription string `yaml:"constraintDescription"`
	}{
		Key:                   response.GetKey(),
		ValueType:             response.GetValueType(),
		ConstraintDescription: formatConstraintDescriptionForYAML(response.GetConstraintDescription()),
	})
	if err != nil {
		return fmt.Errorf("unable to format dynamic config setting description: %w", err)
	}
	if err = printDynamicConfigNotes(c, dynamicConfigConstraintAliasNote); err != nil {
		return err
	}
	if _, err = c.App.Writer.Write(output); err != nil {
		return err
	}
	return nil
}

// This only changes diagnostic output from tdbg; server and runtime descriptions remain unchanged.
func formatConstraintDescriptionForYAML(description string) string {
	description = dynamicConfigTaskTypeDescriptionPattern.ReplaceAllString(description, "${1}historyTaskType:")
	return dynamicConfigTaskQueueTypeDescriptionPattern.ReplaceAllString(description, "${1}taskType:")
}

func printDynamicConfigNotes(c *cli.Context, notes ...string) error {
	noteBlock := color.New(color.FgYellow, color.Bold).Sprint(strings.Join(notes, "\n"))
	if _, err := fmt.Fprintf(c.App.ErrWriter, "\n%s\n\n", noteBlock); err != nil {
		return fmt.Errorf("unable to print dynamic config note: %w", err)
	}
	return nil
}

func dumpDynamicConfigValues(c *cli.Context, clientFactory ClientFactory) error {
	if _, err := fmt.Fprintln(c.App.ErrWriter, dynamicConfigDumpNote); err != nil {
		return fmt.Errorf("unable to print dynamic config dump note: %w", err)
	}

	ctx, cancel := newContext(c)
	defer cancel()
	response, err := clientFactory.AdminClient(c).DumpDynamicConfigValues(
		ctx,
		&adminservice.DumpDynamicConfigValuesRequest{},
		grpc.MaxCallRecvMsgSize(dynamicConfigMaxReceiveSize),
	)
	if err != nil {
		return fmt.Errorf("unable to dump dynamic config values: %w", err)
	}
	output, err := getOutputFile(c.String(FlagOutputFilename), c.App.Writer)
	if err != nil {
		return err
	}
	_, writeErr := output.Write(response.GetValues())
	closeErr := output.Close()
	if writeErr != nil {
		return fmt.Errorf("unable to write dynamic config values: %w", writeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("unable to close dynamic config output file: %w", closeErr)
	}
	return nil
}
