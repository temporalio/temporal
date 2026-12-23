package tdbg

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/fatih/color"
	"github.com/urfave/cli/v2"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"
)

const dynamicConfigMaxReceiveSize = 16 << 20

var dynamicConfigDumpNote = fmt.Sprintf(
	"Note: This YAML dump contains configured ConstrainedValues only and can be read by the file-based dynamic config client. It does not include registered setting defaults or resolved effective values. Use `tdbg dc get` to query the effective value used by the server. Dump responses are limited to %d MiB; larger responses cause the command to fail without writing YAML.",
	dynamicConfigMaxReceiveSize/(1<<20),
)

const dynamicConfigGetNote = "Note: Constraints not used by this setting are ignored. Use --verbose to inspect the constraint description and configured constrained values."
const dynamicConfigResolutionNote = "Note: The value is resolved by the contacted frontend using the registered setting default; it may differ from the effective value at other runtime call sites."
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
			Name:      "get",
			Usage:     "Get the effective value of one dynamic config key",
			UsageText: "tdbg dynamic-config get [command options]\ntdbg dc get [command options]",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:     FlagDynamicConfigKey,
					Aliases:  []string{"k"},
					Usage:    "Dynamic config key",
					Required: true,
				},
				&cli.StringFlag{
					Name:    FlagDynamicConfigConstraints,
					Aliases: []string{"c"},
					Usage:   `JSON object of dynamic config constraints, for example: '{"namespace":"my-namespace"}'`,
				},
				&cli.BoolFlag{
					Name:    FlagVerbose,
					Aliases: []string{"v"},
					Usage:   fmt.Sprintf("Show the key, effective value, query constraints, and configured constrained values as YAML (up to %d MiB per response)", dynamicConfigMaxReceiveSize/(1<<20)),
				},
			},
			Action: func(c *cli.Context) error {
				return getDynamicConfigValue(c, clientFactory)
			},
		},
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
			Name:      "dump",
			Usage:     "Dump all configured dynamic config values",
			UsageText: "tdbg dynamic-config dump [command options]\ntdbg dc dump [command options]",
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

func getDynamicConfigValue(c *cli.Context, clientFactory ClientFactory) error {
	constraintsJSON := c.String(FlagDynamicConfigConstraints)
	_, err := dynamicconfig.ParseAliasedConstraintsJSON(constraintsJSON)
	if err != nil {
		return fmt.Errorf("invalid dynamic config constraints: %w", err)
	}

	verbose := c.Bool(FlagVerbose)
	var callOptions []grpc.CallOption
	if verbose {
		callOptions = append(callOptions, grpc.MaxCallRecvMsgSize(dynamicConfigMaxReceiveSize))
	}
	ctx, cancel := newContext(c)
	defer cancel()
	response, err := clientFactory.AdminClient(c).GetDynamicConfigValue(
		ctx,
		&adminservice.GetDynamicConfigValueRequest{
			Key:                      c.String(FlagDynamicConfigKey),
			Constraints:              constraintsJSON,
			IncludeConstrainedValues: verbose,
		},
		callOptions...,
	)
	if err != nil {
		return fmt.Errorf("unable to get dynamic config value: %w", err)
	}
	if verbose {
		output, err := formatVerboseDynamicConfigValue(
			c.String(FlagDynamicConfigKey),
			constraintsJSON,
			response,
		)
		if err != nil {
			return err
		}
		notes := []string{dynamicConfigConstraintAliasNote, dynamicConfigResolutionNote}
		if strings.TrimSpace(constraintsJSON) != "" {
			notes = append(notes, dynamicConfigGetNote)
		}
		if err = printDynamicConfigNotes(c, notes...); err != nil {
			return err
		}
		if _, err = c.App.Writer.Write([]byte(output)); err != nil {
			return err
		}
		return nil
	}
	notes := []string{dynamicConfigResolutionNote}
	if strings.TrimSpace(constraintsJSON) != "" {
		notes = append(notes, dynamicConfigGetNote)
	}
	if err = printDynamicConfigNotes(c, notes...); err != nil {
		return err
	}
	if _, err := c.App.Writer.Write(response.GetValue()); err != nil {
		return err
	}
	if !strings.HasSuffix(string(response.GetValue()), "\n") {
		if _, err = fmt.Fprintln(c.App.Writer); err != nil {
			return err
		}
	}
	return nil
}

func formatVerboseDynamicConfigValue(
	key string,
	constraintsJSON string,
	response *adminservice.GetDynamicConfigValueResponse,
) (string, error) {
	var constraints map[string]any
	if strings.TrimSpace(constraintsJSON) != "" {
		decoder := json.NewDecoder(strings.NewReader(constraintsJSON))
		decoder.UseNumber()
		if err := decoder.Decode(&constraints); err != nil {
			return "", fmt.Errorf("unable to decode query constraints: %w", err)
		}
		for key, value := range constraints {
			if number, ok := value.(json.Number); ok {
				integer, err := number.Int64()
				if err != nil {
					return "", fmt.Errorf("invalid numeric query constraint %q: %w", key, err)
				}
				constraints[key] = integer
			}
		}
	}
	effectiveValue, err := decodeDynamicConfigYAML(response.GetValue())
	if err != nil {
		return "", fmt.Errorf("unable to decode effective value: %w", err)
	}
	constrainedValues, err := decodeDynamicConfigYAML(response.GetConstrainedValues())
	if err != nil {
		return "", fmt.Errorf("unable to decode configured values: %w", err)
	}
	output, err := yaml.Marshal(struct {
		Key                   string         `yaml:"key"`
		QueryConstraints      map[string]any `yaml:"queryConstraints"`
		ConstraintDescription string         `yaml:"constraintDescription"`
		EffectiveValue        yaml.Node      `yaml:"effectiveValue"`
		ConstrainedValues     yaml.Node      `yaml:"constrainedValues"`
	}{
		Key:                   key,
		QueryConstraints:      constraints,
		ConstraintDescription: formatConstraintDescriptionForYAML(response.GetConstraintDescription()),
		EffectiveValue:        effectiveValue,
		ConstrainedValues:     constrainedValues,
	})
	if err != nil {
		return "", fmt.Errorf("unable to encode verbose dynamic config value: %w", err)
	}
	return string(output), nil
}

func decodeDynamicConfigYAML(data []byte) (yaml.Node, error) {
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil {
		return yaml.Node{}, err
	}
	if len(document.Content) == 0 {
		return yaml.Node{}, nil
	}
	return *document.Content[0], nil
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
