package tdbg

import (
	"fmt"

	"github.com/urfave/cli/v2"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
)

const dynamicConfigMaxReceiveSize = 16 << 20

var dynamicConfigDumpNote = fmt.Sprintf(
	"Note: This YAML dump contains configured values. Values from a file-based dynamic config client can be reloaded in that format. Dump responses are limited to %d MiB; larger responses cause the command to fail without writing YAML.",
	dynamicConfigMaxReceiveSize/(1<<20),
)

func newDynamicConfigCommands(clientFactory ClientFactory) []*cli.Command {
	return []*cli.Command{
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
