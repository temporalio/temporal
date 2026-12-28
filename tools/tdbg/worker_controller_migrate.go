package tdbg

import (
	"fmt"

	"github.com/urfave/cli/v2"
	"go.temporal.io/server/api/adminservice/v1"
)

func migrateWorkerControllerCommands(clientFactory ClientFactory) []*cli.Command {
	return []*cli.Command{
		{
			Name:  "migrate-to-workflow",
			Usage: "Move a CHASM-backed worker controller instance back to its workflow. Close the workflow-to-CHASM migration gate for it first",
			Flags: wciVersionFlags(),
			Action: func(c *cli.Context) error {
				return AdminMigrateWorkerControllerInstance(c, clientFactory, adminservice.MigrateWorkerControllerInstanceRequest_TARGET_WORKFLOW)
			},
		},
		{
			Name: "migrate-to-chasm",
			Usage: "Ask a workflow-backed worker controller instance, or with --all every one in the namespace, to hand over to CHASM " +
				"at its next continue-as-new. Bypasses the migration rollout gate; CHASM routing must be on",
			Flags: []cli.Flag{
				&cli.StringFlag{Name: FlagWCIDeploymentName, Usage: "Worker deployment name"},
				&cli.StringFlag{Name: FlagBuildID, Usage: "Worker deployment build ID"},
				&cli.BoolFlag{Name: FlagAll, Usage: "Every workflow-backed instance in the namespace"},
				&cli.BoolFlag{Name: FlagDryRun, Usage: "With --all: list the instances without migrating them"},
				&cli.IntFlag{Name: FlagRPS, Value: 1, Usage: "With --all: migration requests per second"},
				&cli.IntFlag{Name: FlagConcurrency, Value: 1, Usage: "With --all: migration requests in flight"},
			},
			Action: func(c *cli.Context) error {
				if c.Bool(FlagAll) {
					return AdminMigrateAllWorkerControllerInstancesToCHASM(c, clientFactory)
				}
				if c.String(FlagWCIDeploymentName) == "" || c.String(FlagBuildID) == "" {
					return fmt.Errorf("set --%s and --%s, or --%s", FlagWCIDeploymentName, FlagBuildID, FlagAll)
				}
				return AdminMigrateWorkerControllerInstance(c, clientFactory, adminservice.MigrateWorkerControllerInstanceRequest_TARGET_CHASM)
			},
		},
	}
}

// AdminMigrateWorkerControllerInstance moves one WCI to the target backend.
func AdminMigrateWorkerControllerInstance(c *cli.Context, clientFactory ClientFactory, target adminservice.MigrateWorkerControllerInstanceRequest_Target) error {
	ns, err := getRequiredOption(c, FlagNamespace)
	if err != nil {
		return err
	}
	deploymentName, buildID := c.String(FlagWCIDeploymentName), c.String(FlagBuildID)

	ctx, cancel := newContext(c)
	defer cancel()
	if _, err := clientFactory.AdminClient(c).MigrateWorkerControllerInstance(ctx, &adminservice.MigrateWorkerControllerInstanceRequest{
		Namespace:      ns,
		DeploymentName: deploymentName,
		BuildId:        buildID,
		Identity:       getCurrentUserFromEnv(),
		Target:         target,
	}); err != nil {
		return fmt.Errorf("unable to migrate worker controller instance: %w", err)
	}
	backend := "its workflow"
	if target == adminservice.MigrateWorkerControllerInstanceRequest_TARGET_CHASM {
		backend = "CHASM"
	}
	_, _ = fmt.Fprintf(c.App.Writer, "Initiated migration of worker controller instance %s:%s in namespace %q to %s.\n", deploymentName, buildID, ns, backend)
	return nil
}
