package tdbg

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/urfave/cli/v2"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/common/primitives/timestamp"
)

// Each command gets its own flags: urfave/cli keeps parse state on them.
func wciVersionFlags() []cli.Flag {
	return []cli.Flag{
		&cli.StringFlag{Name: FlagWCIDeploymentName, Usage: "Worker deployment name", Required: true},
		&cli.StringFlag{Name: FlagBuildID, Usage: "Worker deployment build ID", Required: true},
	}
}

func newAdminWorkerControllerCommands(clientFactory ClientFactory) []*cli.Command {
	return append(migrateWorkerControllerCommands(clientFactory),
		&cli.Command{
			Name:  "list",
			Usage: "List running worker controller instances on both backends. Workflow-backed rows carry status and version only",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    FlagVisibilityQuery,
					Aliases: FlagVisibilityQueryAlias,
					Usage: "Visibility query over WorkerControllerInstanceStatus, WCIValidationStatus, WCIComputeProviders, " +
						"WorkerDeploymentName, WorkerDeploymentVersion. Lists CHASM-backed instances only. Defaults to running instances on both backends",
				},
				&cli.IntFlag{Name: FlagPageSize, Value: 100, Usage: "Page size"},
				&cli.BoolFlag{Name: FlagMore, Usage: "Prompt for further pages"},
				&cli.BoolFlag{Name: FlagPrintJSON, Usage: "Print raw JSON"},
			},
			Action: func(c *cli.Context) error {
				return AdminListWorkerControllerInstances(c, clientFactory)
			},
		},
		newAdminWorkerControllerDescribeCommand(clientFactory),
	)
}

type compactWCIInfo struct {
	// Instance IDs repeat across namespaces.
	Namespace         string
	InstanceID        string
	Backend           string
	Status            string
	Validation        string
	Providers         string
	DeploymentVersion string
	LastUpdateTime    *time.Time
	StartTime         time.Time
	CloseTime         *time.Time
}

// AdminListWorkerControllerInstances lists a namespace's WCIs on both backends; a custom query lists CHASM only.
func AdminListWorkerControllerInstances(c *cli.Context, clientFactory ClientFactory) error {
	ns, err := getRequiredOption(c, FlagNamespace)
	if err != nil {
		return err
	}
	pageSize := c.Int(FlagPageSize)
	if pageSize <= 0 {
		return errors.New("page size must be positive")
	}
	tableView := !c.Bool(FlagPrintJSON)
	if c.String(FlagVisibilityQuery) != "" {
		_, _ = fmt.Fprintln(c.App.ErrWriter, "Custom query: listing CHASM-backed instances only.")
	}
	client := clientFactory.AdminClient(c)
	req := &adminservice.ListWorkerControllerInstancesRequest{
		Namespace: ns,
		Query:     c.String(FlagVisibilityQuery),
		PageSize:  int32(pageSize),
	}
	paginationFunc := func(token []byte) ([]any, []byte, error) {
		ctx, cancel := newContext(c)
		defer cancel()
		req.NextPageToken = token
		resp, err := client.ListWorkerControllerInstances(ctx, req)
		if err != nil {
			return nil, nil, err
		}
		var items []any
		for _, wci := range resp.GetInstances() {
			if !tableView {
				items = append(items, wci)
				continue
			}
			items = append(items, compactWCIInfo{
				Namespace:         ns,
				InstanceID:        wci.GetInstanceId(),
				Backend:           wci.GetBackend(),
				Status:            wci.GetStatus(),
				Validation:        wci.GetValidationStatus(),
				Providers:         strings.Join(wci.GetComputeProviders(), ","),
				DeploymentVersion: wci.GetDeploymentVersion(),
				LastUpdateTime:    timestamp.TimeValuePtr(wci.GetLastUpdateTime()),
				StartTime:         wci.GetStartTime().AsTime(),
				CloseTime:         timestamp.TimeValuePtr(wci.GetCloseTime()),
			})
		}
		return items, resp.GetNextPageToken(), nil
	}
	if err := paginate(c, paginationFunc, pageSize); err != nil {
		return fmt.Errorf("unable to list worker controller instances: %w", err)
	}
	return nil
}
