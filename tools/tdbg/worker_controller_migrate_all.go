package tdbg

import (
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/urfave/cli/v2"
	"go.temporal.io/api/serviceerror"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/server/api/adminservice/v1"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/status"
)

type wciVersion struct{ deploymentName, buildID string }

func (v wciVersion) String() string { return v.deploymentName + ":" + v.buildID }

// AdminMigrateAllWorkerControllerInstancesToCHASM asks every workflow-backed WCI in the namespace to hand over to
// CHASM: idle ones may not reach a continue-as-new for a long time on their own.
func AdminMigrateAllWorkerControllerInstancesToCHASM(c *cli.Context, clientFactory ClientFactory) error {
	ns, err := getRequiredOption(c, FlagNamespace)
	if err != nil {
		return err
	}
	if c.String(FlagWCIDeploymentName) != "" || c.String(FlagBuildID) != "" {
		return fmt.Errorf("--%s moves every instance; drop --%s and --%s", FlagAll, FlagWCIDeploymentName, FlagBuildID)
	}
	rps, concurrency := c.Int(FlagRPS), c.Int(FlagConcurrency)
	if rps <= 0 || concurrency <= 0 {
		return fmt.Errorf("--%s and --%s must be positive", FlagRPS, FlagConcurrency)
	}
	client := clientFactory.AdminClient(c)
	out := c.App.Writer

	versions, err := listWorkflowWCIs(c, client, ns)
	if err != nil {
		return err
	}
	if c.Bool(FlagDryRun) {
		for _, v := range versions {
			_, _ = fmt.Fprintf(out, "%s\twould migrate\n", v)
		}
		_, _ = fmt.Fprintf(out, "Dry run: %d workflow-backed instances in namespace %q.\n", len(versions), ns)
		return nil
	}

	limiter := rate.NewLimiter(rate.Limit(rps), 1)
	work := make(chan wciVersion)
	var mu sync.Mutex
	var migrating, skipped, failed int
	var wg sync.WaitGroup
	for range concurrency {
		wg.Go(func() {
			for v := range work {
				if err := limiter.Wait(c.Context); err != nil {
					return
				}
				ctx, cancel := newContext(c)
				_, err := client.MigrateWorkerControllerInstance(ctx, &adminservice.MigrateWorkerControllerInstanceRequest{
					Namespace:      ns,
					DeploymentName: v.deploymentName,
					BuildId:        v.buildID,
					Identity:       getCurrentUserFromEnv(),
					Target:         adminservice.MigrateWorkerControllerInstanceRequest_TARGET_CHASM,
				})
				cancel()
				outcome, skip := migrateOutcome(err)
				mu.Lock()
				switch {
				case err == nil:
					migrating++
				case skip:
					skipped++
				default:
					failed++
				}
				_, _ = fmt.Fprintf(out, "%s\t%s\n", v, outcome)
				mu.Unlock()
			}
		})
	}
	for _, v := range versions {
		select {
		case work <- v:
		case <-c.Done():
		}
	}
	close(work)
	wg.Wait()
	_, _ = fmt.Fprintf(out, "Namespace %q: %d migrating, %d skipped, %d failed.\n", ns, migrating, skipped, failed)
	if failed > 0 {
		return fmt.Errorf("%d worker controller instances failed to migrate", failed)
	}
	return c.Err()
}

// listWorkflowWCIs pages through the namespace's running WCIs and keeps the workflow-backed ones.
func listWorkflowWCIs(c *cli.Context, client adminservice.AdminServiceClient, ns string) ([]wciVersion, error) {
	var versions []wciVersion
	var token []byte
	for {
		ctx, cancel := newContext(c)
		resp, err := client.ListWorkerControllerInstances(ctx, &adminservice.ListWorkerControllerInstancesRequest{Namespace: ns, NextPageToken: token})
		cancel()
		if err != nil {
			return nil, fmt.Errorf("unable to list worker controller instances: %w", err)
		}
		for _, wci := range resp.GetInstances() {
			if wci.GetBackend() != "workflow" {
				continue
			}
			// The memo carrying the version is set shortly after the run starts.
			name := wci.GetDeploymentName()
			if name == "" {
				_, _ = fmt.Fprintf(c.App.Writer, "%s\tskipped: version not recorded yet\n", wci.GetInstanceId())
				continue
			}
			versions = append(versions, wciVersion{deploymentName: name, buildID: strings.TrimPrefix(wci.GetDeploymentVersion(), name+":")})
		}
		if token = resp.GetNextPageToken(); len(token) == 0 {
			return versions, nil
		}
	}
}

// migrateOutcome describes a migrate-to-chasm result; skip means the WCI can't or needn't move now.
func migrateOutcome(err error) (string, bool) {
	// The gRPC client returns status errors; classify them as the server sent them.
	if st, ok := status.FromError(err); ok && err != nil {
		err = serviceerror.FromStatus(st)
	}
	var notFound *serviceerror.NotFound
	var precondition *serviceerror.FailedPrecondition
	var unavailable *serviceerror.Unavailable
	switch {
	case err == nil:
		return "migrating at its next continue-as-new", false
	case errors.As(err, &notFound):
		return "skipped: no longer a workflow", true
	case errors.As(err, &unavailable) && strings.Contains(err.Error(), wciclient.ErrMigrationPending.Error()):
		return "skipped: mid-handover", true
	case errors.As(err, &precondition):
		return "skipped: " + precondition.Message, true
	default:
		return "failed: " + err.Error(), false
	}
}
