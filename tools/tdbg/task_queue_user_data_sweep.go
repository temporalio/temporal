package tdbg

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/urfave/cli/v2"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/codec"
	"golang.org/x/time/rate"
)

type (
	// taskQueueUserDataSweepReport is the JSON report of `tdbg taskqueue sweep-user-data`.
	taskQueueUserDataSweepReport struct {
		Namespace string `json:"namespace"`
		// Scanned counts the legacy rows read from the inventory.
		Scanned int `json:"scanned"`
		// Skipped counts rows without migrated data, which need no CHASM UserData.
		Skipped int `json:"skipped"`
		// Loaded counts successful Matching load requests, including already loaded families.
		Loaded int `json:"loaded"`
		// Verified counts families whose CHASM UserData equals legacy storage.
		Verified int `json:"verified"`
		// Failed counts failed inventory requests and family comparisons.
		Failed int `json:"failed"`
		// Mismatched counts the failed families whose CHASM UserData exists but differs.
		Mismatched int `json:"mismatched"`
		// Complete is true when the whole inventory was scanned without a failure.
		Complete bool                           `json:"complete"`
		Failure  *taskQueueUserDataSweepFailure `json:"failure,omitempty"`
	}

	taskQueueUserDataSweepFailure struct {
		TaskQueue string `json:"taskQueue,omitempty"`
		// Error records inventory and verification failures.
		Error      string          `json:"error,omitempty"`
		Comparison json.RawMessage `json:"comparison,omitempty"`
	}
)

var errTaskQueueUserDataSweepFailed = errors.New("task queue user data sweep stopped at the first failed comparison")

// AdminSweepTaskQueueUserData checks that every legacy task queue user data row of a namespace
// with migrated data has equal UserData in CHASM. It stops at the first failure.
func AdminSweepTaskQueueUserData(c *cli.Context, clientFactory ClientFactory) error {
	namespace, err := getRequiredOption(c, FlagNamespace)
	if err != nil {
		return err
	}
	if c.Int(FlagRPS) <= 0 {
		return errors.New("--rps must be positive")
	}
	limiter := rate.NewLimiter(rate.Limit(c.Int(FlagRPS)), 1)
	client := clientFactory.AdminClient(c)
	report := &taskQueueUserDataSweepReport{Namespace: namespace}

	sweepErr := func() error {
		var nextPageToken []byte
		for {
			page, err := listTaskQueueUserDataEntries(c, client, namespace, nextPageToken)
			if err != nil {
				err = fmt.Errorf("unable to list task queue user data entries: %w", err)
				report.Failed++
				report.Failure = &taskQueueUserDataSweepFailure{Error: err.Error()}
				return err
			}
			for _, entry := range page.GetEntries() {
				report.Scanned++
				if !entry.GetHasMigratedData() {
					report.Skipped++
					continue
				}
				if err := limiter.Wait(c.Context); err != nil {
					report.Failed++
					report.Failure = &taskQueueUserDataSweepFailure{TaskQueue: entry.GetTaskQueue(), Error: err.Error()}
					return err
				}
				if !verifyTaskQueueUserDataEntry(c, client, report, entry.GetTaskQueue()) {
					return errTaskQueueUserDataSweepFailed
				}
			}
			nextPageToken = page.GetNextPageToken()
			if len(nextPageToken) == 0 {
				report.Complete = true
				return nil
			}
		}
	}()

	prettyPrintJSONObject(c, report)
	return sweepErr
}

func listTaskQueueUserDataEntries(
	c *cli.Context,
	client adminservice.AdminServiceClient,
	namespace string,
	nextPageToken []byte,
) (*adminservice.ListTaskQueueUserDataEntriesResponse, error) {
	ctx, cancel := newContext(c)
	defer cancel()
	return client.ListTaskQueueUserDataEntries(ctx, &adminservice.ListTaskQueueUserDataEntriesRequest{
		Namespace:     namespace,
		PageSize:      int32(c.Int(FlagPageSize)),
		NextPageToken: nextPageToken,
	})
}

// verifyTaskQueueUserDataEntry updates the report for one family and returns whether the sweep
// may continue.
func verifyTaskQueueUserDataEntry(
	c *cli.Context,
	client adminservice.AdminServiceClient,
	report *taskQueueUserDataSweepReport,
	taskQueue string,
) bool {
	ctx, cancel := newContext(c)
	defer cancel()
	req := &adminservice.VerifyTaskQueueUserDataMigrationRequest{Namespace: report.Namespace, TaskQueue: taskQueue}
	response, err := client.VerifyTaskQueueUserDataMigration(ctx, req)
	if err == nil && response.GetState() == enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MISSING && c.Bool(FlagPopulate) {
		// Matching owns population. Its cached response cannot establish that the write succeeded.
		_, err = client.GetTaskQueueUserData(ctx, &adminservice.GetTaskQueueUserDataRequest{
			Namespace: report.Namespace, TaskQueue: taskQueue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		})
		if err == nil {
			report.Loaded++
			response, err = client.VerifyTaskQueueUserDataMigration(ctx, req)
		}
	}
	if err != nil {
		report.Failed++
		report.Failure = &taskQueueUserDataSweepFailure{TaskQueue: taskQueue, Error: err.Error()}
		return false
	}

	switch response.GetState() {
	case enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MATCH:
		report.Verified++
		return true
	case enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_EMPTY:
		// The row was emptied after the inventory read it.
		report.Skipped++
		return true
	case enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MISMATCH:
		report.Mismatched++
	default:
	}
	report.Failed++
	report.Failure = &taskQueueUserDataSweepFailure{TaskQueue: taskQueue}
	comparison, err := codec.NewJSONPBEncoder().Encode(response)
	if err != nil {
		report.Failure.Error = fmt.Sprintf("unable to encode comparison: %v", err)
	} else {
		report.Failure.Comparison = comparison
	}
	return false
}

// AdminVerifyTaskQueueUserDataMigration compares one family's legacy user data with CHASM.
func AdminVerifyTaskQueueUserDataMigration(c *cli.Context, clientFactory ClientFactory) error {
	namespace, err := getRequiredOption(c, FlagNamespace)
	if err != nil {
		return err
	}
	taskQueue, err := getRequiredOption(c, FlagTaskQueue)
	if err != nil {
		return err
	}
	ctx, cancel := newContext(c)
	defer cancel()
	response, err := clientFactory.AdminClient(c).VerifyTaskQueueUserDataMigration(ctx, &adminservice.VerifyTaskQueueUserDataMigrationRequest{
		Namespace: namespace,
		TaskQueue: taskQueue,
	})
	if err != nil {
		return fmt.Errorf("unable to verify task queue user data migration: %w", err)
	}
	prettyPrintJSONObject(c, response)
	switch response.GetState() {
	case enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MATCH, enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_EMPTY:
		return nil
	default:
		return fmt.Errorf("task queue %q verification failed: %s", taskQueue, response.GetState())
	}
}
