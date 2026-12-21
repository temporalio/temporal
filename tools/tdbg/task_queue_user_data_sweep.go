package tdbg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/urfave/cli/v2"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	taskqueuemigration "go.temporal.io/server/chasm/lib/taskqueue/migration"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/codec"
	"go.temporal.io/server/common/util"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type (
	// taskQueueUserDataSweepReport is the JSON report of `tdbg taskqueue sweep-user-data`.
	taskQueueUserDataSweepReport struct {
		Namespace string `json:"namespace"`
		Populate  bool   `json:"populate"`
		RPS       int    `json:"rps"`
		// Scanned counts the legacy rows read from the inventory.
		Scanned int `json:"scanned"`
		// Skipped counts families with no migrated payload in either store.
		Skipped int `json:"skipped"`
		// Loaded counts families described through Matching, including already loaded families.
		Loaded int `json:"loaded"`
		// Verified counts families whose CHASM UserData equals legacy storage.
		Verified int `json:"verified"`
		// Failed counts failed inventory requests and family comparisons.
		Failed int `json:"failed"`
		// Mismatched counts differences between stores or in the data Matching serves.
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
	var matching workflowservice.WorkflowServiceClient
	if c.Bool(FlagPopulate) {
		matching = clientFactory.WorkflowClient(c)
	}
	report := &taskQueueUserDataSweepReport{Namespace: namespace, Populate: c.Bool(FlagPopulate), RPS: c.Int(FlagRPS)}

	sweepErr := func() error {
		var nextPageToken []byte
		for {
			page, err := sweepRPC(c, client.ListTaskQueueUserDataEntries, &adminservice.ListTaskQueueUserDataEntriesRequest{
				Namespace: namespace, PageSize: int32(c.Int(FlagPageSize)), NextPageToken: nextPageToken,
			})
			if err != nil {
				err = fmt.Errorf("unable to list task queue user data entries: %w", err)
				report.Failed++
				report.Failure = &taskQueueUserDataSweepFailure{Error: err.Error()}
				return err
			}
			for _, entry := range page.GetEntries() {
				report.Scanned++
				// Cleared rows need a CHASM read too. A failed unset can leave a stale child.
				if err := limiter.Wait(c.Context); err != nil {
					report.Failed++
					report.Failure = &taskQueueUserDataSweepFailure{TaskQueue: entry.GetTaskQueue(), Error: err.Error()}
					return err
				}
				if !verifyTaskQueueUserDataEntry(c, client, matching, report, entry.GetTaskQueue()) {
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

// Each attempt gets a fresh RPC deadline. The caller's context still bounds the
// entire sweep. Comparison failures are successful RPCs and never enter this retry loop.
func sweepRPC[Req, Resp any](
	c *cli.Context,
	call func(context.Context, *Req, ...grpc.CallOption) (*Resp, error),
	req *Req,
) (*Resp, error) {
	policy := backoff.NewExponentialRetryPolicy(250 * time.Millisecond).WithMaximumAttempts(4)
	return backoff.ThrottleRetryContextWithReturn(c.Context, func(ctx context.Context) (*Resp, error) {
		rpcCtx, cancel := context.WithTimeout(ctx, contextTimeout(c, defaultContextTimeout))
		defer cancel()
		return call(rpcCtx, req)
	}, policy, func(err error) bool {
		return c.Err() == nil && (errors.Is(err, context.DeadlineExceeded) || common.IsRetryableRPCError(err))
	})
}

// verifyTaskQueueUserDataEntry updates the report for one family and returns whether the sweep
// may continue.
func verifyTaskQueueUserDataEntry(
	c *cli.Context,
	client adminservice.AdminServiceClient,
	matching workflowservice.WorkflowServiceClient,
	report *taskQueueUserDataSweepReport,
	taskQueue string,
) bool {
	req := &adminservice.VerifyTaskQueueUserDataMigrationRequest{Namespace: report.Namespace, TaskQueue: taskQueue}
	response, err := sweepRPC(c, client.VerifyTaskQueueUserDataMigration, req)
	if err == nil && matching != nil {
		response, err = verifyMatchingData(c, client, matching, req, response, report)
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
		// Both persisted copies have no migrated payload.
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

// verifyMatchingData checks what callers see as well as both persisted copies.
// Describe can populate a cold queue, so reject existing drift before the first load.
func verifyMatchingData(
	c *cli.Context,
	client adminservice.AdminServiceClient,
	matching workflowservice.WorkflowServiceClient,
	req *adminservice.VerifyTaskQueueUserDataMigrationRequest,
	before *adminservice.VerifyTaskQueueUserDataMigrationResponse,
	report *taskQueueUserDataSweepReport,
) (*adminservice.VerifyTaskQueueUserDataMigrationResponse, error) {
	var previous []string
	delays := taskqueuemigration.VerificationDelays()
	for attempt, delay := range delays {
		switch before.GetState() {
		case enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MATCH, enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MISSING:
		default:
			return before, nil
		}
		if len(previous) > 0 {
			if err := util.InterruptibleSleep(c.Context, delay); err != nil {
				return nil, err
			}
		}

		perType := before.GetLegacy().GetPerType()
		var fields []string
		for _, typ := range slices.Sorted(maps.Keys(perType)) {
			desc, err := sweepRPC(c, matching.DescribeTaskQueue, &workflowservice.DescribeTaskQueueRequest{
				Namespace: req.GetNamespace(), TaskQueue: &taskqueuepb.TaskQueue{Name: req.GetTaskQueue()},
				TaskQueueType: enumspb.TaskQueueType(typ), ReportConfig: true,
			})
			if err != nil {
				return nil, fmt.Errorf("describe task queue type %d: %w", typ, err)
			}
			// Describe exposes config, but only the admin read includes deployment membership.
			served, err := sweepRPC(c, client.GetTaskQueueUserData, &adminservice.GetTaskQueueUserDataRequest{
				Namespace: req.GetNamespace(), TaskQueue: req.GetTaskQueue(), TaskQueueType: enumspb.TaskQueueType(typ),
			})
			if err != nil {
				return nil, fmt.Errorf("read Matching user data for type %d: %w", typ, err)
			}
			got, want := taskqueuemigration.MigratedType(served.GetUserData()), perType[typ]
			config := desc.GetConfig()
			if proto.Size(config) == 0 {
				config = nil
			}
			if !proto.Equal(config, want.GetConfig()) || !proto.Equal(got.GetConfig(), want.GetConfig()) {
				fields = append(fields, fmt.Sprintf("matching.per_type[%d].config", typ))
			}
			if !proto.Equal(got.GetDeploymentData(), want.GetDeploymentData()) {
				fields = append(fields, fmt.Sprintf("matching.per_type[%d].deployment_data", typ))
			}
		}
		if attempt == 0 {
			report.Loaded++
		}

		after, err := sweepRPC(c, client.VerifyTaskQueueUserDataMigration, req)
		if err != nil || after.GetState() != enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MATCH {
			return after, err
		}
		// Discard comparisons that raced a legacy update. Otherwise allow a lagging
		// partition to catch up before reporting the same mismatch twice.
		if before.GetLegacy().GetVersion() != after.GetLegacy().GetVersion() {
			previous = nil
		} else if len(fields) == 0 {
			return after, nil
		} else if attempt == len(delays)-1 && slices.Equal(fields, previous) {
			after.State = enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MISMATCH
			after.DifferingFields = fields
			return after, nil
		} else {
			previous = fields
		}
		before = after
	}
	return nil, errors.New("task queue user data kept changing during the Matching check")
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
	response, err := sweepRPC(c, clientFactory.AdminClient(c).VerifyTaskQueueUserDataMigration, &adminservice.VerifyTaskQueueUserDataMigrationRequest{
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
