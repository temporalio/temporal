package tdbg

import (
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/urfave/cli/v2"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/service/history/tasks"
	"go.uber.org/multierr"
)

func getCommands(
	clientFactory ClientFactory,
	dlqServiceProvider *DLQServiceProvider,
	taskCategoryRegistry tasks.TaskCategoryRegistry,
	prompterFactory PrompterFactory,
	taskBlobEncoder TaskBlobEncoder,
	namespaceReplicationOptions namespaceReplicationOptions,
) []*cli.Command {
	return []*cli.Command{
		{
			Name:        "namespace",
			Usage:       "Run admin operations on namespaces",
			Subcommands: newNamespaceReplicationCommands(clientFactory, namespaceReplicationOptions, prompterFactory),
		},
		{
			Name:        "execution",
			Aliases:     []string{"e", "w", "workflow"},
			Usage:       "Run admin operation on an execution (workflow)",
			Subcommands: newAdminExecutionCommands(clientFactory, prompterFactory),
		},
		{
			Name:        "shard",
			Aliases:     []string{"s"},
			Usage:       "Run admin operation on specific shard",
			Subcommands: newAdminShardManagementCommands(clientFactory, taskCategoryRegistry),
		},
		{
			Name:        "history-host",
			Aliases:     []string{"hh"},
			Usage:       "Run admin operation on history host",
			Subcommands: newAdminHistoryHostCommands(clientFactory),
		},
		{
			Name:        "taskqueue",
			Aliases:     []string{"tq"},
			Usage:       "Run admin operation on taskQueue",
			Subcommands: newAdminTaskQueueCommands(clientFactory),
		},
		{
			Name:        "membership",
			Aliases:     []string{"m"},
			Usage:       "Run admin operation on membership",
			Subcommands: newAdminMembershipCommands(clientFactory),
		},
		{
			Name:        "dlq",
			Usage:       "Run admin operation on DLQ",
			Subcommands: newAdminDLQCommands(dlqServiceProvider, taskCategoryRegistry),
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:  FlagDLQVersion,
					Usage: "Version of DLQ to manage, options: v1, v2",
					Value: "v2",
				},
			},
		},
		{
			Name:        "schedule",
			Aliases:     []string{"sch"},
			Usage:       "Run admin operation on a schedule",
			Subcommands: newAdminScheduleCommands(clientFactory),
		},
		{
			Name:        "delegated-batch",
			Usage:       "Delegate workflow or activity termination or deletion from a user namespace to temporal-system",
			Subcommands: newAdminBatchCommands(clientFactory, prompterFactory),
		},
		{
			Name:        "visibility",
			Aliases:     []string{"vis"},
			Usage:       "Run admin operation on visibility",
			Subcommands: newAdminVisibilityCommands(clientFactory),
		},
		{
			Name:        "worker-deployment",
			Aliases:     []string{"wd"},
			Usage:       "Run admin operation on a Worker Deployment",
			Subcommands: newAdminWorkerDeploymentCommands(clientFactory),
		},
		{
			Name:        "decode",
			Usage:       "Decode payload",
			Subcommands: newDecodeCommands(taskBlobEncoder),
		},
	}
}

func newAdminExecutionCommands(clientFactory ClientFactory, prompterFactory PrompterFactory) []*cli.Command {
	return []*cli.Command{
		{
			Name:  "import",
			Usage: "import workflow history to database",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    FlagWorkflowID,
					Aliases: FlagWorkflowIDAlias,
					Usage:   "Workflow ID",
				},
				&cli.StringFlag{
					Name:    FlagRunID,
					Aliases: FlagRunIDAlias,
					Usage:   "Run ID",
				},
				&cli.StringFlag{
					Name:  FlagInputFilename,
					Usage: "input file",
				}},
			Action: func(c *cli.Context) error {
				return AdminImportWorkflow(c, clientFactory)
			},
		},
		{
			Name:  "show",
			Usage: "show workflow history from database",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    FlagWorkflowID,
					Aliases: FlagWorkflowIDAlias,
					Usage:   "Workflow ID",
				},
				&cli.StringFlag{
					Name:    FlagRunID,
					Aliases: FlagRunIDAlias,
					Usage:   "Run ID",
				},
				&cli.Int64Flag{
					Name:  FlagMinEventID,
					Usage: "Minimum event ID to be included in the history",
				},
				&cli.Int64Flag{
					Name:  FlagMaxEventID,
					Usage: "Maximum event ID to be included in the history",
					Value: 1<<63 - 1,
				},
				&cli.Int64Flag{
					Name:  FlagMinEventVersion,
					Usage: "Start event version to be included in the history",
				},
				&cli.Int64Flag{
					Name:  FlagMaxEventVersion,
					Usage: "End event version to be included in the history",
				},
				&cli.StringFlag{
					Name:  FlagOutputFilename,
					Usage: "output file",
				},
				&cli.BoolFlag{
					Name:  FlagDecode,
					Usage: "Automatically decode payload data to JSON",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminShowWorkflow(c, clientFactory)
			},
		},
		{
			Name:    "describe",
			Aliases: []string{"d"},
			Usage:   "Describe internal information of Temporal execution",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    FlagBusinessID,
					Aliases: FlagBusinessIDAlias,
					Usage:   "Business ID (Workflow ID)",
				},
				&cli.StringFlag{
					Name:    FlagRunID,
					Aliases: FlagRunIDAlias,
					Usage:   "Run ID (optional, uses latest if not specified)",
				},
				&cli.StringFlag{
					Name:        FlagArchetype,
					Usage:       "Fully qualified archetype name of the execution",
					DefaultText: chasm.WorkflowArchetype,
				},
				&cli.UintFlag{
					Name:  FlagArchetypeID,
					Usage: "Archetype ID (optional, overrides --archetype if specified)",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminDescribeExecution(c, clientFactory)
			},
		},
		{
			Name:  "scan-nexus-chasm",
			Usage: "Read-only snapshot scan for running workflows with old pending CHASM-backed Nexus operations; results require operator review",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    FlagVisibilityQuery,
					Aliases: FlagVisibilityQueryAlias,
					Value:   "ExecutionStatus = 'Running'",
					Usage:   "Additional Visibility query. The scanner always restricts results to running workflows old enough to contain a qualifying operation.",
				},
				&cli.IntFlag{
					Name:  FlagListRPS,
					Value: 2,
					Usage: "Maximum Visibility list requests per second.",
				},
				&cli.IntFlag{
					Name:  FlagRPS,
					Value: 5,
					Usage: "Maximum combined DescribeMutableState and history requests per second.",
				},
				&cli.IntFlag{
					Name:  FlagWorkers,
					Value: 4,
					Usage: "Maximum executions inspected concurrently.",
				},
				&cli.DurationFlag{
					Name:  FlagMinPendingAge,
					Value: 10 * time.Minute,
					Usage: "Minimum age for selecting a pending CHASM Nexus operation as a candidate; age alone does not prove it is stuck.",
				},
				&cli.IntFlag{
					Name:  FlagPageSize,
					Value: 100,
					Usage: "Visibility page size. A checkpoint is emitted only after the whole page is processed.",
				},
				&cli.IntFlag{
					Name:  FlagMaxHistoryPages,
					Value: 100,
					Usage: "Maximum reverse-history pages read per matching execution.",
				},
				&cli.StringFlag{
					Name:  FlagResumeToken,
					Usage: "Opaque resume token from a prior checkpoint record. Resume continues the original time-bounded snapshot.",
				},
				&cli.StringFlag{
					Name:  FlagOutput,
					Value: "jsonl",
					Usage: "Output format. Only jsonl is supported.",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminScanNexusChasm(c, clientFactory)
			},
		},
		{
			Name:    "refresh-tasks",
			Aliases: []string{"rt"},
			Usage:   "Refreshes all the tasks of a workflow",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    FlagWorkflowID,
					Aliases: FlagWorkflowIDAlias,
					Usage:   "Workflow ID",
				},
				&cli.StringFlag{
					Name:    FlagRunID,
					Aliases: FlagRunIDAlias,
					Usage:   "Run ID",
				},
				&cli.StringFlag{
					Name:        FlagArchetype,
					Usage:       "Fully qualified archetype name of the execution",
					DefaultText: chasm.WorkflowArchetype,
				},
				&cli.UintFlag{
					Name:  FlagArchetypeID,
					Usage: "Archetype ID (optional, overrides --archetype if specified)",
				},
				&cli.StringFlag{
					Name:  FlagVisibilityQuery,
					Usage: "Visibility query to select workflows. With --all-namespaces, the query cannot filter on custom search attributes; only system and predefined search attributes are supported. Set an accurate query (e.g. WorkflowType, TaskQueue, StartTime) so only the necessary executions are selected",
				},
				&cli.BoolFlag{
					Name:  FlagAllNamespaces,
					Usage: "Select executions in all namespaces, including temporal-system; requires --query. --namespace, TEMPORAL_CLI_NAMESPACE, --workflow-id and --run-id are ignored",
				},
				&cli.StringFlag{
					Name:  FlagReason,
					Usage: "Reason for starting the batch job",
				},
				&cli.StringFlag{
					Name:  FlagJobID,
					Usage: "Optional job ID (auto-generated if not provided)",
				},
			},
			Action: func(c *cli.Context) error {
				return adminRefreshWorkflowTasks(c, clientFactory, prompterFactory(c))
			},
		},
		{
			Name:    "rebuild",
			Aliases: []string{},
			Usage:   "Rebuild a workflow mutable state using persisted history events",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    FlagWorkflowID,
					Aliases: FlagWorkflowIDAlias,
					Usage:   "Workflow ID",
				},
				&cli.StringFlag{
					Name:    FlagRunID,
					Aliases: FlagRunIDAlias,
					Usage:   "Run ID",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminRebuildMutableState(c, clientFactory)
			},
		},
		{
			Name:    "replicate",
			Aliases: []string{},
			Usage:   "Force replicate a workflow by generating replication tasks",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    FlagWorkflowID,
					Aliases: FlagWorkflowIDAlias,
					Usage:   "Workflow ID",
				},
				&cli.StringFlag{
					Name:    FlagRunID,
					Aliases: FlagRunIDAlias,
					Usage:   "Run ID",
				},
				&cli.StringFlag{
					Name:        FlagArchetype,
					Usage:       "Fully qualified archetype name of the execution",
					DefaultText: chasm.WorkflowArchetype,
				},
				&cli.UintFlag{
					Name:  FlagArchetypeID,
					Usage: "Archetype ID (optional, overrides --archetype if specified)",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminReplicateWorkflow(c, clientFactory)
			},
		},
		{
			Name:    "delete",
			Aliases: []string{"del"},
			Usage:   "Delete current workflow execution and the mutableState record",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:  FlagNamespaceID,
					Usage: "Namespace ID. Use it to delete leftover data of a namespace that no longer exists",
				},
				&cli.StringFlag{
					Name:    FlagWorkflowID,
					Aliases: FlagWorkflowIDAlias,
					Usage:   "Workflow ID",
				},
				&cli.StringFlag{
					Name:    FlagRunID,
					Aliases: FlagRunIDAlias,
					Usage:   "Run ID",
				},
				&cli.StringFlag{
					Name:        FlagArchetype,
					Usage:       "Fully qualified archetype name of the execution",
					DefaultText: chasm.WorkflowArchetype,
				},
				&cli.UintFlag{
					Name:  FlagArchetypeID,
					Usage: "Archetype ID (optional, overrides --archetype if specified)",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminDeleteWorkflow(c, clientFactory, prompterFactory(c))
			},
		},
	}
}

func newAdminWorkerDeploymentCommands(clientFactory ClientFactory) []*cli.Command {
	return []*cli.Command{
		{
			Name:  "describe",
			Usage: "Print a Worker Deployment's state as JSON, including its version count, as of the start of its current (or given) run",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:     FlagNamespace,
					Usage:    "Namespace name",
					Required: true,
				},
				&cli.StringFlag{
					Name:     FlagDeploymentName,
					Usage:    "Worker Deployment name",
					Required: true,
				},
				&cli.StringFlag{
					Name:    FlagRunID,
					Aliases: FlagRunIDAlias,
					Usage:   "Run ID of the Worker Deployment workflow (default: current run)",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminDescribeWorkerDeployment(c, clientFactory)
			},
		},
	}
}

func newAdminScheduleCommands(clientFactory ClientFactory) []*cli.Command {
	return []*cli.Command{
		{
			Name:  "migrate",
			Usage: "Migrate a schedule between V1 (workflow-backed) and V2 (CHASM)",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    FlagScheduleID,
					Aliases: FlagScheduleIDAlias,
					Usage:   "Schedule ID (single-schedule mode)",
				},
				&cli.StringFlag{
					Name: FlagTarget,
					// Not marked Required here: it is validated (and required) by
					// parseMigrateTarget when the migrate action itself runs. Marking it
					// Required at the CLI level would also apply to the "status" subcommand
					// below, which has no use for --target.
					Usage: "Target scheduler implementation: chasm, workflow",
				},
				&cli.BoolFlag{
					Name: FlagFromVisibility,
					Usage: "Select schedules from visibility instead of --schedule-id, scoped to --namespace. " +
						"The default query is chosen from --target: migrating to chasm selects running V1 schedules, " +
						"migrating to workflow selects running V2 schedules. Override with --query",
				},
				&cli.StringFlag{
					Name: FlagVisibilityQuery,
					Usage: "Visibility query used with --from-visibility, overriding the target-based default. The defaults are:\n" +
						"\tV1 (workflow-backed): TemporalNamespaceDivision = 'TemporalScheduler' AND ExecutionStatus = 'Running'\n" +
						"\tV2 (CHASM):           TemporalNamespaceDivision = '<scheduler-archetype-id>' AND ExecutionStatus = 'Running'",
				},
				&cli.BoolFlag{
					Name:  FlagExecute,
					Usage: "Perform the migration. Without this flag, --from-visibility and stdin modes only print what they would do (dry-run)",
				},
				&cli.IntFlag{
					Name:  FlagWorkers,
					Value: defaultMigrateWorkers,
					Usage: "Number of concurrent workers migrating schedules in --from-visibility and stdin modes",
				},
				&cli.StringFlag{
					Name:  FlagOutputLog,
					Usage: "Path to write a structured (JSON lines) log of each migration result in --from-visibility and stdin modes",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminMigrateSchedule(c, clientFactory)
			},
			Subcommands: []*cli.Command{
				{
					Name: "status",
					Usage: "Show counts of V1 (workflow-backed) and V2 (CHASM) schedules in --namespace, from visibility. " +
						"With --schedule-id, instead reports the migration status of that one schedule (V1, V2, or sentinel).",
					Flags: []cli.Flag{
						&cli.StringFlag{
							Name:    FlagScheduleID,
							Aliases: FlagScheduleIDAlias,
							Usage:   "Schedule ID to check the migration status of a single schedule, instead of namespace-wide counts",
						},
					},
					Action: func(c *cli.Context) error {
						return AdminScheduleStatus(c, clientFactory)
					},
				},
			},
		},
		{
			Name:  "audit",
			Usage: "Audit a namespace's schedules for missed runs in a time window",
			Description: `Lists every schedule in the target namespace(s), computes the nominal times each spec should have
produced in the audit window, and classifies each against actual workflow executions found in visibility.
Designed to answer: did the scheduler start workflows when it should have, during a specific time range?

Input and output both stream: schedules are described and filtered as they page in, then visibility is queried in
bounded batches of 25 and results are classified, so large namespaces use bounded memory without one query per schedule.

OUTPUT FORMAT
  JSONL streamed to stdout: one self-contained JSON object per flagged schedule (redirect to a file if desired).
  Rows are emitted in completion order (NOT sorted) as each schedule finishes; pipe through 'sort' or 'jq -s' if you
  need a stable order. Each object is the full analysis result -- identity, audit window, every input used, and the
  classification -- so a verdict can be inspected or replayed offline. Fields:
    namespace, schedule_id, workflow_type
    window {start, end}            the audited time range; for a closed schedule it ends at its close time
    as_of                         stable observation time used for trailing-edge maturity
    audit_status                   complete or inconclusive_schedule_changed
    delay_threshold                effective late threshold (defaults to 1m when the flag is unset)
    overlap_policy                 the schedule's overlap policy (short name, e.g. BufferAll)
    overlap_class                  how that policy treats overlaps, which drives classification:
                                     drops       Skip / BufferOne -- overlapping fires can be dropped for good
                                     delays      BufferAll -- every overlap runs later
                                     replaces    CancelOther / TerminateOther -- only the newest queued overlap runs
                                     concurrent  AllowAll -- overlaps run immediately
    catchup_window                 the schedule's configured catchupWindow (Go duration string, e.g. "1m0s")
    paused                         whether the schedule is currently paused (only audited with --include-paused)
    create_time, update_time       schedule create/update times (null if unknown)
    closed                         true for a closed schedule (--closed); the columns below are set only then
    run_id                         the closed schedule's run ID
    close_time                     when the schedule closed
    closed_by                      how it closed, from its event log: idle, migration (V2 -> V1), sentinel, or other
    armed_late                     the idle deadline was before a buffered start's fire time -- the race's signature
    idle_close_time                the idle task's deadline
    expected, actual, matched      scheduled times; unique workflows observed; scheduled times matched to a workflow
    missed                         total unmatched scheduled times
    counts {on_time, late, delayed_overlap, real_miss, skip_overlap, pending, awaiting_start,
            inconclusive_overlap, paused, idle_dropped, dropped_on_close, unverified_on_close}
    misses [{nominal, category}]   every unmatched scheduled time and why:
                                     real_miss                      no workflow and the policy doesn't justify a skip
                                                                    (a delays/concurrent policy, or a drops policy with
                                                                    nothing running). Warrants investigation.
                                     skip_overlap                   a drops policy legitimately skipped because a prior
                                                                    workflow was still running
                                     pending                        a buffering/canceling policy is still waiting on a
                                                                    currently-running workflow
                                     awaiting_start                 the fire is still inside the effective late threshold
                                                                    and is too recent to judge as missing
					                 inconclusive_overlap            overlap ordering cannot be reconstructed uniquely,
					                                                 or historical BufferOne occupancy is unknown
                                     paused                         schedule was paused before the window; benign
                                                                    (only with --include-paused)
                                     idle_dropped                   (closed) left buffered when the idle timer closed
                                                                    the schedule, and no workflow for it is in
                                                                    visibility (see CLOSED SCHEDULES)
                                     dropped_on_close               (closed) left buffered when the schedule closed
                                                                    some other way (e.g. deleted), and no workflow for
                                                                    it is in visibility
                                     unverified_on_close            (closed) left buffered at close, but nominally
                                                                    before the visibility query, so not checked
    scheduled_times [{nominal, jittered}]  every reconstructed fire in the window
    observed [{workflow_id, run_id, nominal, start, close, status}]  every workflow seen in visibility
    delays [{workflow_id, category, nominal, actual, desired, start, ...}]  per started action, how late it was:
                                     category         on_time, late (dispatch delay reached the effective threshold), or
                                                      delayed_overlap (policy wait, without excessive dispatch delay)
                                     nominal          pre-jitter scheduled time (N)
                                     actual           jittered intended fire time (A = N + deterministic jitter)
                                     desired          when it became eligible (D; a prior action's close time if a
                                                      delaying overlap policy held it, else = actual)
                                     start            actual workflow start (S)
                                     jitter_offset  A - N (intended load spreading)
                                     overlap_wait   max(0, D - A) (held behind a prior action by the overlap policy)
                                     dispatch_delay S - D -- system was slow to start it once eligible
                                     e2e_delay      S - A (total delay from the intended fire time)
                                   (durations are Go duration strings, e.g. "5m0s")

CLOSED SCHEDULES (--closed)
  --closed also lists each namespace's V2 (CHASM) schedules that closed in the window and audits them like open
  ones, with the window ending at each schedule's close time. The spec, policies, and create/update times are read
  from the schedule's CHASM state with the admin DescribeMutableState API, paced by --rps; the workflows come from the
  same batched visibility query as open schedules. Migration sentinels are skipped. A --schedule-id or streamed
  schedule target that DescribeSchedule can't find is audited as a closed schedule. Closed V1 (workflow-backed)
  schedules aren't audited.

  Starts still buffered when a schedule closed, with no workflow in visibility, are reported as idle_dropped when
  the idle timer closed the schedule and dropped_on_close otherwise. The CHASM generator enqueues a schedule's final
  buffered start and, in the same transaction, arms the idle task at lastEventTime + IdleTime. lastEventTime only
  counts create, update, and recorded actions -- not the start that was just enqueued -- so when the final action
  fires more than IdleTime after the previous event, the idle task is armed already expired and races the start. The
  idle task does not check for buffered starts, so if it runs first the schedule closes without starting the
  workflow; armed_late marks that signature.

CAVEATS AND LIMITATIONS
  Retention: when --lookback-start is older than the namespace's retention boundary (now - retention), the window start is
    clamped to that boundary and a warning is logged to stderr. Visibility purges closed workflows after retention, so
    querying past it would surface purged data as false-positive real_miss; clamping audits only the portion that still
    has data.

  Schedule modified after the window start: audit_status is inconclusive_schedule_changed. The audit can't compute the
    historical spec, so it emits the schedule without per-fire verdicts.

  Jittered schedules: the audit uses the modern V1/CHASM seed: namespace UUID plus schedule ID.
    Historical V1 actions before NewCacheAndJitter used an empty seed and are outside this reconstruction contract.

  Paused / exhausted schedules: exhausted schedules are always dropped. Paused schedules are dropped unless
    --include-paused, which audits them and classifies unmatched times as 'paused' (benign) -- or as
    audit_status=inconclusive_schedule_changed when the pause happened mid-window.

  Catchup window: a schedule with a tight catchupWindow (e.g. 10s) will lose actions if the scheduler is briefly
    unavailable. The audit reports such losses as real_miss; catchup_window lets users distinguish "true sustained
    outage" from "brief blip + tight catchup".

  Catchup under overlap=SKIP after a brief outage: when the V1 scheduler resumes with multiple queued actions, it
    dispatches only the oldest and discards the rest. The audit reports the discarded actions as real_miss. A burst of
    real_miss across many schedules within minutes typically indicates this behavior. To confirm, the user must:
    (1) ListWorkflowExecutions with WorkflowId='temporal-sys-scheduler:<schedule_id>' and
    TemporalNamespaceDivision='TemporalScheduler' to find the scheduler workflow run active during the window;
    (2) GetWorkflowExecutionHistory on that run and look for WORKFLOW_TASK_TIMED_OUT events with escalating attempt
    numbers, followed by a multi-minute gap, then a single WORKFLOW_TASK_COMPLETED that resumes normal cadence;
    (3) compare the identity field on WORKFLOW_TASK_STARTED across affected schedules. A shared worker identity points
    to a single sick worker pod; distinct identities point to a broader frontend/matching/persistence issue.

INPUT STREAM (for --file / stdin)
  A JSONL stream of audit targets, one JSON object per line; schedule_id is optional (omit to audit the whole
  namespace). Examples:
    {"namespace":"my-namespace"}
    {"namespace":"orders-prod","schedule_id":"daily-cleanup-schedule"}
    {"namespace":"analytics-staging","schedule_id":"my-schedule"}

PRECEDENCE
  With a --file/stdin stream, the stream is the source of targets and the flags are constraints: every streamed
  target must agree with --namespace and --schedule-id when those are set, otherwise the run errors. Pass --namespace
  to guarantee the audit stays within a single namespace.
  With no stream (an interactive terminal and no --file), the flags define the target directly: --namespace alone
  audits that whole namespace; --namespace + --schedule-id audits that one schedule.

TIME WINDOW
  --lookback-start / --lookback-end take a duration before now (e.g. 24h, 3d, 90m, 0s); "d" means exactly 24h.
  --start-time / --end-time take an absolute RFC3339 timestamp instead. --lookback-start is required (or --start-time);
  --lookback-end defaults to now. The duration and timestamp forms of a bound are mutually exclusive.

EXAMPLES
  Last 24 hours of a namespace, save to a file:
    tdbg schedule audit --namespace my-ns --lookback-start 24h > audit.jsonl

  Last 3 days ending 6 hours ago:
    tdbg schedule audit --namespace my-ns --lookback-start 3d --lookback-end 6h > audit.jsonl

  Absolute window from a file of targets:
    tdbg schedule audit -f ./targets.jsonl \
      --start-time 2026-05-01T19:30:00Z --end-time 2026-05-02T10:00:00Z > audit.jsonl

  Pipe a JSONL target stream from stdin (jq, psql, awk, etc.):
    cat ./targets.jsonl | tdbg schedule audit --lookback-start 2d

  Single schedule deep-dive over an absolute window:
    tdbg schedule audit --namespace my-ns --schedule-id my-schedule \
      --start-time 2026-05-19T18:00:00Z --end-time 2026-05-19T22:00:00Z

  Pipe stdout through jq (e.g. only schedules with real misses):
    tdbg schedule audit -f ./targets.jsonl --lookback-start 1d | jq 'select(.counts.real_miss > 0)'

  Include closed schedules, then find starts the idle timer dropped with DuckDB:
    tdbg schedule audit --namespace my-ns --lookback-start 30d --closed > audit.jsonl
    duckdb -c "select namespace, schedule_id, closed_by, armed_late, counts.idle_dropped
               from read_json('audit.jsonl') where closed and counts.idle_dropped > 0"`,
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    FlagNamespace,
					Aliases: FlagNamespaceAlias,
					Usage: "Audit this namespace. With no stream, audits the whole namespace. With a --file/stdin " +
						"stream, it is a constraint: every streamed target must be in this namespace or the run errors, " +
						"guaranteeing the audit stays within a single namespace.",
				},
				&cli.StringFlag{
					Name:    FlagFile,
					Aliases: FlagFileAlias,
					Usage: "Path to a JSONL stream of audit targets, one JSON object per line as " +
						`'{"namespace":"...","schedule_id":"..."}' (schedule_id optional). Use '-' or omit to read ` +
						"from stdin. Targets stream in as they are read.",
				},
				&cli.StringFlag{
					Name:    FlagScheduleID,
					Aliases: FlagScheduleIDAlias,
					Usage: "Audit only this schedule within --namespace. With no stream, audits just this schedule; " +
						"with a stream, it is a constraint: every streamed target's schedule_id must match or the run errors.",
				},
				&cli.StringFlag{
					Name: FlagStart,
					Usage: "Window start as a duration before now (e.g. 24h, 3d). Required unless --start-time is given; " +
						"mutually exclusive with it.",
				},
				&cli.StringFlag{
					Name:  FlagStartTime,
					Usage: "Window start as an absolute RFC3339 timestamp. Mutually exclusive with --lookback-start.",
				},
				&cli.StringFlag{
					Name: FlagEnd,
					Usage: "Window end as a duration before now (e.g. 1h, 0s). Defaults to now; mutually exclusive with " +
						"--end-time.",
				},
				&cli.StringFlag{
					Name:  FlagEndTime,
					Usage: "Window end as an absolute RFC3339 timestamp. Defaults to now; mutually exclusive with --lookback-end.",
				},
				&cli.IntFlag{
					Name:  FlagConcurrency,
					Usage: "How many namespaces to audit at once (the namespace worker-pool size).",
					Value: 10,
				},
				&cli.IntFlag{
					Name:  FlagRPS,
					Usage: "Max non-list API calls per second within a single namespace.",
					Value: 10,
				},
				&cli.IntFlag{
					Name:  FlagListRPS,
					Usage: "Max ListSchedules and ListWorkflowExecutions calls per second within a single namespace.",
					Value: 2,
				},
				&cli.DurationFlag{
					Name: FlagDelayThreshold,
					Usage: "Also flag a schedule (even with no missed runs) when a started action's dispatch delay " +
						"reaches this. When unset, clean schedules are not flagged but started actions use 1m to classify late versus on_time.",
					Value: 0,
				},
				&cli.BoolFlag{
					Name: FlagIncludePaused,
					Usage: "Audit currently-paused schedules too (excluded by default). Their unmatched times are " +
						"classified 'paused' rather than real_miss, or the audit is inconclusive_schedule_changed if paused mid-window.",
				},
				&cli.BoolFlag{
					Name:  FlagClosed,
					Usage: "Also audit V2 schedules that closed in the window, up to their close time (see CLOSED SCHEDULES).",
				},
				&cli.BoolFlag{
					Name:  FlagQuiet,
					Usage: "Suppress audit progress, retry, and completion diagnostics written to stderr.",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminAuditSchedules(c, clientFactory)
			},
		},
	}
}

func newAdminShardManagementCommands(clientFactory ClientFactory, taskCategoryRegistry tasks.TaskCategoryRegistry) []*cli.Command {
	// There are two different categories for the task type, and they have slightly
	// different semantics. The first is the task category for the list-tasks command,
	// which is required and does not have a default. The second is the task category
	// for the remove-task command, which is optional and defaults to transfer.
	taskCategoryFlag := getTaskCategoryFlag(taskCategoryRegistry)
	return []*cli.Command{
		{
			Name:    "describe",
			Aliases: []string{"d"},
			Usage:   "Describe shard by ID",
			Flags: []cli.Flag{
				&cli.IntFlag{
					Name:  FlagShardID,
					Usage: "The ID of the shard to describe",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminDescribeShard(c, clientFactory)
			},
		},
		{
			Name:  "list-tasks",
			Usage: "List tasks for given shard ID and task category",
			Flags: []cli.Flag{
				&cli.BoolFlag{
					Name:  FlagMore,
					Usage: "List more pages, default is to list one page of default page size 10",
				},
				&cli.IntFlag{
					Name:  FlagPageSize,
					Value: defaultPageSize,
					Usage: "Result page size",
				},
				&cli.IntFlag{
					Name:     FlagShardID,
					Usage:    "The ID of the shard",
					Required: true,
				},
				taskCategoryFlag,
				&cli.Int64Flag{
					Name:  FlagMinTaskID,
					Usage: "Inclusive min taskID. Optional for transfer, replication, visibility tasks. Can't be specified for timer task",
				},
				&cli.Int64Flag{
					Name:  FlagMaxTaskID,
					Usage: "Exclusive max taskID. Required for transfer, replication, visibility tasks. Can't be specified for timer task",
				},
				&cli.StringFlag{
					Name: FlagMinVisibilityTimestamp,
					Usage: "Inclusive min task fire timestamp. Optional for timer task. Can't be specified for transfer, replication, visibility tasks. " +
						"Supported formats are '2006-01-02T15:04:05+07:00', raw UnixNano and " +
						"time range (N<duration>), where 0 < N < 1000000 and duration (full-notation/short-notation) can be second/s, " +
						"minute/m, hour/h, day/d, week/w, month/M or year/y. For example, '15minute' or '15m' implies last 15 minutes.",
				},
				&cli.StringFlag{
					Name: FlagMaxVisibilityTimestamp,
					Usage: "Exclusive max task fire timestamp. Required for timer task. Can't be specified for transfer, replication, visibility tasks. " +
						"Supported formats are '2006-01-02T15:04:05+07:00', raw UnixNano and " +
						"time range (N<duration>), where 0 < N < 1000000 and duration (full-notation/short-notation) can be second/s, " +
						"minute/m, hour/h, day/d, week/w, month/M or year/y. For example, '15minute' or '15m' implies last 15 minutes.",
				},
				&cli.BoolFlag{
					Name:  FlagPrintJSON,
					Value: true,
					Usage: "Print in raw json format",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminListShardTasks(c, clientFactory, taskCategoryRegistry)
			},
		},
		{
			Name:  "close-shard",
			Usage: "close a shard given a shard id",
			Flags: []cli.Flag{
				&cli.IntFlag{
					Name:  FlagShardID,
					Usage: "ShardId for the temporal cluster to manage",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminShardManagement(c, clientFactory)
			},
		},
		{
			Name:    "remove-task",
			Aliases: []string{"rmtk"},
			Usage:   "remove a task based on shardId, task category, taskId, and task visibility timestamp",
			Flags: []cli.Flag{
				&cli.IntFlag{
					Name:     FlagShardID,
					Usage:    "shardId",
					Required: true,
				},
				&cli.Int64Flag{
					Name:     FlagTaskID,
					Usage:    "taskId",
					Required: true,
				},
				taskCategoryFlag,
				&cli.Int64Flag{
					Name:  FlagTaskVisibilityTimestamp,
					Usage: "task visibility timestamp in nano (required for removing timer task)",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminRemoveTask(c, clientFactory, taskCategoryRegistry)
			},
		},
	}
}

func getTaskCategoryFlag(taskCategoryRegistry tasks.TaskCategoryRegistry) *cli.StringFlag {
	categories := taskCategoryRegistry.GetCategories()
	options := make([]string, 0, len(categories))
	for _, category := range categories {
		options = append(options, category.Name())
	}
	flag := &cli.StringFlag{
		Name:     FlagTaskCategory,
		Usage:    "Task category: " + strings.Join(options, ", "),
		Required: true,
	}
	return flag
}

func newAdminMembershipCommands(clientFactory ClientFactory) []*cli.Command {
	return []*cli.Command{
		{
			Name:  "list-gossip",
			Usage: "List ringpop membership items",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:  FlagClusterMembershipRole,
					Value: "all",
					Usage: "Membership role filter: all (default), frontend, history, matching, worker",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminListGossipMembers(c, clientFactory)
			},
		},
		{
			Name:  "list-db",
			Usage: "List cluster membership items",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:  FlagHeartbeatedWithin,
					Value: "15m",
					Usage: "Filter by last heartbeat date time. Supported formats are '2006-01-02T15:04:05+07:00', raw UnixNano and " +
						"time range (N<duration>), where 0 < N < 1000000 and duration (full-notation/short-notation) can be second/s, " +
						"minute/m, hour/h, day/d, week/w, month/M or year/y. For example, '15minute' or '15m' implies last 15 minutes.",
				},
				&cli.StringFlag{
					Name:  FlagClusterMembershipRole,
					Value: "all",
					Usage: "Membership role filter: all (default), frontend, history, matching, worker",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminListClusterMembers(c, clientFactory)
			},
		},
	}
}

func newAdminHistoryHostCommands(clientFactory ClientFactory) []*cli.Command {
	return []*cli.Command{
		{
			Name:    "describe",
			Aliases: []string{"d"},
			Usage:   "Describe internal information of history host",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    FlagWorkflowID,
					Aliases: FlagWorkflowIDAlias,
					Usage:   "Workflow ID",
				},
				&cli.StringFlag{
					Name:  FlagHistoryAddress,
					Usage: "History Host address(IP:PORT)",
				},
				&cli.IntFlag{
					Name:  FlagShardID,
					Usage: "ShardId",
				},
				&cli.BoolFlag{
					Name:  FlagPrintFullyDetail,
					Usage: "Print fully detail",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminDescribeHistoryHost(c, clientFactory)
			},
		},
		{
			Name:  "get-shardid",
			Usage: "Get shardId for a namespaceId and workflowId combination",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:  FlagNamespaceID,
					Usage: "NamespaceId",
				},
				&cli.StringFlag{
					Name:    FlagWorkflowID,
					Aliases: FlagWorkflowIDAlias,
					Usage:   "Workflow ID",
				},
				&cli.IntFlag{
					Name:  FlagNumberOfShards,
					Usage: "NumberOfShards for the temporal cluster(see config for numHistoryShards)",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminGetShardID(c)
			},
		},
	}
}

func newAdminTaskQueueCommands(clientFactory ClientFactory) []*cli.Command {
	return []*cli.Command{
		{
			Name:  "list-tasks",
			Usage: "List tasks of a task queue. Use --fair to list fairness tasks.",
			Flags: []cli.Flag{
				&cli.BoolFlag{
					Name:  FlagMore,
					Usage: "List more pages, default is to list one page of default page size 10",
				},
				&cli.IntFlag{
					Name:  FlagPageSize,
					Value: 10,
					Usage: "Result page size",
				},
				&cli.StringFlag{
					Name:  FlagTaskQueueType,
					Value: "activity",
					Usage: "Task Queue type: activity, workflow",
				},
				&cli.StringFlag{
					Name:  FlagTaskQueue,
					Usage: "Task Queue name",
				},
				&cli.Int64Flag{
					Name:  FlagMinTaskID,
					Usage: "Minimum task ID",
					Value: -12346, // include default task id
				},
				&cli.Int64Flag{
					Name:  FlagMaxTaskID,
					Usage: "Maximum task ID",
				},
				&cli.IntFlag{
					Name:  FlagSubqueue,
					Usage: "Subqueue to query",
					Value: 0,
				},
				&cli.BoolFlag{
					Name:  FlagPrintJSON,
					Usage: "Print in raw json format",
				},
				&cli.BoolFlag{
					Name:  FlagFair,
					Usage: "Query fairness tasks",
				},
				&cli.Int64Flag{
					Name:  FlagMinPass,
					Usage: "Minimum pass (fairness task only)",
					Value: 1,
				},
			},
			Action: func(c *cli.Context) error {
				return AdminListTaskQueueTasks(c, clientFactory)
			},
		},
		{
			Name:  "describe-task-queue-partition",
			Usage: "Describe information related to a task queue partition",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:  FlagNamespaceID,
					Usage: "NamespaceId",
					Value: "default",
				},
				&cli.StringFlag{
					Name:     FlagTaskQueue,
					Usage:    "Task Queue name",
					Required: true,
				},
				&cli.StringFlag{
					Name:  FlagTaskQueueType,
					Value: "TASK_QUEUE_TYPE_WORKFLOW",
					Usage: "Task Queue type: activity, workflow, nexus (experimental)",
				},
				&cli.Int64Flag{
					Name:  FlagPartitionID,
					Usage: "Partition ID",
					Value: 0,
				},
				&cli.StringFlag{
					Name:  FlagStickyName,
					Usage: "Sticky Name for a task queue partition, if present",
					Value: "",
				},
				&cli.StringSliceFlag{
					Name:  FlagBuildIDs,
					Value: &cli.StringSlice{},
					Usage: "Build IDs",
				},
				&cli.BoolFlag{
					Name:  FlagUnversioned,
					Usage: "Unversioned task queue partition",
					Value: true,
				},
				&cli.BoolFlag{
					Name:  FlagAllActive,
					Usage: "All active task queue versions",
					Value: true,
				},
			},
			Action: func(c *cli.Context) error {
				return AdminDescribeTaskQueuePartition(c, clientFactory)
			},
		},
		{
			Name:  "force-unload-task-queue-partition",
			Usage: "Forcefully unload a task queue partition",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:  FlagNamespaceID,
					Usage: "NamespaceId",
					Value: "default",
				},
				&cli.StringFlag{
					Name:     FlagTaskQueue,
					Usage:    "Task Queue name",
					Required: true,
				},
				&cli.StringFlag{
					Name:  FlagTaskQueueType,
					Value: "TASK_QUEUE_TYPE_WORKFLOW",
					Usage: "Task Queue type: activity, workflow, nexus (experimental)",
				},
				&cli.Int64Flag{
					Name:  FlagPartitionID,
					Usage: "Partition ID",
					Value: 0,
				},
				&cli.StringFlag{
					Name:  FlagStickyName,
					Usage: "Sticky Name for a task queue partition, if present",
					Value: "",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminForceUnloadTaskQueuePartition(c, clientFactory)
			},
		},
		{
			Name:  "get-user-data",
			Usage: "Get per-type user data stored for a task queue",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:     FlagNamespace,
					Usage:    "Namespace name",
					Required: true,
				},
				&cli.StringFlag{
					Name:     FlagTaskQueue,
					Usage:    "Task Queue name",
					Required: true,
				},
				&cli.StringFlag{
					Name:  FlagTaskQueueType,
					Value: "TASK_QUEUE_TYPE_WORKFLOW",
					Usage: "Task Queue type: TASK_QUEUE_TYPE_WORKFLOW, TASK_QUEUE_TYPE_ACTIVITY, TASK_QUEUE_TYPE_NEXUS (default TASK_QUEUE_TYPE_WORKFLOW)",
				},
				&cli.Int64Flag{
					Name:  FlagPartitionID,
					Usage: "Partition ID to fetch user data from (default 0 = root partition)",
					Value: 0,
				},
			},
			Action: func(c *cli.Context) error {
				return AdminGetTaskQueueUserData(c, clientFactory)
			},
		},
	}
}

func newAdminDLQCommands(
	dlqServiceProvider *DLQServiceProvider,
	taskCategoryRegistry tasks.TaskCategoryRegistry,
) []*cli.Command {
	return []*cli.Command{
		{
			Name:    "read",
			Aliases: []string{"r"},
			Usage:   "Read DLQ Messages",
			Flags: append(
				getDLQFlags(taskCategoryRegistry),
				&cli.IntFlag{
					Name: FlagMaxMessageCount,
					Usage: fmt.Sprintf(
						"Max message size to fetch, defaults to %d for v2 and nothing for v1",
						dlqV2DefaultMaxMessageCount,
					),
				},
				&cli.StringFlag{
					Name:  FlagOutputFilename,
					Usage: "Output file to write to, if not provided output is written to stdout",
				},
				&cli.IntFlag{
					Name:  FlagPageSize,
					Usage: "Page size to use when reading messages from the DB, v2 only",
					Value: defaultPageSize,
				},
			),
			Action: func(c *cli.Context) error {
				ac, err := dlqServiceProvider.GetDLQService(c)
				if err != nil {
					return err
				}
				return ac.ReadMessages(c)
			},
		},
		{
			Name:    "purge",
			Aliases: []string{"p"},
			Usage:   "Delete DLQ messages with equal or smaller ids than the provided task id",
			Flags:   getDLQFlags(taskCategoryRegistry),
			Action: func(c *cli.Context) error {
				ac, err := dlqServiceProvider.GetDLQService(c)
				if err != nil {
					return err
				}
				return ac.PurgeMessages(c)
			},
		},
		{
			Name:        "merge",
			Aliases:     []string{"m"},
			Usage:       "Merge DLQ messages with equal or smaller ids than the provided task id",
			Description: "This command will delete messages after they've been re-enqueued if using v2.",
			Flags: append(getDLQFlags(taskCategoryRegistry),
				&cli.IntFlag{
					Name: FlagPageSize,
					Usage: "Batch size to use when purging messages from the DB, v2 only. Will use server default if " +
						"not provided.",
				},
			),
			Action: func(c *cli.Context) error {
				ac, err := dlqServiceProvider.GetDLQService(c)
				if err != nil {
					return err
				}
				return ac.MergeMessages(c)
			},
		},
		{
			Name:    "list",
			Aliases: []string{"l"},
			Usage:   "List all DLQs, only for v2",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:  FlagOutputFilename,
					Usage: "Output file to write to, if not provided output is written to stdout",
				},
				&cli.IntFlag{
					Name:  FlagPageSize,
					Usage: "Page size to use when listing queues from the DB",
					Value: defaultPageSize,
				},
				&cli.BoolFlag{
					Name:  FlagPrintJSON,
					Usage: "Print in raw json format",
				},
			},
			Action: func(c *cli.Context) error {
				ac, err := dlqServiceProvider.GetDLQService(c)
				if err != nil {
					return err
				}
				return ac.ListQueues(c)
			},
		},
		{
			Name:        "job",
			Usage:       "Run admin operation on DLQ Job",
			Subcommands: newAdminDLQJobCommands(dlqServiceProvider),
		},
	}
}

func newAdminDLQJobCommands(
	dlqServiceProvider *DLQServiceProvider,
) []*cli.Command {
	return []*cli.Command{
		{
			Name:        "describe",
			Aliases:     []string{"d"},
			Usage:       "Get details of the DLQ job with provided job token",
			Description: "This command will get details of the DLQ job with provided job token if using v2",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:     FlagJobToken,
					Usage:    "Token of the DLQ job. This token will be printed in the output of merge and purge commands",
					Required: true,
				},
			},
			Action: func(c *cli.Context) error {
				ac := dlqServiceProvider.GetDLQJobService()
				return ac.DescribeJob(c)
			},
		},
		{
			Name:        "cancel",
			Aliases:     []string{"c"},
			Usage:       "Cancel the DLQ job with provided job token",
			Description: "This command will cancel the DLQ job with provided job token",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:     FlagJobToken,
					Usage:    "Token of the DLQ job. This token will be printed in the output of merge and purge commands",
					Required: true,
				},
				&cli.StringFlag{
					Name:     FlagReason,
					Usage:    "Reason for job cancellation",
					Required: true,
				},
			},
			Action: func(c *cli.Context) error {
				ac := dlqServiceProvider.GetDLQJobService()
				return ac.CancelJob(c)
			},
		},
	}
}

func getDLQFlags(taskCategoryRegistry tasks.TaskCategoryRegistry) []cli.Flag {
	categoriesString := getCategoriesList(taskCategoryRegistry)
	return []cli.Flag{
		&cli.StringFlag{
			Name: FlagDLQType,
			Usage: fmt.Sprintf(
				"Type of DLQ to manage, options: namespace, history for v1; %s for v2",
				categoriesString,
			),
		},
		&cli.StringFlag{
			Name:  FlagCluster,
			Usage: "Source cluster",
		},
		&cli.IntFlag{
			Name:  FlagShardID,
			Usage: "ShardId, v1 only",
		},
		&cli.IntFlag{
			Name: FlagLastMessageID,
			Usage: "The upper boundary of messages to operate on. If not provided, all messages will be operated on. " +
				"However, you will be prompted for confirmation unless the --yes flag is also provided.",
		},
		&cli.StringFlag{
			Name:  FlagTargetCluster,
			Usage: "Target cluster, v2 only. If not provided, current cluster is used.",
		},
	}
}

func newAdminVisibilityCommands(clientFactory ClientFactory) []*cli.Command {
	return []*cli.Command{
		{
			Name:  "list",
			Usage: "List executions.",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    FlagVisibilityQuery,
					Aliases: FlagVisibilityQueryAlias,
					Usage:   "Visibility query to select workflows",
				},
				&cli.IntFlag{
					Name:  FlagPageSize,
					Value: 10,
					Usage: "Result page size",
				},
				&cli.BoolFlag{
					Name:  FlagMore,
					Usage: "List more pages, default is to list one page of default page size 10",
				},
				&cli.BoolFlag{
					Name:  FlagPrintJSON,
					Usage: "Print in raw json format",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminListExecutions(c, clientFactory)
			},
		},
		{
			Name:  "count",
			Usage: "Count executions.",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:    FlagVisibilityQuery,
					Aliases: FlagVisibilityQueryAlias,
					Usage:   "Visibility query to select workflows",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminCountExecutions(c, clientFactory)
			},
		},
	}
}

func newDecodeCommands(
	taskBlobEncoder TaskBlobEncoder,
) []*cli.Command {
	return []*cli.Command{
		{
			Name:  "proto",
			Usage: "Decode proto payload",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:  FlagProtoType,
					Usage: "full name of proto type to decode to (i.e. temporal.server.api.persistence.v1.WorkflowExecutionInfo).",
				},
				&cli.StringFlag{
					Name:  FlagHexData,
					Usage: "data in hex format (i.e. 0x0a243462613036633466...).",
				},
				&cli.StringFlag{
					Name:  FlagHexFile,
					Usage: "file with data in hex format (i.e. 0x0a243462613036633466...).",
				},
				&cli.StringFlag{
					Name:  FlagBinaryFile,
					Usage: "file with data in binary format.",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminDecodeProto(c)
			},
		},
		{
			Name:  "base64",
			Usage: "Decode base64 payload",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:  FlagBase64Data,
					Usage: "data in base64 format (i.e. anNvbi9wbGFpbg==).",
				},
				&cli.StringFlag{
					Name:  FlagBase64File,
					Usage: "file with data in base64 format (i.e. anNvbi9wbGFpbg==).",
				},
			},
			Action: func(c *cli.Context) error {
				return AdminDecodeBase64(c)
			},
		},
		{
			Name:  "task",
			Usage: "Decode a history task blob into a JSON message.",
			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:     FlagBinaryFile,
					Usage:    "file with data in binary format.",
					Required: true,
				},
				&cli.IntFlag{
					Name:     FlagTaskCategoryID,
					Usage:    "Task category ID (see the history/tasks package)",
					Required: true,
				},
				&cli.StringFlag{
					Name:     FlagEncoding,
					Usage:    "Encoding type (see temporal.api.enums.v1.EncodingType)",
					Required: true,
				},
			},
			Action: func(c *cli.Context) (err error) {
				encoding := c.String(FlagEncoding)
				encodingType, err := enumspb.EncodingTypeFromString(encoding)
				if err != nil {
					return err
				}
				taskCategoryID := c.Int(FlagTaskCategoryID)
				file, err := os.Open(c.String(FlagBinaryFile))
				if err != nil {
					return fmt.Errorf("failed to open file: %w", err)
				}
				defer func() {
					err = multierr.Combine(err, file.Close())
				}()
				b, err := io.ReadAll(file)
				if err != nil {
					return fmt.Errorf("failed to read file: %w", err)
				}
				blob := commonpb.DataBlob{
					EncodingType: encodingType,
					Data:         b,
				}
				if err := taskBlobEncoder.Encode(c.App.Writer, taskCategoryID, &blob); err != nil {
					return fmt.Errorf("failed to decode task blob: %w", err)
				}
				return nil
			},
		},
	}
}
