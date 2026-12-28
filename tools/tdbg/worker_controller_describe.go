package tdbg

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/urfave/cli/v2"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	"go.temporal.io/api/serviceerror"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/workercontroller"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/codec"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	wciRootFQN  = chasm.FullyQualifiedName(workercontroller.LibraryName, workercontroller.InstanceComponent)
	wciGroupFQN = chasm.FullyQualifiedName(workercontroller.LibraryName, "scaling_group")
	// Tests pin it so relative times are stable.
	wciNow = time.Now
)

func newAdminWorkerControllerDescribeCommand(clientFactory ClientFactory) *cli.Command {
	return &cli.Command{
		Name:  "describe",
		Usage: "Show a CHASM-backed worker controller instance's state: status, scaling groups, failures and pending timers",
		Flags: append(wciVersionFlags(),
			&cli.BoolFlag{Name: FlagVerbose, Usage: "Also show decoded algorithm status and provider and algorithm configs"},
			&cli.BoolFlag{Name: FlagPrintJSON, Usage: "Print {root, groups, tasks} as JSON"},
		),
		Action: func(c *cli.Context) error {
			return AdminDescribeWorkerControllerInstance(c, clientFactory)
		},
	}
}

// wciState is a CHASM WCI decoded from its mutable state.
type wciState struct {
	root   *workercontrollerpb.WorkerControllerInstanceState
	groups []*workercontrollerpb.ScalingGroupState
	tasks  []*decodedTask
}

// AdminDescribeWorkerControllerInstance renders a CHASM WCI from the database copy of its mutable state.
func AdminDescribeWorkerControllerInstance(c *cli.Context, clientFactory ClientFactory) error {
	ns, err := getRequiredOption(c, FlagNamespace)
	if err != nil {
		return err
	}
	version := &deploymentpb.WorkerDeploymentVersion{DeploymentName: c.String(FlagWCIDeploymentName), BuildId: c.String(FlagBuildID)}
	instanceID := wciclient.GenerateWorkerControllerInstanceWorkflowID(version)

	ctx, cancel := newContext(c)
	defer cancel()
	resp, err := clientFactory.AdminClient(c).DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns,
		Execution: &commonpb.WorkflowExecution{WorkflowId: instanceID},
		Archetype: workercontroller.Archetype,
	})
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return fmt.Errorf("no CHASM-backed worker controller instance for %s:%s; it may be workflow-backed", version.DeploymentName, version.BuildId)
	}
	if err != nil {
		return fmt.Errorf("unable to describe worker controller instance: %w", err)
	}
	registry, err := newChasmRegistry(log.NewNoopLogger())
	if err != nil {
		return err
	}
	state, err := decodeWCIState(resp.GetDatabaseMutableState().GetChasmNodes(), registry)
	if err != nil {
		return err
	}
	if c.Bool(FlagPrintJSON) {
		return printWCIJSON(c.App.Writer, state)
	}
	return renderWCI(c.App.Writer, ns, instanceID, state, c.Bool(FlagVerbose))
}

func decodeWCIState(nodes map[string]*persistencespb.ChasmNode, registry *chasm.Registry) (*wciState, error) {
	state := &wciState{}
	for _, path := range slices.Sorted(maps.Keys(nodes)) {
		node := nodes[path]
		attrs := node.GetMetadata().GetComponentAttributes()
		if attrs == nil {
			continue
		}
		fqn, _ := registry.ComponentFqnByID(attrs.GetTypeId())
		var target proto.Message
		switch fqn {
		case wciRootFQN:
			state.root = &workercontrollerpb.WorkerControllerInstanceState{}
			target = state.root
		case wciGroupFQN:
			group := &workercontrollerpb.ScalingGroupState{}
			state.groups = append(state.groups, group)
			target = group
		default:
			continue
		}
		if err := serialization.Decode(node.GetData(), target); err != nil {
			return nil, fmt.Errorf("decoding %s at %q: %w", fqn, path, err)
		}
		for _, task := range slices.Concat(attrs.GetSideEffectTasks(), attrs.GetPureTasks()) {
			decoded, err := decodeTask(task, registry)
			if err != nil {
				return nil, err
			}
			state.tasks = append(state.tasks, decoded)
		}
	}
	if state.root == nil {
		return nil, errors.New("not CHASM-backed: the execution has no worker controller instance node")
	}
	slices.SortFunc(state.groups, func(a, b *workercontrollerpb.ScalingGroupState) int { return strings.Compare(a.GetId(), b.GetId()) })
	slices.SortFunc(state.tasks, func(a, b *decodedTask) int { return strings.Compare(a.ScheduledTime, b.ScheduledTime) })
	return state, nil
}

func printWCIJSON(w io.Writer, state *wciState) error {
	encoder := codec.NewJSONPBEncoder()
	root, err := encoder.Encode(state.root)
	if err != nil {
		return err
	}
	groups := make([]json.RawMessage, len(state.groups))
	for i, group := range state.groups {
		if groups[i], err = encoder.Encode(group); err != nil {
			return err
		}
	}
	out, err := json.MarshalIndent(map[string]any{"root": json.RawMessage(root), "groups": groups, "tasks": state.tasks}, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, string(out))
	return err
}

func renderWCI(w io.Writer, ns, instanceID string, state *wciState, verbose bool) error {
	root := state.root
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	row := func(cells ...string) { _, _ = fmt.Fprintln(tw, strings.Join(cells, "\t")) }

	validation := root.GetValidationStatus()
	row("Instance:", instanceID)
	row("Namespace:", ns)
	row("Version:", root.GetDeploymentName()+":"+root.GetBuildId())
	row("Status:", enumName(root.GetStatus().String()))
	row("Validation:", strings.TrimSpace(enumName(validation.GetResult().String())+" "+wciTime(validation.GetLastValidationTime())))
	if msg := validation.GetErrMessage(); msg != "" {
		row("Validation error:", msg)
	}
	row("Next poll:", wciTime(root.GetNextPollTime()))
	row("Next validation:", wciTime(root.GetNextValidationTime()))
	row("Poll failures:", fmt.Sprint(root.GetPollFailures()))
	row("Applied task-add seq:", fmt.Sprint(root.GetAppliedTaskAddSeq()))
	if token := root.GetMigrationToken(); token != "" {
		row("Migration token:", token)
	}
	if deadline := root.GetActivationDeadline(); deadline != nil {
		row("Activation deadline:", wciTime(deadline))
	}
	row("Created:", wciTime(root.GetCreateTime()))
	row("Last update:", wciTime(root.GetLastUpdateTime()))
	row()

	row("GROUP", "STATUS", "DESIRED", "APPLIED", "ATTEMPT", "NEXT ATTEMPT", "PENDING INVOKES", "PROVIDER", "ALGORITHM")
	for _, group := range state.groups {
		spec := root.GetScalingGroupSpecs()[group.GetId()]
		applied := fmt.Sprint(group.GetAppliedSize())
		if group.GetAppliedSize() < 0 {
			applied = "unknown"
		}
		row(group.GetId(), enumName(group.GetStatus().String()), fmt.Sprint(group.GetDesiredSize()), applied,
			fmt.Sprint(group.GetAttempt()), wciTime(group.GetNextAttemptTime()), fmt.Sprint(group.GetPendingInvokes()),
			spec.GetCompute().GetProviderType(), spec.GetScaling().GetScalingAlgorithm())
	}
	row()

	failures := false
	for _, group := range state.groups {
		if failure := group.GetLastFailure(); failure != nil {
			if !failures {
				row("LAST FAILURES")
				failures = true
			}
			row(group.GetId()+":", failure.GetMessage())
		}
	}
	if failures {
		row()
	}

	row("PENDING TASK", "SCHEDULED", "DESTINATION")
	for _, task := range state.tasks {
		row(task.TaskFQN, wciScheduled(task.ScheduledTime), task.Destination)
	}

	if verbose {
		row()
		for _, group := range state.groups {
			spec := root.GetScalingGroupSpecs()[group.GetId()]
			row("Group " + group.GetId() + ":")
			row("  Algorithm status:", wciPayload(group.GetAlgorithmStatus()))
			row("  Provider config:", wciPayload(spec.GetCompute().GetConfig()))
			row("  Algorithm config:", wciPayload(spec.GetScaling().GetConfig()))
		}
	}
	return tw.Flush()
}

// enumName blanks unset enums; the generated String() is already readable (Running, BackingOff).
func enumName(s string) string {
	if s == "Unspecified" {
		return ""
	}
	return s
}

func wciTime(ts *timestamppb.Timestamp) string {
	if ts == nil {
		return ""
	}
	t := ts.AsTime().UTC()
	d := t.Sub(wciNow()).Round(time.Second)
	if d >= 0 {
		return fmt.Sprintf("%s (in %s)", t.Format(time.RFC3339), d)
	}
	return fmt.Sprintf("%s (%s ago)", t.Format(time.RFC3339), -d)
}

// wciScheduled re-renders a decoded task's scheduled time; immediate tasks have none.
func wciScheduled(s string) string {
	t, err := time.Parse(defaultDateTimeFormat, s)
	if err != nil {
		return s
	}
	return wciTime(timestamppb.New(t))
}

func wciPayload(p *commonpb.Payload) string {
	if p == nil {
		return ""
	}
	var v any
	if err := sdk.PreferProtoDataConverter.FromPayload(p, &v); err != nil {
		return string(p.GetData())
	}
	out, err := json.Marshal(v)
	if err != nil {
		return string(p.GetData())
	}
	return string(out)
}
