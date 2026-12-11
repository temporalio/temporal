package tdbg

import (
	"fmt"
	"slices"
	"strings"

	"github.com/urfave/cli/v2"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	flowcontrolspb "go.temporal.io/server/api/flowcontrol/v1"
)

// AdminDescribeConcurrencyLimiter displays the configured limit and current slots of a flow
// control concurrency limiter.
func AdminDescribeConcurrencyLimiter(c *cli.Context, clientFactory ClientFactory) error {
	namespace, err := getRequiredOption(c, FlagNamespace)
	if err != nil {
		return err
	}
	key, err := getRequiredOption(c, FlagLimiterKey)
	if err != nil {
		return err
	}

	resp, err := describeConcurrencyLimiter(c, clientFactory, namespace, key)
	if err != nil {
		return err
	}
	prettyPrintJSONObject(c, resp)
	return nil
}

// AdminReleaseConcurrencySlots force-releases committed slots of a flow control concurrency
// limiter. It prints the limiter state before and after, and asks for confirmation unless
// --yes is passed.
func AdminReleaseConcurrencySlots(c *cli.Context, clientFactory ClientFactory, prompter *Prompter) error {
	namespace, err := getRequiredOption(c, FlagNamespace)
	if err != nil {
		return err
	}
	key, err := getRequiredOption(c, FlagLimiterKey)
	if err != nil {
		return err
	}
	slotIDs := c.StringSlice(FlagSlotID)
	if len(slotIDs) == 0 {
		return fmt.Errorf("option %s is required", FlagSlotID)
	}

	// Describe is informational here. It can fail on a hot limiter (it takes the lock at low
	// priority), and that shouldn't block mitigating a leak, so warn and continue.
	var beforeSlots []*flowcontrolspb.ConcurrencyLimiterDescription_Slot
	before, err := describeConcurrencyLimiter(c, clientFactory, namespace, key)
	if err != nil {
		_, _ = fmt.Fprintf(c.App.Writer, "Warning: %v; continuing without current limiter state.\n", err)
	} else {
		beforeSlots = before.GetLimiter().GetSlots()
		_, _ = fmt.Fprintln(c.App.Writer, "Limiter state before release:")
		prettyPrintJSONObject(c, before)

		// Release only affects committed slots. Point out the rest so the operator isn't
		// surprised when available slots don't go up.
		var notCommitted []string
		for _, slotID := range slotIDs {
			if !slices.ContainsFunc(beforeSlots, func(slot *flowcontrolspb.ConcurrencyLimiterDescription_Slot) bool {
				return slot.GetSlotId() == slotID && slot.GetCommitted()
			}) {
				notCommitted = append(notCommitted, slotID)
			}
		}
		if len(notCommitted) > 0 {
			_, _ = fmt.Fprintf(c.App.Writer, "Warning: these slots are not committed and will not be released: %s\n",
				strings.Join(notCommitted, ", "))
		}
	}

	prompter.Prompt(fmt.Sprintf("Namespace: %s Limiter: %s Slots:\n%s\nForce release above slots?",
		namespace, key, describeSlotsForPrompt(beforeSlots, slotIDs)))

	ctx, cancel := newContext(c)
	defer cancel()
	resp, err := clientFactory.AdminClient(c).ReleaseConcurrencySlots(ctx, &adminservice.ReleaseConcurrencySlotsRequest{
		Namespace: namespace,
		Key:       key,
		SlotIds:   slotIDs,
	})
	if err != nil {
		return fmt.Errorf("unable to release concurrency slots: %w", err)
	}
	_, _ = fmt.Fprintf(c.App.Writer, "Released. Available slots: %d\n", resp.GetAvailableSlots())

	after, err := describeConcurrencyLimiter(c, clientFactory, namespace, key)
	if err != nil {
		// the release already succeeded, so don't fail the command
		_, _ = fmt.Fprintf(c.App.Writer, "Warning: %v\n", err)
		return nil
	}
	_, _ = fmt.Fprintln(c.App.Writer, "Limiter state after release:")
	prettyPrintJSONObject(c, after)
	return nil
}

func describeConcurrencyLimiter(
	c *cli.Context,
	clientFactory ClientFactory,
	namespace string,
	key string,
) (*adminservice.DescribeConcurrencyLimiterResponse, error) {
	ctx, cancel := newContext(c)
	defer cancel()
	resp, err := clientFactory.AdminClient(c).DescribeConcurrencyLimiter(ctx, &adminservice.DescribeConcurrencyLimiterRequest{
		Namespace: namespace,
		Key:       key,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to describe concurrency limiter: %w", err)
	}
	return resp, nil
}

// describeSlotsForPrompt lists each requested slot with its owner, if known, so the operator can
// confirm which tasks they're releasing slots from.
func describeSlotsForPrompt(slots []*flowcontrolspb.ConcurrencyLimiterDescription_Slot, slotIDs []string) string {
	var b strings.Builder
	for _, slotID := range slotIDs {
		_, _ = fmt.Fprintf(&b, "  %s", slotID)
		idx := slices.IndexFunc(slots, func(slot *flowcontrolspb.ConcurrencyLimiterDescription_Slot) bool {
			return slot.GetSlotId() == slotID
		})
		if idx >= 0 {
			if owner := slots[idx].GetOwner(); owner != nil {
				_, _ = fmt.Fprintf(&b, " (%s)", formatSlotOwner(owner))
			}
		}
		b.WriteString("\n")
	}
	return strings.TrimSuffix(b.String(), "\n")
}

func formatSlotOwner(owner *flowcontrolspb.SlotOwner) string {
	switch owner.GetKind() {
	case enumsspb.SLOT_OWNER_KIND_WORKFLOW_ACTIVITY:
		return fmt.Sprintf("workflow activity: workflow %s, run %s, scheduled event %d",
			owner.GetBusinessId(), owner.GetRunId(), owner.GetScheduledEventId())
	case enumsspb.SLOT_OWNER_KIND_STANDALONE_ACTIVITY:
		return fmt.Sprintf("standalone activity: activity %s, run %s", owner.GetBusinessId(), owner.GetRunId())
	default:
		return fmt.Sprintf("%s: id %s, run %s, event %d",
			owner.GetKind(), owner.GetBusinessId(), owner.GetRunId(), owner.GetScheduledEventId())
	}
}
