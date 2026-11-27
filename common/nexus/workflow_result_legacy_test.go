package nexus

import (
	"encoding/json"
	"testing"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
)

// The result failure type is an ordinary metadata value to every other operation: a handler of any Nexus operation
// can send it, with any details, and the baseline conversion must treat it as it always has.
func TestLegacyDecoderIgnoresWorkflowResultType(t *testing.T) {
	t.Parallel()

	for name, details := range map[string]string{
		"an arbitrary object": `{"a":1}`,
		"a string":            `"AAAA"`,
		"not base64":          `"!!"`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := NexusFailureToTemporalFailure(nexus.Failure{
				Message:  "cause",
				Metadata: map[string]string{"type": WorkflowResultFailureType},
				Details:  json.RawMessage(details),
			})
			require.NoError(t, err)
			require.Equal(t, "cause", got.GetMessage())
			require.Equal(t, "NexusFailure", got.GetApplicationFailureInfo().GetType())
		})
	}
}
