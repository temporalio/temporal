package callbacks

import "go.temporal.io/server/common/metrics"

var NexusHeaderUsageCounter = metrics.NewCounterDef(
	"nexus_callback_header_usage",
	metrics.WithDescription("Nexus callbacks submitted with user headers, tagged by callback URL type and whether they were rejected."),
)
