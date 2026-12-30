package worker

import (
	instancewf "go.temporal.io/auto-scaled-workers/wci/workflow"
	"go.temporal.io/server/chasm/lib/workercontroller/controllerclient"
	"go.uber.org/fx"
)

// The per-namespace WCI workflows migrate to CHASM through this.
var wciMigrationModule = fx.Provide(func(c *controllerclient.Client) instancewf.MigrationClient { return c })
