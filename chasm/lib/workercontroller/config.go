package workercontroller

import (
	"time"

	wciconfig "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/server/common/dynamicconfig"
)

var (
	InProcessComputeProviders = dynamicconfig.NewNamespaceTypedSetting(
		"workercontroller.inProcessComputeProviders",
		[]string(nil),
		`InProcessComputeProviders are the provider types a CHASM WCI runs inside history. Empty by default: a type
listed here runs with history's own identity, so list only ones that need none, and the test types only in tests.
"subprocess" executes on the history host and is for local development only.`,
	)
	RemoteComputeProviders = dynamicconfig.NewNamespaceTypedSetting(
		"workercontroller.remoteComputeProviders",
		[]string(nil),
		`RemoteComputeProviders are the provider types a CHASM WCI calls on the WCI process, under its
cloud identity. In-process providers take precedence; a type in neither list stays a workflow.`,
	)
	NexusFailureMessageMaxBytes = dynamicconfig.NewNamespaceIntSetting(
		"workercontroller.nexusFailureMessageMaxBytes",
		1024,
		`NexusFailureMessageMaxBytes caps a failure message returned by a customer's Nexus compute endpoint
before it is stored on the WCI.`,
	)
	HostRegion = dynamicconfig.NewGlobalStringSetting(
		"workercontroller.hostRegion",
		"",
		`HostRegion is the region this history serves, used only when no StaticConfig is supplied (multi-cluster
tests set it per cluster). Empty leaves region-scoped scaling groups inactive.`,
	)
)

// validationIntervalFn reads the workflow's periodic validation interval, with its 1-minute floor.
func validationIntervalFn(dc *dynamicconfig.Collection) func() time.Duration {
	seconds := wciconfig.WorkerControllerPeriodicValidationIntervalSeconds.Get(dc)
	return func() time.Duration { return max(time.Duration(seconds())*time.Second, time.Minute) }
}
