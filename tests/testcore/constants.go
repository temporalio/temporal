package testcore

import (
	"time"

	"go.temporal.io/server/common/testing/await"
)

const (
	DefaultPageSize   = 5
	PprofTestPort     = 7000
	TlsCertCommonName = "my-common-name"
	ClientSuiteLimit  = 10
	// TODO (alex): replace all sleeps with WaitForESToSettle with s.Eventually()
	WaitForESToSettle = 4 * time.Second // wait es shards for some time ensure data consistent
)

// AwaitESToSettle is the await timeout for Elasticsearch shards to become consistent.
var AwaitESToSettle = await.Timeout(WaitForESToSettle)
