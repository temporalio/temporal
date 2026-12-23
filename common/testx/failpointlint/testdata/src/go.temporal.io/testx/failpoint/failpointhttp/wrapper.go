package failpointhttp

import (
	"net/http"

	"go.temporal.io/testx/failpoint"
)

type Wrapper struct{}

func NewWrapper(*failpoint.Registry, func(*http.Request) []failpoint.ScopeValue) Wrapper {
	return Wrapper{}
}
