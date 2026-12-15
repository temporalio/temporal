//go:build !test_dep

package failpointservice

import "go.uber.org/fx"

// Module leaves remote failpoint control unavailable without the test_dep build tag.
var Module = fx.Options()

// InternodeModule leaves remote failpoint control unavailable without the test_dep build tag.
var InternodeModule = Module

// Controller is unused without the test_dep build tag.
type Controller struct{}

// ProcessModule leaves remote failpoint control unavailable without the test_dep build tag.
var ProcessModule = Module
