// TODO: Remove this forwarding file once all callers use go.temporal.io/testx/testrunner.
package testrunner

import "go.temporal.io/testx/testrunner"

// Main runs the test runner command.
func Main() {
	testrunner.Main()
}
