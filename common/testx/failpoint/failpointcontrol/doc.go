// Package failpointcontrol defines the API for controlling declared failpoints by name
// in a test process. Use [Control.Block] and [Control.WaitBlocked] to hold and observe executions.
// [Control.UnblockOne] releases exactly one execution. [Control.Remove] and [Control.RemoveAll]
// release all executions held by the registrations they remove.
package failpointcontrol
