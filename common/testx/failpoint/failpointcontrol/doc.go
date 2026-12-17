// Package failpointcontrol controls declared failpoints by name in a test process.
// A Controller owns the registrations it installs in a registry and arbitrates
// between rule updates from configuration and updates through Control. Use one
// Controller for both sources of rules for a registry.
package failpointcontrol
