// Package sibling checks that an opt-out for requiredsuites/neighbor does not cover requiredsuites/neighbor_test.
package sibling

import "testing"

func TestOrdinary(t *testing.T) {} // want "use parallelsuite.Run for tests"
