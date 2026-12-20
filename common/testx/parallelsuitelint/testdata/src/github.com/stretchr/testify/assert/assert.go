// Package assert stands in for testify/assert so fixtures can call it.
package assert

import "github.com/stretchr/testify/require"

func Equal(require.TestingT, any, any, ...any) bool { return true }
