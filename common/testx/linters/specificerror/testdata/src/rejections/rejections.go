// Package rejections exercises weak rejection assertion diagnostics.
package rejections

import "errors"

// Problem is one rejection.
type Problem struct {
	Message string
}

// ErrBad is a sentinel rejection.
var ErrBad = errors.New("bad")

// Check rejects its input.
func Check() error {
	return ErrBad
}

// Validate rejects its input with problems.
func Validate() []Problem {
	return []Problem{{Message: "bad"}}
}

// Count returns a non-rejection slice.
func Count() []int {
	return []int{1}
}
