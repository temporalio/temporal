// Package require stubs the assertion functions the analyzer recognizes.
package require

type Assertions struct{}

func (*Assertions) Equal(any, any)       {}
func (*Assertions) Error(error)          {}
func (*Assertions) ErrorIs(error, error) {}
func (*Assertions) NoError(error)        {}
func (*Assertions) NotNil(any)           {}
func (*Assertions) NotEmpty(any)         {}
func (*Assertions) Len(any, int)         {}

func Error(any, error)                    {}
func Errorf(any, error, string, ...any)   {}
func NoErrorf(any, error, string, ...any) {}
