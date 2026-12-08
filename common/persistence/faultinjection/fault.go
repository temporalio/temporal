package faultinjection

import "fmt"

type (
	fault struct {
		err error
		// execOp indicates whether the operation should be executed before returning the error.
		execOp bool
		// How often this fault should be injected. 0.0 means never, 1.0 means always.
		rate float64
		// after gets the store result and returns an error to inject, or nil to preserve the result.
		after func(response any, callErr error) error
	}
)

func newFaultFromError(err error, rate float64) fault {
	return fault{
		err:  err,
		rate: rate,
	}
}

// newFault returns an error based on the provided name. If the name is not recognized, then this method will
// panic.
func newFault(errName string, errRate float64, methodName string) fault {
	header := fmt.Sprintf("fault injection error at %s with %.2f rate", methodName, errRate)
	if errName == "ExecuteAndTimeout" {
		// Special error which emulates case, when caller got a Timeout error,
		// but operation actually reached persistence and was executed successfully.
		f := newFaultFromError(namedError("Timeout", header), errRate)
		f.execOp = true
		return f
	}
	err := namedError(errName, header)
	if err == nil {
		//nolint:forbidigo // a configuration error
		panic(fmt.Sprintf("unsupported error type: %v", errName))
	}
	return newFaultFromError(err, errRate)
}

// inject reports whether an after-hook replaced the result, so the wrapper can clear its response.
func (f *fault) inject(op func() error, response func() any) (replaced bool, err error) {
	if f == nil {
		return false, op()
	}
	if f.after == nil && !f.execOp {
		return false, f.err
	}
	callErr := op()
	if f.after != nil {
		if err := f.after(response(), callErr); err != nil {
			return true, err
		}
	}
	if callErr != nil {
		return false, callErr
	}
	return false, f.err
}
