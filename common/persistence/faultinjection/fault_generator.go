package faultinjection

import "go.temporal.io/server/common/persistence"

type (
	faultGenerator interface {
		// request is nil for methods whose request is not a struct. Taking the interface makes a
		// generated wrapper fail to compile for a request type without a namespace.
		generate(methodName string, request persistence.RequestNamespace) *fault
	}
)
