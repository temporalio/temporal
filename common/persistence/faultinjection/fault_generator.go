package faultinjection

import "context"

type (
	faultGenerator interface {
		generate(ctx context.Context, methodName string, request any) *fault
	}
)
