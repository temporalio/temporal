package parallelsuitelint

import (
	"go/token"
	"go/types"
)

// Export data can omit declarations from packages that are imported only transitively.
// When the await package's own declaration is unavailable, the signature is rebuilt
// from the await function's name and compared structurally. For example, a forwarding
// wrapper in another package matches when it declares:
//
//	func Require(ctx context.Context, tb testing.TB, condition func(*await.T), opts ...await.Option)
//	func RequireTrue(tb testing.TB, condition func() bool, opts ...await.Option)
//	func Rcv[T any](tb testing.TB, ch <-chan T) T
//
// A function with the same name but another shape, such as a different callback
// type or an extra parameter, does not match.
func matchesAwaitSignature(fn *types.Func, awaitType *types.Named) bool {
	switch fn.Name() {
	case "Rcv", "Snd":
		return matchesAwaitChannelSignature(fn)
	case "WaitGroup":
		sig := fn.Signature()
		params := sig.Params()
		if params.Len() != 2 || sig.Results().Len() != 0 || sig.TypeParams().Len() != 0 || sig.Variadic() ||
			!isNamedType(params.At(0).Type(), "testing", "TB") {
			return false
		}
		group, ok := types.Unalias(params.At(1).Type()).(*types.Pointer)
		return ok && isNamedType(group.Elem(), "sync", "WaitGroup")
	case "Require", "RequireTrue":
		return matchesAwaitPollingSignature(fn, awaitType)
	default:
		return false
	}
}

// matchesAwaitChannelSignature matches the generic channel helpers.
//
//	func Rcv[T any](tb testing.TB, ch <-chan T) T
//	func Snd[T any](tb testing.TB, ch chan<- T, value T)
func matchesAwaitChannelSignature(fn *types.Func) bool {
	sig := fn.Signature()
	params, results := sig.Params(), sig.Results()
	if sig.TypeParams().Len() != 1 || sig.Variadic() || params.Len() < 2 || !isNamedType(params.At(0).Type(), "testing", "TB") {
		return false
	}
	element := sig.TypeParams().At(0)
	if !types.Identical(element.Constraint(), types.Universe.Lookup("any").Type()) {
		return false
	}
	if fn.Name() == "Rcv" {
		return params.Len() == 2 && results.Len() == 1 &&
			types.Identical(params.At(1).Type(), types.NewChan(types.RecvOnly, element)) &&
			types.Identical(results.At(0).Type(), element)
	}
	return params.Len() == 3 && results.Len() == 0 &&
		types.Identical(params.At(1).Type(), types.NewChan(types.SendOnly, element)) &&
		types.Identical(params.At(2).Type(), element)
}

// matchesAwaitPollingSignature matches the polling helpers. Require takes a
// context first and a callback over *await.T. RequireTrue takes no context and
// a func() bool. Both take variadic await options.
//
//	Require(ctx, tb, func(*await.T), opts ...await.Option)
//	RequireTrue(tb, func() bool, opts ...await.Option)
func matchesAwaitPollingSignature(fn *types.Func, awaitType *types.Named) bool {
	sig := fn.Signature()
	hasContext := fn.Name() == "Require"
	handleIndex := 0
	if hasContext {
		handleIndex = 1
	}
	params := sig.Params()
	if params.Len() != handleIndex+3 || sig.Results().Len() != 0 || sig.TypeParams().Len() != 0 || !sig.Variadic() {
		return false
	}
	if hasContext && !isNamedType(params.At(0).Type(), "context", "Context") {
		return false
	}
	if !isNamedType(params.At(handleIndex).Type(), "testing", "TB") {
		return false
	}
	options, ok := params.At(handleIndex + 2).Type().(*types.Slice)
	if !ok || !isNamedType(options.Elem(), awaitPath, "Option") {
		return false
	}
	callbackParams := types.NewTuple()
	callbackResults := types.NewTuple(types.NewVar(token.NoPos, nil, "", types.Typ[types.Bool]))
	if hasContext {
		callbackParams = types.NewTuple(types.NewVar(token.NoPos, nil, "", types.NewPointer(awaitType)))
		callbackResults = types.NewTuple()
	}
	callback := types.NewSignatureType(nil, nil, nil, callbackParams, callbackResults, false)
	return types.Identical(params.At(handleIndex+1).Type(), callback)
}

// isNamedType reports whether t is the named type path.name, looking through aliases.
//
//	isNamedType(t, "testing", "TB")
func isNamedType(t types.Type, path, name string) bool {
	named, ok := types.Unalias(t).(*types.Named)
	if !ok {
		return false
	}
	obj := named.Obj()
	return obj.Pkg() != nil && obj.Pkg().Path() == path && obj.Name() == name
}
