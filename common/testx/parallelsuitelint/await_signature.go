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
//	func Require(ctx context.Context, tb testing.TB, condition func(*await.T), timeout, interval time.Duration)
//	func RequireTrue(tb testing.TB, condition func() bool, timeout, interval time.Duration)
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
	case "Require", "Requiref", "RequireTrue", "RequireTruef":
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

// matchesAwaitPollingSignature matches the four polling helpers. The shape depends on
// the name: Require and Requiref take a context first and a callback over *await.T,
// the RequireTrue forms take no context and a func() bool, and the f forms end with a
// format string and variadic arguments.
//
//	Require     (ctx, tb, func(*await.T), timeout, interval)
//	Requiref    (ctx, tb, func(*await.T), timeout, interval, msg string, args ...any)
//	RequireTrue (tb, func() bool, timeout, interval)
//	RequireTruef(tb, func() bool, timeout, interval, msg string, args ...any)
func matchesAwaitPollingSignature(fn *types.Func, awaitType *types.Named) bool {
	sig := fn.Signature()
	name := fn.Name()
	hasContext := name == "Require" || name == "Requiref"
	formatted := name == "Requiref" || name == "RequireTruef"
	handleIndex, arity := 0, 4
	if hasContext {
		handleIndex++
		arity++
	}
	if formatted {
		arity += 2
	}
	params := sig.Params()
	if params.Len() != arity || sig.Results().Len() != 0 || sig.TypeParams().Len() != 0 || sig.Variadic() != formatted {
		return false
	}
	if hasContext && !isNamedType(params.At(0).Type(), "context", "Context") {
		return false
	}
	if !isNamedType(params.At(handleIndex).Type(), "testing", "TB") ||
		!isNamedType(params.At(handleIndex+2).Type(), "time", "Duration") ||
		!isNamedType(params.At(handleIndex+3).Type(), "time", "Duration") {
		return false
	}
	callbackParams := types.NewTuple()
	callbackResults := types.NewTuple(types.NewVar(token.NoPos, nil, "", types.Typ[types.Bool]))
	if hasContext {
		callbackParams = types.NewTuple(types.NewVar(token.NoPos, nil, "", types.NewPointer(awaitType)))
		callbackResults = types.NewTuple()
	}
	callback := types.NewSignatureType(nil, nil, nil, callbackParams, callbackResults, false)
	if !types.Identical(params.At(handleIndex+1).Type(), callback) {
		return false
	}
	return !formatted || types.Identical(params.At(arity-2).Type(), types.Typ[types.String]) &&
		types.Identical(params.At(arity-1).Type(), types.NewSlice(types.Universe.Lookup("any").Type()))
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
