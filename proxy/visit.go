package proxy

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"

	commonpb "go.temporal.io/api/common/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	apiproxy "go.temporal.io/api/proxy"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/anypb"
)

const publicAPIPkgPrefix = "go.temporal.io/api/"

// OpaqueFunc is called for data the visitor cannot type, such as a blob of an unknown type or an
// Any whose type is not registered. It is called once for each non-empty piece, and path locates
// the piece in the visited message. The function may only observe the data, not change it.
// Returning an error fails the visit; returning nil passes the data through unchanged and the
// visit continues.
type OpaqueFunc func(ctx context.Context, path string, data []byte) error

// EventBlobFallbackFunc is called when a history event blob cannot be decoded, with the blob and
// the decode error. It must not change the blob. It may return the events it decoded some other
// way, for example after repairing data from an older peer; they are visited and replace the
// blob's contents, re-encoded with the blob's encoding. Returning an error fails the visit, and so
// does returning no events and no error, since that would drop the blob's events.
type EventBlobFallbackFunc func(
	ctx context.Context,
	blob *commonpb.DataBlob,
	decodeErr error,
) ([]*historypb.HistoryEvent, error)

// VisitOptions configures Visit.
type VisitOptions struct {
	// Payloads, if set, is applied to every payload found. Its Visitor must be set.
	Payloads *apiproxy.VisitPayloadsOptions
	// Failures, if set, is applied to every failure found. Its Visitor must be set.
	Failures *apiproxy.VisitFailuresOptions
	// FailuresAfter visits failures after payloads. By default failures are visited first, so
	// that payloads produced by a failure visitor are seen by the payload visitor.
	FailuresAfter bool
	// Opaque is called for data that cannot be typed. It is required. See OpaqueFunc.
	Opaque OpaqueFunc
	// EventBlobFallback is called when a history event blob cannot be decoded. Optional; without
	// it, such a blob goes to Opaque. See EventBlobFallbackFunc.
	EventBlobFallback EventBlobFallbackFunc
	// MessageHook is called on entering each internal message, and on the decoded events of each
	// event batch as a *historypb.History, before anything inside it is visited. Optional. See
	// MessageHookFunc.
	MessageHook MessageHookFunc
}

// MessageHookFunc is called on entering a message during a visit. ctx carries the message's
// path, which PathFromContext returns, and the namespace ID if the walk has found one. The
// context it returns is used for everything inside the message, so a hook can record what it
// learns from the message for the payload and failure visitors below it. The walk goes from the
// outside in, so a hook sees enclosing messages first. It must not change the message, and it
// may be called more than once for the same message, for example when payloads and failures are
// visited in separate passes. Returning an error fails the visit.
//
// It is not called inside public API messages, which go.temporal.io/api/proxy walks; use
// VisitPayloadsOptions.ContextHook for those.
type MessageHookFunc func(ctx context.Context, msg proto.Message) (context.Context, error)

func (o *VisitOptions) validate() error {
	if o.Opaque == nil {
		return errors.New("proxy: VisitOptions.Opaque must be set")
	}
	if o.Payloads == nil && o.Failures == nil {
		return errors.New("proxy: VisitOptions needs at least one of Payloads or Failures")
	}
	if o.Payloads != nil && o.Payloads.Visitor == nil {
		return errors.New("proxy: VisitOptions.Payloads.Visitor must be set")
	}
	if o.Failures != nil && o.Failures.Visitor == nil {
		return errors.New("proxy: VisitOptions.Failures.Visitor must be set")
	}
	return nil
}

// Visit visits the payloads and failures in msg, which must be an AdminService message, a CHASM
// or persistence message reachable from one, or a public API message. Any other message is an
// error. msg is changed in place.
func Visit(ctx context.Context, msg proto.Message, opts VisitOptions) error {
	if err := opts.validate(); err != nil {
		return err
	}
	if msg == nil {
		return errors.New("proxy: cannot visit a nil message")
	}

	w := newWalker(opts)
	t := reflect.TypeOf(msg)
	if _, ok := internalTypes[t]; ok {
		return w.visit(ctx, nil, msg)
	}
	if isPublicType(t) {
		return w.visitPublic(ctx, nil, msg)
	}
	return fmt.Errorf("proxy: %T is not an admin service or public API message", msg)
}

// Covers reports whether Visit accepts messages of the named type: public API messages, and the
// internal messages the walker has a case for. That includes the messages of the server packages
// whose messages its system workflows pass to each other inside payloads (batch, deployment, and
// schedule) that hold something to visit, so a caller that decodes such a payload can tell
// whether Visit can see into it.
func Covers(name protoreflect.FullName) bool {
	mt, err := protoregistry.GlobalTypes.FindMessageByName(name)
	if err != nil {
		return false
	}
	t := reflect.TypeOf(mt.Zero().Interface())
	if _, ok := internalTypes[t]; ok {
		return true
	}
	return isPublicType(t)
}

// VisitPayloads visits only the payloads in msg. See Visit.
func VisitPayloads(
	ctx context.Context,
	msg proto.Message,
	opts apiproxy.VisitPayloadsOptions,
	opaque OpaqueFunc,
) error {
	return Visit(ctx, msg, VisitOptions{Payloads: &opts, Opaque: opaque})
}

// VisitFailures visits only the failures in msg. See Visit.
func VisitFailures(
	ctx context.Context,
	msg proto.Message,
	opts apiproxy.VisitFailuresOptions,
	opaque OpaqueFunc,
) error {
	return Visit(ctx, msg, VisitOptions{Failures: &opts, Opaque: opaque})
}

func isPublicType(t reflect.Type) bool {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return strings.HasPrefix(t.PkgPath(), publicAPIPkgPrefix)
}

// walker carries the options through a traversal. Its visit method is generated.
type walker struct {
	opts *VisitOptions
	// state is shared by every walker derived from the same Visit call.
	state *walkState
}

// walkState tracks whether the visit changed anything, so a decoded blob is re-encoded only
// when its contents changed. Re-encoding unchanged data could still change its bytes, since map
// fields have no fixed order on the wire. dirty is atomic because api-go may call the wrapped
// payload visitor from several goroutines when ConcurrencyLimit is above 1.
type walkState struct {
	dirty atomic.Bool
}

// newWalker returns a walker whose callbacks mark the walk dirty when they change what they are
// given. The wrapped options are also what api-go sees, so changes inside public messages count.
func newWalker(opts VisitOptions) *walker {
	state := &walkState{}
	if opts.Payloads != nil {
		opts.Payloads = state.wrapPayloads(opts.Payloads)
	}
	if opts.Failures != nil {
		opts.Failures = state.wrapFailures(opts.Failures)
	}
	return &walker{opts: &opts, state: state}
}

// wrapPayloads returns a copy of pv whose callbacks mark s dirty when they change their input.
// A visitor may change a payload in place and return the same pointer, so contents are compared.
func (s *walkState) wrapPayloads(pv *apiproxy.VisitPayloadsOptions) *apiproxy.VisitPayloadsOptions {
	wrapped := *pv
	wrapped.Visitor = func(vctx *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
		before := make([]proto.Message, len(ps))
		for i, p := range ps {
			before[i] = proto.Clone(p)
		}
		out, err := pv.Visitor(vctx, ps)
		if payloadsChanged(before, out) {
			s.dirty.Store(true)
		}
		return out, err
	}
	if pv.WellKnownAnyVisitor != nil {
		wrapped.WellKnownAnyVisitor = func(vctx *apiproxy.VisitPayloadsContext, a *anypb.Any) error {
			return s.track(a, func() error { return pv.WellKnownAnyVisitor(vctx, a) })
		}
	}
	return &wrapped
}

// wrapFailures returns a copy of fv whose callbacks mark s dirty when they change their input.
func (s *walkState) wrapFailures(fv *apiproxy.VisitFailuresOptions) *apiproxy.VisitFailuresOptions {
	wrapped := *fv
	wrapped.Visitor = func(vctx *apiproxy.VisitFailuresContext, f *failurepb.Failure) error {
		return s.track(f, func() error { return fv.Visitor(vctx, f) })
	}
	if fv.WellKnownAnyVisitor != nil {
		wrapped.WellKnownAnyVisitor = func(vctx *apiproxy.VisitFailuresContext, a *anypb.Any) error {
			return s.track(a, func() error { return fv.WellKnownAnyVisitor(vctx, a) })
		}
	}
	return &wrapped
}

// payloadsChanged reports whether a payload visitor's output differs from clones of its input.
func payloadsChanged(before []proto.Message, out []*commonpb.Payload) bool {
	if len(out) != len(before) {
		return true
	}
	for i := range out {
		if !proto.Equal(out[i], before[i]) {
			return true
		}
	}
	return false
}

// track runs fn, which may change m, and marks s dirty if it did.
func (s *walkState) track(m proto.Message, fn func() error) error {
	before := proto.Clone(m)
	err := fn()
	if !proto.Equal(before, m) {
		s.dirty.Store(true)
	}
	return err
}

// scope runs fn with a fresh dirty flag and reports whether fn changed anything. A change also
// dirties the enclosing scope, so an outer blob holding a changed inner blob is re-encoded too.
// scope only runs on the walker's goroutine, and api-go waits for its visitor goroutines before
// returning, so no visitor write lands between the final Load and Store.
func (w *walker) scope(fn func() error) (bool, error) {
	outer := w.state.dirty.Swap(false)
	err := fn()
	changed := w.state.dirty.Load()
	w.state.dirty.Store(outer || changed)
	return changed, err
}

// visitPublic hands a public API message to api-go's visitors, which already know every payload
// and failure such a message can hold. It also works directly on *failurepb.Failure and
// *commonpb.Payloads.
func (w *walker) visitPublic(ctx context.Context, p *path, m proto.Message) error {
	if m == nil || !m.ProtoReflect().IsValid() {
		return nil
	}
	ctx = withPath(ctx, p)

	failures := func() error {
		if w.opts.Failures == nil {
			return nil
		}
		return apiproxy.VisitFailures(ctx, m, *w.opts.Failures)
	}
	payloads := func() error {
		if w.opts.Payloads == nil {
			return nil
		}
		return apiproxy.VisitPayloads(ctx, m, *w.opts.Payloads)
	}

	first, second := failures, payloads
	if w.opts.FailuresAfter {
		first, second = payloads, failures
	}
	if err := first(); err != nil {
		return err
	}
	return second()
}

// enter calls the MessageHook, if set, on entering m at p, and returns the context to visit m's
// contents with.
func (w *walker) enter(ctx context.Context, p *path, m proto.Message) (context.Context, error) {
	if w.opts.MessageHook == nil {
		return ctx, nil
	}
	next, err := w.opts.MessageHook(withPath(ctx, p), m)
	if err != nil {
		return nil, err
	}
	if next == nil {
		return nil, fmt.Errorf("proxy: MessageHook returned a nil context at %s", p)
	}
	return next, nil
}

// skipSearchAttributes reports whether the payload options ask to skip search attributes. The
// generated walker checks it before visiting an internal search_attributes map, as api-go does
// for SearchAttributes messages.
func (w *walker) skipSearchAttributes() bool {
	return w.opts.Payloads != nil && w.opts.Payloads.SkipSearchAttributes
}

// visitPayloadInPlace runs the payload visitor on a single payload and writes the result back
// into pl. Writing through the pointer means generated code needs no setters and it works for
// map values. api-go's VisitPayloads cannot do this because it does not accept a bare Payload.
// parent is the message holding pl, passed to the visitor as api-go does.
func (w *walker) visitPayloadInPlace(ctx context.Context, p *path, parent proto.Message, pl *commonpb.Payload) error {
	if pl == nil || w.opts.Payloads == nil {
		return nil
	}

	vctx := &apiproxy.VisitPayloadsContext{Context: withPath(ctx, p), Parent: parent, SinglePayloadRequired: true}
	out, err := w.opts.Payloads.Visitor(vctx, []*commonpb.Payload{pl})
	if err != nil {
		return err
	}
	if len(out) != 1 {
		return fmt.Errorf("proxy: payload visitor returned %d payloads for a single payload, want 1", len(out))
	}

	// Resetting pl when the visitor handed it back unchanged would wipe it.
	if out[0] != pl {
		if !proto.Equal(out[0], pl) {
			w.state.dirty.Store(true)
		}
		proto.Reset(pl)
		proto.Merge(pl, out[0])
	}
	return nil
}

// visitAny visits the message packed in a. Payloads and failures are handled independently: a
// kind whose options set a WellKnownAnyVisitor gets that hook, and an enabled kind without one
// gets the default unpack, visit (that kind only), repack. If neither kind has a hook the Any is
// unpacked once for both. If both have hooks, the contents are not traversed here. An Any whose
// type is not registered is reported to Opaque on the default path.
func (w *walker) visitAny(ctx context.Context, p *path, a *anypb.Any) error {
	if a == nil {
		return nil
	}

	pv, fv := w.opts.Payloads, w.opts.Failures
	hasPayloadHook := pv != nil && pv.WellKnownAnyVisitor != nil
	hasFailureHook := fv != nil && fv.WellKnownAnyVisitor != nil
	if !hasPayloadHook && !hasFailureHook {
		return w.visitAnyContents(ctx, p, a)
	}

	// Each kind is handled independently, as api-go does. A hooked kind gets its hook. An
	// enabled kind without a hook gets the default unpack, visit, repack with only that kind.
	payloads := func() error {
		switch {
		case hasPayloadHook:
			return pv.WellKnownAnyVisitor(&apiproxy.VisitPayloadsContext{Context: ctx, Parent: a}, a)
		case pv != nil:
			return w.only(pv, nil).visitAnyContents(ctx, p, a)
		}
		return nil
	}
	failures := func() error {
		switch {
		case hasFailureHook:
			return fv.WellKnownAnyVisitor(&apiproxy.VisitFailuresContext{Context: ctx, Parent: a}, a)
		case fv != nil:
			return w.only(nil, fv).visitAnyContents(ctx, p, a)
		}
		return nil
	}

	first, second := failures, payloads
	if w.opts.FailuresAfter {
		first, second = payloads, failures
	}
	if err := first(); err != nil {
		return err
	}
	return second()
}

// only returns a walker that applies just the given options, keeping everything else.
func (w *walker) only(pv *apiproxy.VisitPayloadsOptions, fv *apiproxy.VisitFailuresOptions) *walker {
	opts := *w.opts
	opts.Payloads, opts.Failures = pv, fv
	return &walker{opts: &opts, state: w.state}
}

// visitAnyContents unpacks a, visits the message, and repacks it. An Any whose type is not
// registered, or is neither a public API type nor one the walker has a case for, is reported to
// Opaque. api-go would silently skip a type it doesn't know.
func (w *walker) visitAnyContents(ctx context.Context, p *path, a *anypb.Any) error {
	child, err := a.UnmarshalNew()
	if errors.Is(err, protoregistry.NotFound) {
		return w.opaque(ctx, p, a.GetValue())
	}
	if err != nil {
		return fmt.Errorf("proxy: unmarshaling any at %s: %w", p, err)
	}

	t := reflect.TypeOf(child)
	_, internal := internalTypes[t]
	if !internal && !isPublicType(t) {
		return w.opaque(ctx, p, a.GetValue())
	}
	changed, err := w.scope(func() error {
		if internal {
			return w.visit(ctx, p, child)
		}
		return w.visitPublic(ctx, p, child)
	})
	if err != nil || !changed {
		return err
	}

	if err := a.MarshalFrom(child); err != nil {
		return fmt.Errorf("proxy: marshaling any at %s: %w", p, err)
	}
	return nil
}

// opaque reports undecodable bytes to the caller's OpaqueFunc. Empty data is ignored.
func (w *walker) opaque(ctx context.Context, p *path, data []byte) error {
	if len(data) == 0 {
		return nil
	}
	return w.opts.Opaque(ctx, p.String(), data)
}
