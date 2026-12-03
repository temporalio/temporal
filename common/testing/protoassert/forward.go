// TODO: Remove this forwarding file once all callers use go.temporal.io/testx/protoassert.
package protoassert

import (
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"go.temporal.io/testx/protoassert"
	"google.golang.org/protobuf/proto"
)

type ProtoAssertions = protoassert.ProtoAssertions

func New(t assert.TestingT) ProtoAssertions {
	return protoassert.New(t)
}

func ProtoEqual(t assert.TestingT, a proto.Message, b proto.Message) bool {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	return protoassert.ProtoEqual(t, a, b)
}

func NotProtoEqual(t assert.TestingT, a proto.Message, b proto.Message) bool {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	return protoassert.NotProtoEqual(t, a, b)
}

func ProtoSliceEqual[T proto.Message](t assert.TestingT, a []T, b []T) bool {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	return protoassert.ProtoSliceEqual(t, a, b)
}

func ProtoElementsMatch(t assert.TestingT, a any, b any, msgAndArgs ...any) bool {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	return protoassert.ProtoElementsMatch(t, a, b, msgAndArgs...)
}

func DeepEqual(t assert.TestingT, a any, b any, opts ...cmp.Option) bool { //nolint:forbidigo // forwards to protoassert
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	return protoassert.DeepEqual(t, a, b, opts...)
}
