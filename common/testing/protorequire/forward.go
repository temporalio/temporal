// TODO: Remove this forwarding file once all callers use go.temporal.io/testx/protorequire.
package protorequire

import (
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/protorequire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type (
	Option          = protorequire.Option
	ProtoAssertions = protorequire.ProtoAssertions
)

func IgnoreFields(fields ...protoreflect.Name) Option {
	return protorequire.IgnoreFields(fields...)
}

func New(t require.TestingT) ProtoAssertions {
	return protorequire.New(t)
}

func ProtoEqual(t require.TestingT, a proto.Message, b proto.Message, opts ...Option) {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	protorequire.ProtoEqual(t, a, b, opts...)
}

func NotProtoEqual(t require.TestingT, a proto.Message, b proto.Message) {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	protorequire.NotProtoEqual(t, a, b)
}

func ProtoSliceEqual[T proto.Message](t require.TestingT, a []T, b []T) {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	protorequire.ProtoSliceEqual(t, a, b)
}

func ProtoElementsMatch(t require.TestingT, a any, b any, msgAndArgs ...any) {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	protorequire.ProtoElementsMatch(t, a, b, msgAndArgs...)
}

func DeepEqual(t require.TestingT, a any, b any, opts ...cmp.Option) {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	protorequire.DeepEqual(t, a, b, opts...)
}
