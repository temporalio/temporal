package protoassert_test

import (
	"testing"

	"go.temporal.io/testx/protoassert"
	"google.golang.org/protobuf/types/known/apipb"
)

const myUUID = "deb7b204-b384-4fde-85c6-e5a56c42336a"

type noProtoNoCry struct {
	A float64
	B string
	C []bool
}

type canHazProto struct {
	A float64
	B *apipb.Mixin
}

func TestProtoElementsMatch(t *testing.T) {
	assert := protoassert.New(t)
	for _, tc := range []struct {
		Name string
		A    any
		B    any
	}{{
		Name: "Shallow proto object - in order",
		A: []*apipb.Mixin{{
			Name: "some random workflow ID",
			Root: myUUID,
		}, {
			Name: "second workflow",
			Root: myUUID,
		}},
		B: []*apipb.Mixin{{
			Name: "some random workflow ID",
			Root: myUUID,
		}, {
			Name: "second workflow",
			Root: myUUID,
		}},
	}, {
		Name: "Shallow proto object - out of order",
		A: []*apipb.Mixin{{
			Name: "some random workflow ID",
			Root: myUUID,
		}, {
			Name: "second workflow",
			Root: myUUID,
		}},
		B: []*apipb.Mixin{{
			Name: "second workflow",
			Root: myUUID,
		}, {
			Name: "some random workflow ID",
			Root: myUUID,
		}},
	}, {
		Name: "Structs containing proto",
		A: []canHazProto{{
			A: 13,
			B: &apipb.Mixin{
				Name: "some random workflow ID",
				Root: myUUID,
			},
		}, {
			A: 12,
			B: &apipb.Mixin{
				Name: "second random workflow ID",
				Root: myUUID,
			},
		}},
		B: []canHazProto{{
			A: 12,
			B: &apipb.Mixin{
				Name: "second random workflow ID",
				Root: myUUID,
			},
		}, {
			A: 13,
			B: &apipb.Mixin{
				Name: "some random workflow ID",
				Root: myUUID,
			},
		}},
	}, {
		Name: "Nested proto struct",
		A: []*apipb.Api{
			{
				Mixins: []*apipb.Mixin{{
					Name: "some random workflow ID",
					Root: myUUID,
				}},
			}, {
				Mixins: []*apipb.Mixin{{
					Name: "second random workflow ID",
					Root: myUUID,
				}},
			}},
		B: []*apipb.Api{
			{
				Mixins: []*apipb.Mixin{{
					Name: "second random workflow ID",
					Root: myUUID,
				}},
			}, {
				Mixins: []*apipb.Mixin{{
					Name: "some random workflow ID",
					Root: myUUID,
				}},
			}},
	}} {
		if !assert.ProtoElementsMatch(tc.A, tc.B) {
			t.Errorf("%s: expected equality", tc.Name)
		}
	}
}
