package protorequire_test

import (
	"testing"

	"go.temporal.io/testx/protorequire"
	"google.golang.org/protobuf/types/known/apipb"
)

const myUUID = "deb7b204-b384-4fde-85c6-e5a56c42336a"

type mockT struct {
	failed bool
}

func (m *mockT) Errorf(string, ...any) {
	m.failed = true
}

func (m *mockT) FailNow() {
	m.failed = true
}

func TestProtoEqualIgnoreFields(t *testing.T) {
	a := &apipb.Api{
		Mixins: []*apipb.Mixin{{
			Name: "wf-1",
			Root: myUUID,
		}},
		Syntax:  1,
		Version: "queue-a",
	}
	b := &apipb.Api{
		Mixins: []*apipb.Mixin{{
			Name: "wf-1",
			Root: myUUID,
		}},
		Syntax:  2,
		Version: "queue-b",
	}

	t.Run("all differing fields ignored", func(t *testing.T) {
		protorequire.ProtoEqual(t, a, b,
			protorequire.IgnoreFields(
				"syntax",
				"version",
			),
		)
	})

	t.Run("partial ignore still fails", func(t *testing.T) {
		mt := &mockT{}
		protorequire.ProtoEqual(mt, a, b,
			protorequire.IgnoreFields(
				"syntax",
			),
		)
		if !mt.failed {
			t.Fatal("expected comparison to fail when not all differing fields are ignored")
		}
	})
}

type canHazProto struct {
	A float64
	B *apipb.Mixin
}

func TestProtoElementsMatch(t *testing.T) {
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
		t.Run(tc.Name, func(t *testing.T) {
			mt := &mockT{}
			protorequire.ProtoElementsMatch(mt, tc.A, tc.B)
			if mt.failed {
				t.Error("expected equality")
			}
		})
	}

	t.Run("mismatch fails", func(t *testing.T) {
		a := []*apipb.Mixin{{Name: "wf-a", Root: myUUID}}
		b := []*apipb.Mixin{{Name: "wf-b", Root: myUUID}}
		mt := &mockT{}
		protorequire.ProtoElementsMatch(mt, a, b)
		if !mt.failed {
			t.Fatal("expected comparison to fail for differing element sets")
		}
	})
}

func TestDeepEqual(t *testing.T) {
	a := &apipb.Mixin{Name: "wf-1", Root: myUUID}

	t.Run("equal values pass", func(t *testing.T) {
		b := &apipb.Mixin{Name: "wf-1", Root: myUUID}
		mt := &mockT{}
		protorequire.DeepEqual(mt, a, b)
		if mt.failed {
			t.Fatal("expected equal values to pass")
		}
	})

	t.Run("differing values fail", func(t *testing.T) {
		b := &apipb.Mixin{Name: "wf-2", Root: myUUID}
		mt := &mockT{}
		protorequire.DeepEqual(mt, a, b)
		if !mt.failed {
			t.Fatal("expected differing values to fail")
		}
	})

	type wrapper struct {
		Count     int
		Execution *apipb.Mixin
	}

	t.Run("plain struct with differing non-string field fails", func(t *testing.T) {
		mt := &mockT{}
		protorequire.DeepEqual(mt, wrapper{Count: 1}, wrapper{Count: 2})
		if !mt.failed {
			t.Fatal("expected structs with differing non-string fields to fail")
		}
	})

	t.Run("struct containing differing proto fails", func(t *testing.T) {
		b := &apipb.Mixin{Name: "wf-2", Root: myUUID}
		mt := &mockT{}
		protorequire.DeepEqual(mt, wrapper{Execution: a}, wrapper{Execution: b})
		if !mt.failed {
			t.Fatal("expected struct containing differing proto to fail")
		}
	})
}
