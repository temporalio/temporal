package chasm

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/testing/protoassert"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/tasks"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func logTagValues(tags []tag.Tag) map[string]any {
	values := make(map[string]any, len(tags))
	for _, logTag := range tags {
		values[logTag.Key()] = logTag.Value()
	}
	return values
}

type (
	nodeSuite struct {
		suite.Suite
		*require.Assertions
		protorequire.ProtoAssertions

		controller  *gomock.Controller
		nodeBackend *MockNodeBackend
		testLibrary *TestLibrary

		registry        *Registry
		timeSource      *clock.EventTimeSource
		nodePathEncoder NodePathEncoder
		logger          log.Logger
		metricsHandler  metrics.Handler
	}
)

func TestNodeSuite(t *testing.T) {
	suite.Run(t, new(nodeSuite))
}

func (s *nodeSuite) SetupTest() {
	s.initAssertions()
	s.controller = gomock.NewController(s.T())
	s.nodeBackend = &MockNodeBackend{}
	s.testLibrary = newTestLibrary(s.controller)

	s.logger = testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
	s.metricsHandler = metrics.NoopMetricsHandler
	s.registry = NewRegistry(s.logger)
	err := s.registry.Register(s.testLibrary)
	s.NoError(err)
	err = s.registry.Register(&CoreLibrary{})
	s.NoError(err)

	s.timeSource = clock.NewEventTimeSource()
	s.nodeBackend.HandleNow = s.timeSource.Now
	s.nodePathEncoder = &testNodePathEncoder{}
}

func (s *nodeSuite) SetupSubTest() {
	s.initAssertions()
}

func (s *nodeSuite) initAssertions() {
	// `s.Assertions` (as well as other test helpers which depends on `s.T()`) must be initialized on
	// both test and subtest levels (but not suite level, where `s.T()` is `nil`).
	//
	// If these helpers are not reinitialized on subtest level, any failed `assert` in
	// subtest will fail the entire test (not subtest) immediately without running other subtests.

	s.Assertions = require.New(s.T())
	s.ProtoAssertions = protorequire.New(s.T())
}

func (s *nodeSuite) TestNewTree() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
		"child1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
			},
		},
		"child2": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 3},
			},
		},
		"child1/grandchild1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 4},
			},
		},
		"child2/grandchild1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 5},
			},
		},
	}
	expectedPreorderNodes := []*persistencespb.ChasmNode{
		persistenceNodes[""],
		persistenceNodes["child1"],
		persistenceNodes["child1/grandchild1"],
		persistenceNodes["child2"],
		persistenceNodes["child2/grandchild1"],
	}

	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)
	s.NotNil(root)

	preorderNodes := s.preorderAndAssertParent(root, nil)
	s.Len(preorderNodes, 5)
	s.Equal(expectedPreorderNodes, preorderNodes)
}

func (s *nodeSuite) TestInitSerializedNode_TypeComponent() {
	node := newNode(s.nodeBase(), nil, "")
	node.initSerializedNode(fieldTypeComponent)

	s.NotNil(node.serializedNode.GetMetadata().GetComponentAttributes(), "node serializedNode must have attributes created")
	s.Nil(node.serializedNode.GetData(), "node serializedNode must not have data before serialize is called")
}

func (s *nodeSuite) TestSerializeNode_ComponentAttributes() {
	node := s.testComponentTree()

	s.Len(node.children, 2)
	s.NotNil(node.children["SubComponent1"].value)
	s.Len(node.children["SubComponent1"].children, 2)
	s.NotNil(node.children["SubComponent1"].children["SubComponent11"].value)
	s.Empty(node.children["SubComponent1"].children["SubComponent11"].children)

	// Serialize root component.
	s.NotNil(node.serializedNode.GetMetadata().GetComponentAttributes())
	s.Nil(node.serializedNode.GetData())
	err := node.serialize()
	s.NoError(err)
	s.NotNil(node.serializedNode)
	s.NotNil(node.serializedNode.GetData(), "node serialized value must have data after serialize is called")
	s.Equal(testComponentTypeID, node.serializedNode.GetMetadata().GetComponentAttributes().GetTypeId(), "node serialized value must have type set")
	s.Equal(valueStateSynced, node.valueState)

	// Serialize subcomponents (there are 2 subcomponents).
	sc1Node := node.children["SubComponent1"]
	s.NotNil(sc1Node.serializedNode.GetMetadata().GetComponentAttributes())
	s.Nil(sc1Node.serializedNode.GetData())
	for _, childNode := range node.children {
		err = childNode.serialize()
		s.NoError(err)
		s.Equal(valueStateSynced, childNode.valueState)
	}
	s.NotNil(sc1Node.serializedNode.GetData(), "child node serialized value must have data after serialize is called")
	s.Equal(testSubComponent1TypeID, sc1Node.serializedNode.GetMetadata().GetComponentAttributes().GetTypeId(), "node serialized value must have type set")

	// Check SubData too.
	sd1Node := node.children["SubData1"]
	s.NoError(err)
	s.NotNil(sd1Node.serializedNode.GetData(), "child node serialized value must have data after serialize is called")
}

func (s *nodeSuite) TestSerializeNode_ClearComponentData() {
	node := s.testComponentTree()

	node.value.(*TestComponent).ComponentData = nil

	err := node.serialize()
	s.NoError(err)
	s.NotNil(node.serializedNode, "node serialized value must be not nil after serialize is called")
	s.NotNil(node.serializedNode.GetMetadata().GetComponentAttributes(), "metadata must have component attributes")
	s.Nil(node.serializedNode.GetData(), "data field must cleared to nil")
	s.Equal(testComponentTypeID, node.serializedNode.GetMetadata().GetComponentAttributes().GetTypeId(), "type must present")
	s.Equal(valueStateSynced, node.valueState)
}

func (s *nodeSuite) TestSerializeNode_ClearSubDataField() {
	node := s.testComponentTree()

	mutableContext := NewMutableContext(context.Background(), node)
	component, err := node.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)

	testComponent.SubData1 = NewEmptyField[*protoMessageType]()

	sd1Node := node.children["SubData1"]
	s.NotNil(sd1Node)

	err = node.syncSubComponents()
	s.NoError(err)
	s.False(node.needsPointerResolution)
	// SubData1 was never persisted (nil LVT), so no storage delete is needed.
	s.Empty(node.mutation.DeletedNodes)

	sd1Node = node.children["SubData1"]
	s.Nil(sd1Node)
}

func (s *nodeSuite) TestSetRootComponent_SetsArchetypeID() {
	rootNode := NewEmptyTree(s.registry, s.nodeBackend, s.nodePathEncoder, s.logger, s.metricsHandler)
	s.Equal(WorkflowArchetypeID, rootNode.ArchetypeID())
	rootComponent := &TestComponent{
		MSPointer: NewMSPointer(s.nodeBackend),
	}
	s.NoError(rootNode.SetRootComponent(rootComponent))
	s.Equal(testComponentTypeID, rootNode.ArchetypeID())
	s.NotEqual(WorkflowArchetypeID, rootNode.ArchetypeID())
}

func (s *nodeSuite) TestSetRootComponent_SyncsStructureChangedBeforeClose() {
	rootNode, err := s.newTestTree(nil)
	s.NoError(err)
	ctx := NewMutableContext(context.Background(), rootNode)

	rootComponent := &TestComponent{
		SubComponent1: NewComponentField(ctx, &TestSubComponent1{
			SubComponent1Data: &protoMessageType{RunId: "sub-component-1"},
		}),
	}
	s.NoError(rootNode.SetRootComponent(rootComponent))
	// Sub-components created with the root are nodes before the transaction closes.
	s.Contains(rootNode.children, "SubComponent1")

	// Change the root's structure after SetRootComponent through the component held by the caller,
	// as the updateFn of UpdateWithStartExecution does.
	rootComponent.SubComponents = Map[string, *TestSubComponent1]{
		"added": NewComponentField(ctx, &TestSubComponent1{
			SubComponent1Data: &protoMessageType{RunId: "added"},
		}),
	}

	mutations, err := rootNode.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Contains(mutations.UpdatedNodes, "SubComponent1")
	addedNode, ok := rootNode.findNode([]string{"SubComponents", "added"})
	s.Require().True(ok, "sub-component added after SetRootComponent must be a node")
	addedPath, err := s.nodePathEncoder.Encode(addedNode, nil)
	s.NoError(err)
	s.Contains(mutations.UpdatedNodes, addedPath, "sub-component added after SetRootComponent must be persisted")
}

func (s *nodeSuite) TestInitSerializedNode_TypeData() {
	node := newNode(s.nodeBase(), nil, "")
	node.initSerializedNode(fieldTypeData)
	s.NotNil(node.serializedNode.GetMetadata().GetDataAttributes(), "node serializedNode must have attributes created")
	s.Nil(node.serializedNode.GetData(), "node serializedNode must not have data before serialize is called")
}

func (s *nodeSuite) TestSerializeNode_DataAttributes() {
	component := &protoMessageType{
		CreateRequestId: "22",
	}

	node := newNode(s.nodeBase(), nil, "")
	node.initSerializedNode(fieldTypeData)
	node.value = component
	node.valueState = valueStateNeedSerialize

	err := node.serialize()
	s.NoError(err)
	s.NotNil(node.serializedNode.GetData(), "child node serialized value must have data after serialize is called")
	s.Equal(enumspb.ENCODING_TYPE_PROTO3, node.serializedNode.GetData().GetEncodingType())
	s.Equal([]byte{0xa, 0x2, 0x32, 0x32}, node.serializedNode.GetData().GetData())
	s.Equal(valueStateSynced, node.valueState)
}

func (s *nodeSuite) TestCollectionAttributes() {
	runID1 := fmt.Sprintf("workflow_id_%d", 1)
	runID2 := fmt.Sprintf("workflow_id_%d", 2)
	sc1 := &TestSubComponent1{
		SubComponent1Data: &protoMessageType{
			RunId: runID1,
		},
	}
	sc2 := &TestSubComponent1{
		SubComponent1Data: &protoMessageType{
			RunId: runID2,
		},
	}

	type testCase struct {
		name          string
		initComponent func() *TestComponent
		mapField      string
	}
	cases := []testCase{
		{
			name: "of string key",
			initComponent: func() *TestComponent {
				return &TestComponent{
					SubComponents: Map[string, *TestSubComponent1]{
						"SubComponent1": NewComponentField(nil, sc1),
						"SubComponent2": NewComponentField(nil, sc2),
					},
				}
			},
			mapField: "SubComponents",
		},
		{
			name: "of int key",
			initComponent: func() *TestComponent {
				return &TestComponent{
					PendingActivities: Map[int, *TestSubComponent1]{
						1: NewComponentField(nil, sc1),
						2: NewComponentField(nil, sc2),
					},
				}
			},
			mapField: "PendingActivities",
		},
	}

	for _, tc := range cases {

		var persistedNodes map[string]*persistencespb.ChasmNode

		s.Run("Sync and serialize component with map "+tc.name, func() {
			var nilSerializedNodes map[string]*persistencespb.ChasmNode
			rootNode, err := s.newTestTree(nilSerializedNodes)
			s.NoError(err)

			rootComponent := tc.initComponent()
			err = rootNode.SetRootComponent(rootComponent)
			s.NoError(err)

			mutations, err := rootNode.CloseTransaction(context.Background(), true)
			s.NoError(err)
			s.Len(mutations.UpdatedNodes, 4, "root, collection, and 2 collection items must be updated")
			s.Empty(mutations.DeletedNodes)

			switch tc.mapField {
			case "SubComponents":
				s.NotEmpty(rootNode.children[tc.mapField].children["SubComponent1"].serializedNode.GetData().GetData())
				s.NotEmpty(rootNode.children[tc.mapField].children["SubComponent2"].serializedNode.GetData().GetData())
			case "PendingActivities":
				s.NotEmpty(rootNode.children[tc.mapField].children["1"].serializedNode.GetData().GetData())
				s.NotEmpty(rootNode.children[tc.mapField].children["2"].serializedNode.GetData().GetData())
			}

			// Save it use in other subtests.
			persistedNodes = common.CloneProtoMap(mutations.UpdatedNodes)
		})

		s.NotNil(persistedNodes)

		s.Run("Deserialize component with map "+tc.name, func() {
			rootNode, err := s.newTestTree(persistedNodes)
			s.NoError(err)

			err = rootNode.deserialize(reflect.TypeFor[*TestComponent]())
			s.NoError(err)

			rootComponent := rootNode.value.(*TestComponent)

			var sc1Field, sc2Field Field[*TestSubComponent1]
			switch tc.mapField {
			case "SubComponents":
				s.NotNil(rootComponent.SubComponents)
				s.Len(rootComponent.SubComponents, 2)
				sc1Field, sc2Field = rootComponent.SubComponents["SubComponent1"], rootComponent.SubComponents["SubComponent2"]
			case "PendingActivities":
				s.NotNil(rootComponent.PendingActivities)
				s.Len(rootComponent.PendingActivities, 2)
				sc1Field, sc2Field = rootComponent.PendingActivities[1], rootComponent.PendingActivities[2]
			}

			chasmContext := NewMutableContext(context.Background(), rootNode)
			sc1Des := sc1Field.Get(chasmContext)
			s.Equal(sc1.SubComponent1Data.GetRunId(), sc1Des.SubComponent1Data.GetRunId())

			sc2Des := sc2Field.Get(chasmContext)
			s.Equal(sc2.SubComponent1Data.GetRunId(), sc2Des.SubComponent1Data.GetRunId())
		})

		s.Run("Clear map "+tc.name+" by setting it to nil", func() {
			rootNode, err := s.newTestTree(persistedNodes)
			s.NoError(err)

			err = rootNode.deserialize(reflect.TypeFor[*TestComponent]())
			s.NoError(err)

			rootComponent := rootNode.value.(*TestComponent)

			rootNode.valueState = valueStateNeedSyncStructure
			switch tc.mapField {
			case "SubComponents":
				rootComponent.SubComponents = nil
			case "PendingActivities":
				rootComponent.PendingActivities = nil
			}

			mutation, err := rootNode.CloseTransaction(context.Background(), true)
			s.NoError(err)
			s.Empty(mutation.UpdatedNodes, "root component data is unchanged; collection deletion is tracked by DeletedNodes")
			s.Len(mutation.DeletedNodes, 3, "collection and 2 collection items must be deleted")
		})

		s.Run("Delete single map "+tc.name+" item", func() {
			rootNode, err := s.newTestTree(persistedNodes)
			s.NoError(err)

			err = rootNode.deserialize(reflect.TypeFor[*TestComponent]())
			s.NoError(err)

			rootComponent := rootNode.value.(*TestComponent)

			// Delete collection item 1.
			rootNode.valueState = valueStateNeedSyncStructure
			switch tc.mapField {
			case "SubComponents":
				delete(rootComponent.SubComponents, "SubComponent1")
			case "PendingActivities":
				delete(rootComponent.PendingActivities, 1)
			}

			mutation, err := rootNode.CloseTransaction(context.Background(), true)
			s.NoError(err)
			s.Empty(mutation.UpdatedNodes, "root component data is unchanged; collection item deletion is tracked by DeletedNodes")
			s.Len(mutation.DeletedNodes, 1, "collection item 1 must be deleted")
		})

		s.Run("Clear map "+tc.name+" by deleting all items", func() {
			rootNode, err := s.newTestTree(persistedNodes)
			s.NoError(err)

			err = rootNode.deserialize(reflect.TypeFor[*TestComponent]())
			s.NoError(err)

			rootComponent := rootNode.value.(*TestComponent)

			// Delete both collection items.
			rootNode.valueState = valueStateNeedSyncStructure
			switch tc.mapField {
			case "SubComponents":
				delete(rootComponent.SubComponents, "SubComponent1")
				delete(rootComponent.SubComponents, "SubComponent2")
			case "PendingActivities":
				delete(rootComponent.PendingActivities, 1)
				delete(rootComponent.PendingActivities, 2)
			}

			// Now map is empty and must be deleted.
			mutation, err := rootNode.CloseTransaction(context.Background(), true)
			s.NoError(err)
			s.Empty(mutation.UpdatedNodes, "root component data is unchanged; collection deletion is tracked by DeletedNodes")
			s.Len(mutation.DeletedNodes, 3, "collection and 2 items must be deleted")
		})

		s.Run("Nil map "+tc.name+" on first transaction produces no deletions", func() {
			// A map field that was never set (nil) should not produce any DeletedNodes
			// entries when the first transaction is closed — there is nothing in persistence
			// to delete.
			var nilSerializedNodes map[string]*persistencespb.ChasmNode
			rootNode, err := s.newTestTree(nilSerializedNodes)
			s.NoError(err)

			err = rootNode.SetRootComponent(&TestComponent{}) // all map fields are nil
			s.NoError(err)

			mutation, err := rootNode.CloseTransaction(context.Background(), true)
			s.NoError(err)
			s.Empty(mutation.DeletedNodes, "no nodes should be deleted for a map that never existed")
		})

		s.Run("Empty (non-nil) map "+tc.name+" on first transaction produces no deletions", func() {
			// A map field initialized to an empty (non-nil) map should also not produce
			// any DeletedNodes entries — an empty map is equivalent to nil at the
			// persistence layer and there is nothing to delete.
			var nilSerializedNodes map[string]*persistencespb.ChasmNode
			rootNode, err := s.newTestTree(nilSerializedNodes)
			s.NoError(err)

			var rootComponent TestComponent
			switch tc.mapField {
			case "SubComponents":
				rootComponent.SubComponents = Map[string, *TestSubComponent1]{}
			case "PendingActivities":
				rootComponent.PendingActivities = Map[int, *TestSubComponent1]{}
			default:
				s.Failf("unexpected mapField", "unknown mapField %q in test case", tc.mapField)
			}
			err = rootNode.SetRootComponent(&rootComponent)
			s.NoError(err)

			mutation, err := rootNode.CloseTransaction(context.Background(), true)
			s.NoError(err)
			s.Empty(mutation.DeletedNodes, "no nodes should be deleted for a newly-created empty map")
		})
	}
}

func (s *nodeSuite) TestMapDeserializeNilToEmpty() {
	// Verify that a Map field that was never set deserializes to an empty (non-nil)
	// map so callers can range over it without nil checks.
	var nilSerializedNodes map[string]*persistencespb.ChasmNode
	rootNode, err := s.newTestTree(nilSerializedNodes)
	s.NoError(err)

	err = rootNode.SetRootComponent(&TestComponent{})
	s.NoError(err)

	mutations, err := rootNode.CloseTransaction(context.Background(), true)
	s.NoError(err)
	// Only root is updated; no collection nodes because maps were nil/empty.
	s.Len(mutations.UpdatedNodes, 1)
	s.Empty(mutations.DeletedNodes)

	persistedNodes := common.CloneProtoMap(mutations.UpdatedNodes)

	rootNode2, err := s.newTestTree(persistedNodes)
	s.NoError(err)

	err = rootNode2.deserialize(reflect.TypeFor[*TestComponent]())
	s.NoError(err)

	rootComponent := rootNode2.value.(*TestComponent)
	s.NotNil(rootComponent.SubComponents, "SubComponents must be non-nil after deserialization")
	s.Empty(rootComponent.SubComponents)
	s.NotNil(rootComponent.PendingActivities, "PendingActivities must be non-nil after deserialization")
	s.Empty(rootComponent.PendingActivities)
}

func (s *nodeSuite) TestPointerAttributes() {
	var persistedNodes map[string]*persistencespb.ChasmNode

	sc11 := &TestSubComponent11{
		SubComponent11Data: &protoMessageType{
			RunId: fmt.Sprintf("workflow_id_%d", 11),
		},
	}

	sc1 := &TestSubComponent1{
		SubComponent1Data: &protoMessageType{
			RunId: fmt.Sprintf("workflow_id_%d", 1),
		},
		SubComponent11: NewComponentField(nil, sc11),
	}

	ifaceSC1 := &TestSubComponent1{
		SubComponent1Data: &protoMessageType{
			RunId: "workflow_id_iface",
		},
	}

	s.Run("Sync and serialize component with ancestor pointer", func() {
		var nilSerializedNodes map[string]*persistencespb.ChasmNode
		rootNode, err := s.newTestTree(nilSerializedNodes)
		s.NoError(err)

		ctx := NewMutableContext(context.Background(), rootNode)

		rootComponent := &TestComponent{
			MSPointer:                    NewMSPointer(s.nodeBackend),
			SubComponent1:                NewComponentField(nil, sc1),
			SubComponentInterfacePointer: NewComponentField[Component](nil, ifaceSC1),
		}

		// sc11 points to root (grandparent) -- an ancestor pointer.
		sc11.GrandparentPointer = ComponentPointerTo(ctx, rootComponent)

		s.NoError(rootNode.SetRootComponent(rootComponent))

		s.Equal(fieldTypeDeferredPointer, sc11.GrandparentPointer.Internal.ft)

		mutations, err := rootNode.CloseTransaction(context.Background(), true)
		s.NoError(err)
		s.Len(mutations.UpdatedNodes, 5, "root, SubComponent1, SubComponent11, GrandparentPointer, and SubComponentInterfacePointer must be updated")
		s.Empty(mutations.DeletedNodes)

		sc11Node := rootNode.children["SubComponent1"].children["SubComponent11"]
		s.Equal(
			[]string{},
			sc11Node.children["GrandparentPointer"].serializedNode.GetMetadata().GetPointerAttributes().GetNodePath(),
		)

		// Save for use in other subtests.
		persistedNodes = common.CloneProtoMap(mutations.UpdatedNodes)
	})

	s.NotNil(persistedNodes)

	s.Run("Deserialize ancestor pointer component", func() {
		rootNode, err := s.newTestTree(persistedNodes)
		s.NoError(err)

		mutableContext := NewMutableContext(context.Background(), rootNode)
		component, err := rootNode.Component(mutableContext, ComponentRef{})
		s.NoError(err)
		testComponent := component.(*TestComponent)

		s.NotNil(testComponent.MSPointer)

		chasmContext := NewMutableContext(context.Background(), rootNode)
		sc1Des := testComponent.SubComponent1.Get(chasmContext)
		s.NotNil(sc1Des)
		sc11Des := sc1Des.SubComponent11.Get(chasmContext)
		s.NotNil(sc11Des)

		rootViaPointer := sc11Des.GrandparentPointer.Get(chasmContext)
		s.NotNil(rootViaPointer)
		s.Equal(testComponent, rootViaPointer)

		ifacePtr := testComponent.SubComponentInterfacePointer.Get(chasmContext)
		s.NotNil(ifacePtr)

		sc1ptr, ok := ifacePtr.(*TestSubComponent1)
		s.True(ok)
		s.ProtoEqual(sc1ptr.SubComponent1Data, ifaceSC1.SubComponent1Data)
	})

	s.Run("Clear ancestor pointer by setting it to the empty field", func() {
		rootNode, err := s.newTestTree(persistedNodes)
		s.NoError(err)

		mutableContext := NewMutableContext(context.Background(), rootNode)
		component, err := rootNode.Component(mutableContext, ComponentRef{})
		s.NoError(err)
		testComponent := component.(*TestComponent)
		sc1Des := testComponent.SubComponent1.Get(mutableContext)
		sc11Des := sc1Des.SubComponent11.Get(mutableContext)

		sc11Des.GrandparentPointer = NewEmptyField[*TestComponent]()

		mutation, err := rootNode.CloseTransaction(context.Background(), true)
		s.NoError(err)
		s.Empty(mutation.UpdatedNodes)
		s.Len(mutation.DeletedNodes, 1, "GrandparentPointer must be deleted")
	})
}

func (s *nodeSuite) TestParentPointer_InMemory() {
	node := s.testComponentTree()

	s.assertParentPointer(node)

	// Additionally also test parentPtr for components inside a map.

	mutableContext := NewMutableContext(context.Background(), node)
	component, err := node.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)

	mapSubComponent1 := &TestSubComponent1{}
	// Try using the testComponent we get from the ParentPtr for the mutation.
	testComponent.SubComponents = Map[string, *TestSubComponent1]{
		"mapSubComponent1": NewComponentField(mutableContext, mapSubComponent1),
	}

	s.Panics(func() {
		_ = mapSubComponent1.ParentPtr.Get(mutableContext)
	})

	// Sync structure initializes the parent pointer
	err = node.syncSubComponents()
	s.NoError(err)

	testComponentFromPtr := mapSubComponent1.ParentPtr.Get(mutableContext)
	// Asserting they actually point to the same testComponent object.
	s.Same(testComponent, testComponentFromPtr)
}

func (s *nodeSuite) TestParentPointer_FromDB() {
	serializedNodes := testComponentSerializedNodes()

	node, err := s.newTestTree(serializedNodes)
	s.NoError(err)

	s.assertParentPointer(node)
}

func (s *nodeSuite) assertParentPointer(testComponentNode *Node) {
	chasmContext := NewContext(context.Background(), testComponentNode)
	component, err := testComponentNode.Component(chasmContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)

	_, found := testComponent.ParentPtr.TryGet(chasmContext)
	s.False(found)

	subComponent1 := testComponent.SubComponent1.Get(chasmContext)
	testComponentFromPtr := subComponent1.ParentPtr.Get(chasmContext)
	// Asserting they actually point to the same testComponent object.
	s.Same(testComponent, testComponentFromPtr)

	subComponent11 := subComponent1.SubComponent11.Get(chasmContext)
	testSubComponent1FromPtr := subComponent11.ParentPtr.Get(chasmContext)
	// Asserting they actually point to the same testSubComponent1 object.
	s.Same(subComponent1, testSubComponent1FromPtr)
}

func (s *nodeSuite) TestComponentPath() {
	node := s.testComponentTree()

	mutableContext := NewMutableContext(context.Background(), node)
	component, err := node.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)

	mapSubComponent1 := &TestSubComponent1{}
	testComponent.SubComponents = Map[string, *TestSubComponent1]{
		"mapSubComponent1": NewComponentField(mutableContext, mapSubComponent1),
	}
	s.Nil(mutableContext.Path(mapSubComponent1), "a component not yet synced into the tree has no path")
	s.NoError(node.syncSubComponents())

	subComponent1 := testComponent.SubComponent1.Get(mutableContext)
	subComponent11 := subComponent1.SubComponent11.Get(mutableContext)

	s.Equal([]string{}, mutableContext.Path(testComponent), "the root component's path is empty")
	s.Equal([]string{"SubComponent1"}, mutableContext.Path(subComponent1))
	s.Equal([]string{"SubComponent1", "SubComponent11"}, mutableContext.Path(subComponent11))
	// A component inside a CHASM map is addressed by its key in that map.
	s.Equal([]string{"SubComponents", "mapSubComponent1"}, mutableContext.Path(mapSubComponent1))

	s.Nil(mutableContext.Path(&TestComponent{}), "a component that is not in the tree has no path")
}

func (s *nodeSuite) TestExecutionType() {
	testCases := map[string]struct {
		rootArchetypeID uint32
		expectedType    enumspb.ExecutionType
	}{
		// TestComponent is registered with EXECUTION_TYPE_WORKFLOW.
		"registered execution type": {
			rootArchetypeID: testComponentTypeID,
			expectedType:    enumspb.EXECUTION_TYPE_WORKFLOW,
		},
		// TestSubComponent1 is registered without a WithExecutionType option.
		"no registered execution type": {
			rootArchetypeID: testSubComponent1TypeID,
			expectedType:    enumspb.EXECUTION_TYPE_UNSPECIFIED,
		},
	}

	for name, tc := range testCases {
		s.Run(name, func() {
			serializedNodes := testComponentSerializedNodes()
			serializedNodes[""].Metadata.GetComponentAttributes().TypeId = tc.rootArchetypeID
			root, err := s.newTestTree(serializedNodes)
			s.NoError(err)

			s.Equal(tc.expectedType, root.executionType())
			// Every node reports the type of the execution it belongs to, not one per component.
			s.Equal(tc.expectedType, root.children["SubComponent1"].executionType())
			s.Equal(tc.expectedType, NewContext(context.Background(), root).ExecutionInfo().ExecutionType)
		})
	}
}

func (s *nodeSuite) TestSyncSubComponents_DeleteLeafNode() {
	node := s.testComponentTree()

	mutableContext := NewMutableContext(context.Background(), node)
	component, err := node.ComponentByPath(mutableContext, []string{"SubComponent1"})
	s.NoError(err)

	sc1 := component.(*TestSubComponent1)
	sc1.SubComponent11 = NewEmptyField[*TestSubComponent11]()
	s.NotNil(node.children["SubComponent1"].children["SubComponent11"])

	err = node.syncSubComponents()
	s.NoError(err)
	s.False(node.needsPointerResolution)

	// SubComponent11 was never persisted (nil LVT), so no storage delete is needed.
	s.Empty(node.mutation.DeletedNodes)
	s.Nil(node.children["SubComponent1"].children["SubComponent11"])
}

func (s *nodeSuite) TestSyncSubComponents_DeleteMiddleNode() {
	node := s.testComponentTree()

	mutableContext := NewMutableContext(context.Background(), node)
	component, err := node.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)

	// Set subcomponent at middle node to nil.
	testComponent.SubComponent1 = NewEmptyField[*TestSubComponent1]()
	s.NotNil(node.children["SubComponent1"])

	err = node.syncSubComponents()
	s.NoError(err)
	s.False(node.needsPointerResolution)

	// SubComponent1 and its children were never persisted (nil LVT), so no storage deletes are needed.
	s.Empty(node.mutation.DeletedNodes)

	s.Nil(node.children["SubComponent1"])
}

func (s *nodeSuite) TestDeserializeNode_EmptyPersistence() {
	var serializedNodes map[string]*persistencespb.ChasmNode

	node, err := s.newTestTree(serializedNodes)
	s.NoError(err)
	s.Nil(node.value)
	s.NotNil(node.serializedNode)

	err = node.deserialize(reflect.TypeFor[*TestComponent]())
	s.NoError(err)
	s.NotNil(node.value)
	s.IsType(&TestComponent{}, node.value)
	tc := node.value.(*TestComponent)
	s.Equal(valueStateSynced, node.valueState)
	s.Nil(tc.SubComponent1.Internal.node)
	s.Nil(tc.SubComponent1.Internal.value())

	// nil component data should decode into zero value
	s.NotNil(tc.ComponentData)
	s.ProtoEqual(&protoMessageType{}, tc.ComponentData)
}

func (s *nodeSuite) TestDeserializeNode_ComponentAttributes() {
	serializedNodes := testComponentSerializedNodes()

	// Root component will be deserialized as part of the initialization process,
	// for initializing search attributes and memo.
	node, err := s.newTestTree(serializedNodes)
	s.NoError(err)
	s.NotNil(node.serializedNode)
	s.NotNil(node.value)
	s.IsType(&TestComponent{}, node.value)
	tc := node.value.(*TestComponent)
	s.Equal(tc.SubComponent1.Internal.node, node.children["SubComponent1"])
	s.Equal("component-data", tc.ComponentData.CreateRequestId)
	s.Equal(valueStateSynced, node.valueState)

	s.Nil(tc.SubComponent1.Internal.value())
	s.Equal(valueStateNeedDeserialize, tc.SubComponent1.Internal.node.valueState)
	err = tc.SubComponent1.Internal.node.deserialize(reflect.TypeFor[*TestSubComponent1]())
	s.NoError(err)
	s.NotNil(tc.SubComponent1.Internal.node.value)
	s.IsType(&TestSubComponent1{}, tc.SubComponent1.Internal.node.value)
	s.Equal("sub-component1-data", tc.SubComponent1.Internal.node.value.(*TestSubComponent1).SubComponent1Data.CreateRequestId)
	s.Equal(valueStateSynced, tc.SubComponent1.Internal.node.valueState)
}

func (s *nodeSuite) TestDeserializeNode_DataAttributes() {
	serializedNodes := testComponentSerializedNodes()

	// Root component will be deserialized as part of the initialization process,
	// for initializing search attributes and memo.
	node, err := s.newTestTree(serializedNodes)
	s.NoError(err)
	s.NotNil(node.serializedNode)
	s.NotNil(node.value)
	s.Equal(valueStateSynced, node.valueState)

	s.IsType(&TestComponent{}, node.value)
	tc := node.value.(*TestComponent)

	s.Equal(tc.SubData1.Internal.node, node.children["SubData1"])

	s.Nil(tc.SubData1.Internal.value())
	err = tc.SubData1.Internal.node.deserialize(reflect.TypeFor[*protoMessageType]())
	s.NoError(err)
	s.NotNil(tc.SubData1.Internal.node.value)
	s.Equal(valueStateSynced, tc.SubData1.Internal.node.valueState)
	s.IsType(&protoMessageType{}, tc.SubData1.Internal.node.value)
	s.Equal("sub-data1", tc.SubData1.Internal.node.value.(*protoMessageType).CreateRequestId)
}

func (s *nodeSuite) TestFieldInterface() {
	type testComponent struct {
		UnimplementedComponent
		Data          *protoMessageType
		SubComponent1 Field[TestSubComponent]
	}

	serializedNodes := testComponentSerializedNodes()
	node, err := s.newTestTree(serializedNodes)
	s.NoError(err)

	err = node.deserialize(reflect.TypeFor[*testComponent]())
	s.NoError(err)
	s.NotNil(node.value)
	s.IsType(&testComponent{}, node.value)
	tc := node.value.(*testComponent)

	chasmContext := NewMutableContext(context.Background(), node)
	sc1 := tc.SubComponent1.Get(chasmContext)
	s.NotNil(sc1)
	s.Equal("sub-component1-data", sc1.GetData())
}

func (s *nodeSuite) TestGenerateSerializedNodes() {
	s.T().Skip("This test is used to generate serialized nodes for other tests.")

	node := s.testComponentTree()

	err := node.serialize()
	s.NoError(err)
	serializedNodes := map[string]*persistencespb.ChasmNode{}
	serializedNodes[""] = node.serializedNode

	for childName, childNode := range node.children {
		err = childNode.serialize()
		s.NoError(err)
		serializedNodes[childName] = childNode.serializedNode
	}

	for childName, childNode := range node.children["SubComponent1"].children {
		err = childNode.serialize()
		s.NoError(err)
		serializedNodes["SubComponent1/"+childName] = childNode.serializedNode
	}

	generateMapInit(serializedNodes, "serializedNodes")
}

func (s *nodeSuite) TestNodeSnapshot() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
		"child1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 4},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 4},
			},
		},
		"child2": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 3},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 3},
			},
		},
		"child1/grandchild1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 2},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
			},
		},
		"child2/grandchild1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 5},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 5},
			},
		},
	}

	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)
	s.NotNil(root)

	// Test snapshot with nil exclusiveMinVT, which should return all nodes
	snapshot := root.Snapshot(nil)
	s.Equal(persistenceNodes, snapshot.Nodes)

	// Test snapshot with non-nil exclusiveMinVT, which should return only nodes with higher
	// LastUpdateVersionedTransition than the exclusiveMinVT
	expectedNodePaths := []string{"child1", "child2/grandchild1"}
	expectedNodes := make(map[string]*persistencespb.ChasmNode)
	for _, path := range expectedNodePaths {
		expectedNodes[path] = persistenceNodes[path]
	}
	snapshot = root.Snapshot(&persistencespb.VersionedTransition{TransitionCount: 3})
	s.Equal(expectedNodes, snapshot.Nodes)
}

func (s *nodeSuite) TestApplyMutation() {
	mustEncode := func(m proto.Message) *commonpb.DataBlob {
		taskBlob, err := encodeChasmBlob(m)
		s.NoError(err)
		return taskBlob
	}

	now := s.timeSource.Now()
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								// This task is not updated, so it's deserialized version will
								// NOT be cleared below as part of the updateNode process.
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now.Add(time.Second)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 1,
								PhysicalTaskStatus:        physicalTaskStatusNone,
								Data: mustEncode(&commonpb.Payload{
									Data: []byte("root-task-data-1"),
								}),
							},
							{
								// Task will be deleted, so deserialized version of this task should also be deleted from cache.
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now.Add(time.Second)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 2,
								PhysicalTaskStatus:        physicalTaskStatusNone,
								Data: mustEncode(&commonpb.Payload{
									Data: []byte("root-task-data-2"),
								}),
							},
						},
					},
				},
			},
		},
		"SubComponent1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 2},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
			},
		},
		"SubComponent1/SubComponent11": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 3},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 3},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testSubComponent11TypeID,
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								// Node is deleted, so deserialized version of this task should be deleted from cache.
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now.Add(time.Minute)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 3,
								PhysicalTaskStatus:        physicalTaskStatusNone,
								Data: mustEncode(&commonpb.Payload{
									Data: []byte("SubComponent11-task-data"),
								}),
							},
						},
					},
				},
			},
		},
		"SubComponent1/SubComponent11/SubComponent11Data": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 4},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 4},
			},
		},
	}
	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)
	s.Len(root.currentSA, 3)
	s.NotNil(root.currentMemo)
	initialMemo, ok := root.currentMemo.(*protoMessageType)
	s.True(ok)
	s.ProtoEqual(&protoMessageType{}, initialMemo)

	// Manually deserialize some tasks to populate the taskValueCache
	_, err = root.deserializeComponentTask(root.serializedNode.Metadata.GetComponentAttributes().PureTasks[0])
	s.NoError(err)
	_, err = root.deserializeComponentTask(root.serializedNode.Metadata.GetComponentAttributes().PureTasks[1])
	s.NoError(err)
	_, err = root.deserializeComponentTask(root.children["SubComponent1"].children["SubComponent11"].serializedNode.Metadata.GetComponentAttributes().PureTasks[0])
	s.NoError(err)
	s.Len(root.taskValueCache, 3)

	// This decoded value should be reset after applying the mutation
	root.children["SubComponent1"].value = "some-random-decoded-value"

	// Prepare mutation: update root and "SubComponent1" node, delete "SubComponent1/SubComponent11", and add "newchild".

	updatedRoot := &persistencespb.ChasmNode{
		Metadata: &persistencespb.ChasmNodeMetadata{
			InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 30},
			LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 30},
			Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
				ComponentAttributes: &persistencespb.ChasmComponentAttributes{
					TypeId: testComponentTypeID,
					PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
						{
							TypeId:                    testPureTaskTypeID,
							ScheduledTime:             timestamppb.New(now.Add(time.Second)),
							VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
							VersionedTransitionOffset: 1,
							PhysicalTaskStatus:        physicalTaskStatusNone,
							Data: mustEncode(&commonpb.Payload{
								Data: []byte("root-task-data-1"),
							}),
						},
					},
				},
			},
		},
		Data: mustEncode(
			&protoMessageType{
				StartTime: timestamppb.New(now),
			}),
	}
	updatedSC1 := &persistencespb.ChasmNode{
		Metadata: &persistencespb.ChasmNodeMetadata{
			InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 20},
			LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 20},
		},
	}
	newSC2 := &persistencespb.ChasmNode{
		Metadata: &persistencespb.ChasmNodeMetadata{
			InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 100},
			LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 100},
		},
	}
	mutation := NodesMutation{
		UpdatedNodes: map[string]*persistencespb.ChasmNode{
			"":              updatedRoot,
			"SubComponent1": updatedSC1,
			"SubComponent2": newSC2,
		},
		DeletedNodes: map[string]struct{}{
			"SubComponent1/SubComponent11":  {}, // this should remove the entire "SubComponent11" subtree
			"SubComponent1/non-exist-child": {},
		},
	}
	err = root.ApplyMutation(mutation)
	s.NoError(err)

	// Validate root node got updated.
	s.Equal(updatedRoot, root.serializedNode)
	s.NotNil(root.value)
	s.Len(root.currentSA, 3)
	s.Len(root.currentSA, 3)
	s.Contains(root.currentSA, "TemporalDatetime01")
	s.True(root.currentSA["TemporalDatetime01"].(VisibilityValueTime).Equal(VisibilityValueTime(now)))

	// Validate memo content.
	s.NotNil(root.currentMemo)
	decodedMemo, ok := root.currentMemo.(*protoMessageType)
	s.True(ok, "currentMemo should be of type *protoMessageType")
	s.True(decodedMemo.StartTime.AsTime().Equal(now))

	// Validate the "child" node got updated.
	nodeSC1, ok := root.children["SubComponent1"]
	s.True(ok)
	s.Equal(updatedSC1, nodeSC1.serializedNode)
	s.Nil(nodeSC1.value) // value should be reset after mutation

	// Validate the "newchild" node is added.
	nodeSC2, ok := root.children["SubComponent2"]
	s.True(ok)
	s.Equal(newSC2, nodeSC2.serializedNode)

	// Validate the "grandchild" node is deleted.
	s.Empty(nodeSC1.children)

	// Validate that nodeBase.mutation reflects the applied mutation.
	// Only updates on existing nodes are recorded; new nodes are inserted without a mutation record.
	expectedMutation := NodesMutation{
		UpdatedNodes: map[string]*persistencespb.ChasmNode{
			"":              updatedRoot,
			"SubComponent1": updatedSC1,
			"SubComponent2": newSC2,
		},
		DeletedNodes: map[string]struct{}{
			"SubComponent1/SubComponent11":                    {},
			"SubComponent1/SubComponent11/SubComponent11Data": {},
		},
	}
	s.Equal(expectedMutation, root.mutation)

	s.Len(root.taskValueCache, 1)
}

func (s *nodeSuite) TestApplyMutation_InvalidatesHydratedMapAncestors() {
	s.nodeBackend.HandleGetCurrentVersion = func() int64 { return 1 }
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 1 }

	newRootComponent := func(items map[string]string) *TestComponent {
		component := &TestComponent{
			ComponentData: &protoMessageType{
				RunId:     "root",
				StartTime: timestamppb.New(s.timeSource.Now()),
			},
			SubComponents: make(Map[string, *TestSubComponent1], len(items)),
		}
		for key, runID := range items {
			component.SubComponents[key] = NewComponentField(nil, &TestSubComponent1{
				SubComponent1Data: &protoMessageType{RunId: runID},
			})
		}
		return component
	}

	buildSnapshot := func(component *TestComponent) map[string]*persistencespb.ChasmNode {
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return 1 }
		root, err := s.newTestTree(nil)
		s.NoError(err)
		s.NoError(root.SetRootComponent(component))
		mutation, err := root.CloseTransaction(context.Background(), true)
		s.NoError(err)
		s.NotEmpty(mutation.UpdatedNodes)
		return common.CloneProtoMap(mutation.UpdatedNodes)
	}

	mutationFromSource := func(
		persistedNodes map[string]*persistencespb.ChasmNode,
		mutate func(Context, *TestComponent),
	) NodesMutation {
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }
		source, err := s.newTestTree(common.CloneProtoMap(persistedNodes))
		s.NoError(err)
		chasmContext := NewMutableContext(context.Background(), source)
		component, err := source.Component(chasmContext, ComponentRef{})
		s.NoError(err)
		mutate(chasmContext, component.(*TestComponent))
		mutation, err := source.CloseTransaction(context.Background(), true)
		s.NoError(err)
		s.NotContains(mutation.UpdatedNodes, "", "replicated mutation must not include the hydrated parent component")
		return NodesMutation{
			UpdatedNodes: common.CloneProtoMap(mutation.UpdatedNodes),
			DeletedNodes: maps.Clone(mutation.DeletedNodes),
		}
	}

	assertTargetMap := func(
		persistedNodes map[string]*persistencespb.ChasmNode,
		mutation NodesMutation,
		expected map[string]string,
	) {
		s.nodeBackend.HandleChasmSkipPersistenceEnabled = func() bool { return false }
		target, err := NewTreeFromDB(
			common.CloneProtoMap(persistedNodes),
			s.registry,
			s.nodeBackend,
			s.nodePathEncoder,
			s.logger,
			s.metricsHandler,
		)
		s.NoError(err)
		component, err := target.Component(NewContext(context.Background(), target), ComponentRef{})
		s.NoError(err)
		s.Len(component.(*TestComponent).SubComponents, 2, "target parent must be hydrated before replication")

		s.NoError(target.ApplyMutation(mutation))

		component, err = target.Component(NewContext(context.Background(), target), ComponentRef{})
		s.NoError(err)
		rootComponent := component.(*TestComponent)
		s.Len(rootComponent.SubComponents, len(expected))
		for key, runID := range expected {
			field, ok := rootComponent.SubComponents[key]
			s.True(ok, "expected map key %q", key)
			subComponent := field.Get(NewContext(context.Background(), target))
			s.Equal(runID, subComponent.SubComponent1Data.GetRunId())
		}
	}

	initialNodes := buildSnapshot(newRootComponent(map[string]string{
		"one": "run-one",
		"two": "run-two",
	}))

	s.Run("CreateMapItem", func() {
		mutation := mutationFromSource(initialNodes, func(_ Context, component *TestComponent) {
			component.SubComponents["three"] = NewComponentField(nil, &TestSubComponent1{
				SubComponent1Data: &protoMessageType{RunId: "run-three"},
			})
		})

		assertTargetMap(initialNodes, mutation, map[string]string{
			"one":   "run-one",
			"two":   "run-two",
			"three": "run-three",
		})
	})

	s.Run("UpdateMapItem", func() {
		mutation := mutationFromSource(initialNodes, func(ctx Context, component *TestComponent) {
			component.SubComponents["one"].Get(ctx).SubComponent1Data = &protoMessageType{RunId: "run-one-updated"}
		})

		assertTargetMap(initialNodes, mutation, map[string]string{
			"one": "run-one-updated",
			"two": "run-two",
		})
	})

	s.Run("DeleteMapItem", func() {
		mutation := mutationFromSource(initialNodes, func(_ Context, component *TestComponent) {
			delete(component.SubComponents, "one")
		})

		assertTargetMap(initialNodes, mutation, map[string]string{
			"two": "run-two",
		})
	})
}

func (s *nodeSuite) TestApplyMutation_DeleteUpdateSamePath() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
		"SubComponent1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 2},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
			},
		},
	}
	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	// First apply a mutation to delete "SubComponent1" node.
	err = root.ApplyMutation(NodesMutation{
		DeletedNodes: map[string]struct{}{
			"SubComponent1": {},
		},
	})
	s.NoError(err)
	s.Empty(root.mutation.UpdatedNodes)
	s.Len(root.mutation.DeletedNodes, 1)

	// Then apply another mutation to update "SubComponent1" node.
	// This simulates the applyMutation logic in mutable state where the logic
	// first applies a deletion only mutation for recorded chasm node tombstones,
	// and then applies an update only mutation for updated nodes.

	mutation := NodesMutation{
		UpdatedNodes: map[string]*persistencespb.ChasmNode{
			"SubComponent1": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 20},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 20},
				},
			},
		},
	}
	err = root.ApplyMutation(mutation)
	s.NoError(err)
	s.Len(root.mutation.UpdatedNodes, 1)
	s.Empty(root.mutation.DeletedNodes, 1)

}

func (s *nodeSuite) TestApplySnapshot() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
		"SubComponent1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 2},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
			},
		},
		"SubComponent1/SubComponent11": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 3},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 3},
			},
		},
		"SubComponent1/SubComponent11/SubComponent11Data": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 4},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 4},
			},
		},
	}
	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	// Set a decoded value that should be reset after applying the snapshot.
	root.children["SubComponent1"].value = "decoded-value"

	// Prepare an incoming snapshot representing the target state:
	// - The "SubComponent1" node is updated (LastUpdateTransition becomes 20),
	// - the "SubComponent1/SubComponent11" node is removed,
	// - a new node "SubComponent2" is added.

	now := timestamppb.Now()
	updatedRootData, err := encodeChasmBlob(&protoMessageType{StartTime: now})
	s.NoError(err)
	incomingSnapshot := NodesSnapshot{
		Nodes: map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 10},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
						},
					},
				},
				Data: updatedRootData,
			},
			"SubComponent1": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 2},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 20},
				},
			},
			"SubComponent2": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 100},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 100},
				},
			},
		},
	}
	err = root.ApplySnapshot(incomingSnapshot)
	s.NoError(err)

	s.Equal(incomingSnapshot, root.Snapshot(nil))
	s.Nil(root.children["SubComponent1"].value) // value should be reset after snapshot

	// Validate that nodeBase.mutation reflects the applied snapshot.
	expectedMutation := NodesMutation{
		UpdatedNodes: map[string]*persistencespb.ChasmNode{
			"":              incomingSnapshot.Nodes[""],
			"SubComponent1": incomingSnapshot.Nodes["SubComponent1"],
			"SubComponent2": incomingSnapshot.Nodes["SubComponent2"],
		},
		DeletedNodes: map[string]struct{}{
			"SubComponent1/SubComponent11":                    {},
			"SubComponent1/SubComponent11/SubComponent11Data": {},
		},
	}
	s.Equal(expectedMutation, root.mutation)

	// Validate visibility search attributes and memo are updated as well.
	s.Len(root.currentSA, 3)
	s.Contains(root.currentSA, "TemporalDatetime01")
	s.True(root.currentSA["TemporalDatetime01"].(VisibilityValueTime).Equal(VisibilityValueTime(now.AsTime())))
}

func (s *nodeSuite) TestApplySnapshot_EmptySnapshot() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
		"SubComponent1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 2},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
			},
		},
	}
	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	// Apply an empty snapshot to simulate the case where
	// chasm is disabled in source cluster or chasm tree is empty in
	// source cluster.
	err = root.ApplySnapshot(NodesSnapshot{})
	s.NoError(err)

	// Validate that nodeBase.mutation reflects the applied snapshot.
	expectedMutation := NodesMutation{
		UpdatedNodes: map[string]*persistencespb.ChasmNode{},
		DeletedNodes: map[string]struct{}{
			"SubComponent1": {}, // NOTE: root component can't be deleted.
		},
	}
	s.Equal(expectedMutation, root.mutation)
}

func (s *nodeSuite) TestApplyMutation_OutOfOrder() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
	}

	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	// Test the case where child node is applied before parent node.
	err = root.ApplyMutation(NodesMutation{
		UpdatedNodes: map[string]*persistencespb.ChasmNode{
			"SubComponent1/SubComponent11": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 2},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 20},
				},
			},
		},
	})
	s.NoError(err)

	err = root.ApplyMutation(NodesMutation{
		UpdatedNodes: map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
						},
					},
				},
			},
			"SubComponent1": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
				},
			},
		},
	})
	s.NoError(err)

	snapshot := root.Snapshot(nil)
	s.Len(snapshot.Nodes, 3)
	s.Len(root.mutation.UpdatedNodes, 3)
}

func (s *nodeSuite) partitionedSnapshotTestNodes() map[string]*persistencespb.ChasmNode {
	return map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
						SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testSideEffectTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 1,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
							{
								TypeId:                    testSideEffectTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 2,
								PhysicalTaskStatus:        physicalTaskStatusNone,
							},
						},
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(s.timeSource.Now().Add(time.Minute)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 3,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
						},
					},
				},
			},
		},
		// A component node with no tasks carries no cluster-local metadata and must be skipped.
		"SubComponent1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testSubComponent1TypeID,
					},
				},
			},
		},
	}
}

func (s *nodeSuite) TestPartitionedSnapshot() {
	root, err := s.newTestTree(s.partitionedSnapshotTestNodes())
	s.NoError(err)

	clean, localState := root.PartitionedSnapshot(nil)

	// Cluster-local state captures only the component node with tasks, in order.
	s.Len(localState.GetNodes(), 1)
	rootState := localState.GetNodes()[""]
	s.NotNil(rootState)
	s.Equal([]int32{physicalTaskStatusCreated, physicalTaskStatusNone}, rootState.GetSideEffectTaskStatuses())
	s.Equal([]int32{physicalTaskStatusCreated}, rootState.GetPureTaskStatuses())

	// The clean snapshot keeps every node key but zeroes the cluster-local fields.
	s.Len(clean.Nodes, 2)
	cleanAttr := clean.Nodes[""].GetMetadata().GetComponentAttributes()
	for _, t := range cleanAttr.GetSideEffectTasks() {
		s.Equal(physicalTaskStatusNone, t.GetPhysicalTaskStatus())
	}
	for _, t := range cleanAttr.GetPureTasks() {
		s.Equal(physicalTaskStatusNone, t.GetPhysicalTaskStatus())
	}

	// The live tree must be untouched: Snapshot returns the original statuses.
	liveAttr := root.Snapshot(nil).Nodes[""].GetMetadata().GetComponentAttributes()
	s.Equal(physicalTaskStatusCreated, liveAttr.GetSideEffectTasks()[0].GetPhysicalTaskStatus())
	s.Equal(physicalTaskStatusCreated, liveAttr.GetPureTasks()[0].GetPhysicalTaskStatus())
}

func (s *nodeSuite) TestPartitionedSnapshot_MergeRoundTrip() {
	root, err := s.newTestTree(s.partitionedSnapshotTestNodes())
	s.NoError(err)

	clean, localState := root.PartitionedSnapshot(nil)

	// Merging the extracted state back into the clean snapshot restores the statuses with no mismatch.
	s.Zero(clean.MergeClusterLocalState(localState))
	mergedAttr := clean.Nodes[""].GetMetadata().GetComponentAttributes()
	s.Equal(physicalTaskStatusCreated, mergedAttr.GetSideEffectTasks()[0].GetPhysicalTaskStatus())
	s.Equal(physicalTaskStatusNone, mergedAttr.GetSideEffectTasks()[1].GetPhysicalTaskStatus())
	s.Equal(physicalTaskStatusCreated, mergedAttr.GetPureTasks()[0].GetPhysicalTaskStatus())
}

func (s *nodeSuite) TestMergeClusterLocalState_ReportsLengthMismatch() {
	root, err := s.newTestTree(s.partitionedSnapshotTestNodes())
	s.NoError(err)

	clean, localState := root.PartitionedSnapshot(nil)

	// Truncate the root node's side-effect statuses so there are fewer statuses than tasks. The
	// uncovered tasks stay zeroed — the benign, self-healing direction.
	localState.Nodes[""].SideEffectTaskStatuses = localState.Nodes[""].SideEffectTaskStatuses[:1]
	s.Equal(ClusterLocalStateMergeResult{NodesWithUncoveredTasks: 1}, clean.MergeClusterLocalState(localState))
}

func (s *nodeSuite) TestMergeClusterLocalState_ReportsExtraStatuses() {
	root, err := s.newTestTree(s.partitionedSnapshotTestNodes())
	s.NoError(err)

	clean, localState := root.PartitionedSnapshot(nil)

	// Append a surplus side-effect status so there are more statuses than tasks. The extra status
	// has no task to apply to and is dropped — the suspicious (possible-divergence) direction.
	localState.Nodes[""].SideEffectTaskStatuses = append(localState.Nodes[""].SideEffectTaskStatuses, physicalTaskStatusCreated)
	s.Equal(ClusterLocalStateMergeResult{NodesWithExtraStatuses: 1}, clean.MergeClusterLocalState(localState))
}

func (s *nodeSuite) TestMergeClusterLocalState_SkipsMissingNodes() {
	root, err := s.newTestTree(s.partitionedSnapshotTestNodes())
	s.NoError(err)

	clean, localState := root.PartitionedSnapshot(nil)

	// Simulate the component node being deleted from the snapshot before merge.
	delete(clean.Nodes, "")
	s.NotPanics(func() {
		clean.MergeClusterLocalState(localState)
	})
	s.Len(clean.Nodes, 1)
}

// A tree whose nodes carry no tasks has no cluster-local state: PartitionedSnapshot returns a
// state with an empty Nodes map, and merging that empty state back is a no-op.
func (s *nodeSuite) TestPartitionedSnapshot_NoClusterLocalState() {
	root, err := s.newTestTree(map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{TypeId: testComponentTypeID},
				},
			},
		},
	})
	s.NoError(err)

	clean, localState := root.PartitionedSnapshot(nil)
	s.NotNil(localState)
	s.Empty(localState.Nodes)
	s.Len(clean.Nodes, 1)
	s.Zero(clean.MergeClusterLocalState(localState))
}

// TestPartitionedSnapshot_ClusterLocalFieldGuard is a tripwire against silent drift in the set of
// cluster-local CHASM fields. Cluster-local state — currently only
// ChasmComponentAttributes.Task.physical_task_status — must be extracted by PartitionedSnapshot
// before upload/replication and restored by MergeClusterLocalState on read; otherwise it leaks
// across clusters. The partition logic only inspects component_attributes' side_effect_tasks and
// pure_tasks, so a new field on any message below — or a new attribute type in the
// ChasmNodeMetadata oneof — could introduce cluster-local state the logic silently misses.
//
// When this fails: decide whether the added/removed field is cluster-local. If it is, handle it in
// PartitionedSnapshot + MergeClusterLocalState and extend ChasmLocalState. Either way, update
// the expected field set below once the partition logic is confirmed correct.
func TestPartitionedSnapshot_ClusterLocalFieldGuard(t *testing.T) {
	t.Parallel()

	cases := []struct {
		msg  proto.Message
		want []string
	}{
		// The node wrapper itself: a cluster-local field added directly to the node (rather than its
		// metadata) must still trip the guard.
		{&persistencespb.ChasmNode{}, []string{"metadata", "data"}},
		{
			&persistencespb.ChasmNodeMetadata{},
			[]string{
				"initial_versioned_transition",
				"last_update_versioned_transition",
				"component_attributes",
				"data_attributes",
				"collection_attributes",
				"pointer_attributes",
			},
		},
		{
			&persistencespb.ChasmComponentAttributes{},
			[]string{"type_id", "side_effect_tasks", "pure_tasks", "detached", "requests", "user_metadata", "started_by_principal", "closed_by_principal"},
		},
		{
			// The only message carrying a cluster-local field today (physical_task_status).
			&persistencespb.ChasmComponentAttributes_Task{},
			[]string{
				"type_id", "destination", "scheduled_time", "data",
				"versioned_transition", "versioned_transition_offset", "physical_task_status",
			},
		},
		// Reachable via ChasmComponentAttributes.requests.
		{&persistencespb.ChasmComponentAttributes_RequestMetadata{}, []string{"links"}},
		// Attribute types other than component carry no cluster-local state today; pinning their
		// fields ensures a future cluster-local field added to one of them trips this guard too.
		{&persistencespb.ChasmDataAttributes{}, nil},
		{&persistencespb.ChasmCollectionAttributes{}, nil},
		{&persistencespb.ChasmPointerAttributes{}, []string{"node_path"}},
	}

	for _, tc := range cases {
		desc := tc.msg.ProtoReflect().Descriptor()
		fields := desc.Fields()
		got := make([]string, 0, fields.Len())
		for i := 0; i < fields.Len(); i++ {
			got = append(got, string(fields.Get(i).Name()))
		}
		require.ElementsMatchf(t, tc.want, got,
			"%s field set changed; cluster-local partition logic in PartitionedSnapshot/"+
				"MergeClusterLocalState may be stale (see this test's doc comment)", desc.FullName())
	}
}

func (s *nodeSuite) TestRefreshTasks() {
	now := s.timeSource.Now()
	pureTaskScheduledTime := now.Add(time.Second).UTC()
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now.Add(time.Minute)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 1,
								PhysicalTaskStatus:        physicalTaskStatusNone,
							},
						},
					},
				},
			},
		},
		"SubComponent1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testSubComponent1TypeID,
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(pureTaskScheduledTime),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 2,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
						},
					},
				},
			},
		},
		"SubComponent2": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testSubComponent2TypeID,
						SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testSideEffectTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 3,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
						},
					},
				},
			},
		},
	}

	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	err = root.RefreshTasks()
	s.NoError(err)

	s.True(root.IsDirty())
	s.False(root.IsStateDirty())

	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Len(mutation.UpdatedNodes, 2) // TaskStatus for the root node is not reset, so no need to persist it.
	s.Equal(2, s.nodeBackend.NumTasksAdded())
	s.Equal(pureTaskScheduledTime, s.nodeBackend.LastDeletePureTaskCall())
}

func (s *nodeSuite) TestCarryOverTaskStatus() {
	now := s.timeSource.Now()
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
						SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testSideEffectTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 1,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
							{
								TypeId:                    testSideEffectTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 2,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
							{
								TypeId:                    testSideEffectTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 2},
								VersionedTransitionOffset: 1,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
						},
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now.Add(time.Minute)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 2},
								VersionedTransitionOffset: 2,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
							{
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now.Add(2 * time.Minute)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 3,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
							{
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now.Add(3 * time.Minute)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 2},
								VersionedTransitionOffset: 3,
								PhysicalTaskStatus:        physicalTaskStatusNone,
							},
						},
					},
				},
			},
		},
		"data": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 2},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
				Attributes: &persistencespb.ChasmNodeMetadata_DataAttributes{
					DataAttributes: &persistencespb.ChasmDataAttributes{},
				},
			},
		},
	}
	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	mutations := NodesMutation{
		UpdatedNodes: map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 3},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
							SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{
								{
									TypeId:                    testSideEffectTaskTypeID,
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
									VersionedTransitionOffset: 2,
									PhysicalTaskStatus:        physicalTaskStatusCreated,
								},
								{
									TypeId:                    testSideEffectTaskTypeID,
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 3},
									VersionedTransitionOffset: 1,
									PhysicalTaskStatus:        physicalTaskStatusCreated,
								},
							},
							PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
								{
									TypeId:                    testPureTaskTypeID,
									ScheduledTime:             timestamppb.New(now.Add(time.Second)),
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 3},
									VersionedTransitionOffset: 2,
									PhysicalTaskStatus:        physicalTaskStatusCreated,
								},
								{
									TypeId:                    testPureTaskTypeID,
									ScheduledTime:             timestamppb.New(now.Add(2 * time.Minute)),
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
									VersionedTransitionOffset: 3,
									PhysicalTaskStatus:        physicalTaskStatusCreated,
								},
								{
									TypeId:                    testPureTaskTypeID,
									ScheduledTime:             timestamppb.New(now.Add(3 * time.Minute)),
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 2},
									VersionedTransitionOffset: 3,
									PhysicalTaskStatus:        physicalTaskStatusNone,
								},
							},
						},
					},
				},
			},
			"data": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 2},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 3},
					Attributes: &persistencespb.ChasmNodeMetadata_DataAttributes{
						DataAttributes: &persistencespb.ChasmDataAttributes{},
					},
				},
			},
		},
	}

	expectedNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 3},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
						SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testSideEffectTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 2,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
							{
								TypeId:                    testSideEffectTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 3},
								VersionedTransitionOffset: 1,
								PhysicalTaskStatus:        physicalTaskStatusNone,
							},
						},
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now.Add(time.Second)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 3},
								VersionedTransitionOffset: 2,
								PhysicalTaskStatus:        physicalTaskStatusNone,
							},
							{
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now.Add(2 * time.Minute)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 3,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
							{
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now.Add(3 * time.Minute)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 2},
								VersionedTransitionOffset: 3,
								PhysicalTaskStatus:        physicalTaskStatusNone,
							},
						},
					},
				},
			},
		},
		"data": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 2},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 3},
				Attributes: &persistencespb.ChasmNodeMetadata_DataAttributes{
					DataAttributes: &persistencespb.ChasmDataAttributes{},
				},
			},
		},
	}

	err = root.ApplyMutation(mutations)
	s.NoError(err)

	s.Equal(expectedNodes, root.Snapshot(nil).Nodes)
}

func (s *nodeSuite) TestValidateAccess() {
	nodePath := []string{"SubComponent1", "SubComponent11"}

	// Because access checks are performed on ancestor nodes and not the target node,
	// test case properties are applied to the root node.
	testCases := []struct {
		name            string
		valid           bool
		intent          OperationIntent
		componentStatus enumspb.WorkflowExecutionStatus // TestComponent borrows the WorkflowExecutionStatus struct
		executionStatus enumspb.WorkflowExecutionStatus
		executionState  enumsspb.WorkflowExecutionState
		terminated      bool

		setup func(*Node, Context) error
	}{
		{
			name:            "access check applies only to ancestors (terminated)",
			valid:           true,
			intent:          OperationIntentProgress,
			componentStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			executionStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			executionState:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			terminated:      false,
			setup: func(target *Node, ctx Context) error {
				// Set the terminated flag on the target node instead of an ancestor
				target.terminated = true
				return nil
			},
		},
		{
			name:            "access check applies only to ancestors (closed)",
			valid:           true,
			intent:          OperationIntentProgress,
			componentStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			executionStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			executionState:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			terminated:      false,
			setup: func(target *Node, ctx Context) error {
				if err := target.prepareComponentValue(ctx); err != nil {
					return err
				}
				targetComponent, _ := target.value.(*TestSubComponent11)
				targetComponent.SubComponent11Data.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
				return nil
			},
		},
		{
			name:            "read-only always succeeds",
			intent:          OperationIntentObserve,
			componentStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			executionStatus: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			executionState:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			terminated:      true,
			valid:           true,
		},
		{
			name:            "valid write access",
			intent:          OperationIntentProgress,
			componentStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			executionStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			executionState:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			terminated:      false,
			valid:           true,
		},
		{
			name:            "invalid write access (parent closed)",
			intent:          OperationIntentProgress,
			componentStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			executionStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			executionState:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			terminated:      false,
			valid:           false,
		},
		{
			name:            "invalid write access (component terminated)",
			intent:          OperationIntentProgress,
			componentStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			executionStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			executionState:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			terminated:      true, // terminated in current transaction
			valid:           false,
		},
		{
			name:            "invalid write access (component terminated and reload)",
			intent:          OperationIntentProgress,
			componentStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			executionStatus: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			executionState:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			terminated:      false, // terminated in previous transaction and mutable state reloaded
			valid:           false,
		},
		{
			name:            "detached node skips parent validation",
			valid:           true,
			intent:          OperationIntentProgress,
			componentStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			executionStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, // root is closed
			executionState:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			terminated:      false,
			setup: func(target *Node, _ Context) error {
				// Set the parent node (SubComponent1) as detached.
				// When validateParentAccess is called on a detached node, it skips
				// ancestor validation entirely.
				target.parent.serializedNode.GetMetadata().GetComponentAttributes().Detached = true
				return nil
			},
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			root, err := s.newTestTree(testComponentSerializedNodes())
			s.NoError(err)

			ctx := NewContext(
				NewContextWithOperationIntent(context.Background(), tc.intent),
				root,
			)

			// Set fields on root node
			err = root.prepareComponentValue(ctx)
			s.NoError(err)
			root.terminated = tc.terminated
			component, ok := root.value.(*TestComponent)
			if ok {
				component.ComponentData.Status = tc.componentStatus
			}

			// Find target node
			node, ok := root.findNode(nodePath)
			s.True(ok)
			err = node.prepareComponentValue(ctx)
			s.NoError(err)

			if tc.setup != nil {
				s.NoError(tc.setup(node, ctx))
			}

			s.nodeBackend.HandleGetExecutionState = func() *persistencespb.WorkflowExecutionState {
				return &persistencespb.WorkflowExecutionState{
					State:  tc.executionState,
					Status: tc.executionStatus,
				}
			}

			// Validation begins on the target node, checking ancestors only.
			err = node.validateAccess(ctx, false)
			if tc.valid {
				s.NoError(err)
			} else {
				s.Error(err)
				s.ErrorIs(errAccessCheckFailed, err)
			}
		})
	}

}

func (s *nodeSuite) TestGetComponent_DetachedNodeBypassesParentValidation() {
	// Test that a detached node can be accessed even when its parent is closed.
	root, err := s.newTestTree(testComponentSerializedNodes())
	s.NoError(err)

	targetPath := []string{"SubComponent1", "SubComponent11"}
	targetNode, ok := root.findNode(targetPath)
	s.True(ok)

	// Mark the target node as detached.
	targetNode.serializedNode.GetMetadata().GetComponentAttributes().Detached = true

	// Close the root node (set lifecycle to COMPLETED).
	ctx := NewMutableContext(
		NewContextWithOperationIntent(context.Background(), OperationIntentProgress),
		root,
	)
	err = root.prepareComponentValue(ctx)
	s.NoError(err)
	rootComponent, ok := root.value.(*TestComponent)
	s.True(ok)
	rootComponent.ComponentData.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED

	// GetComponent on the detached node should succeed despite root being closed.
	ref := ComponentRef{
		componentPath: targetPath,
	}
	component, err := root.Component(ctx, ref)
	s.NoError(err)
	s.NotNil(component)
}

func (s *nodeSuite) TestGetComponent_ClosedTargetSucceeds() {
	// Test that a closed target component can still be accessed via Component()
	// because we only check ancestor lifecycle, not the target's lifecycle.
	root, err := s.newTestTree(testComponentSerializedNodes())
	s.NoError(err)

	targetPath := []string{"SubComponent1", "SubComponent11"}
	targetNode, ok := root.findNode(targetPath)
	s.True(ok)

	ctx := NewMutableContext(
		NewContextWithOperationIntent(context.Background(), OperationIntentProgress),
		root,
	)

	// Close the target node's lifecycle (set to COMPLETED).
	err = targetNode.prepareComponentValue(ctx)
	s.NoError(err)
	targetComponent, ok := targetNode.value.(*TestSubComponent11)
	s.True(ok)
	targetComponent.SubComponent11Data.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	s.True(targetComponent.LifecycleState(ctx).IsClosed())

	// GetComponent on the closed target should succeed because we only check ancestors.
	ref := ComponentRef{
		componentPath: targetPath,
	}
	component, err := root.Component(ctx, ref)
	s.NoError(err)
	s.NotNil(component)
}

func (s *nodeSuite) TestComponentByPath_PlaceholderReturnsNotFound() {
	root, err := s.newTestTree(nil)
	s.Require().NoError(err)
	child := &persistencespb.ChasmNode{Metadata: &persistencespb.ChasmNodeMetadata{
		Attributes: &persistencespb.ChasmNodeMetadata_DataAttributes{DataAttributes: &persistencespb.ChasmDataAttributes{}},
	}}
	s.Require().NoError(root.applyUpdates(map[string]*persistencespb.ChasmNode{"parent/child": child}, false))

	component, err := root.ComponentByPath(NewContext(context.Background(), root), []string{"parent"})
	s.ErrorIs(err, errComponentNotFound)
	s.Nil(component)
}

func (s *nodeSuite) TestGetComponent() {
	errValidation := errors.New("some random validation error")

	expectedTestComponent := &TestComponent{}
	setTestComponentFields(expectedTestComponent, s.nodeBackend)
	assertTestComponent := func(component Component) {
		testComponent, ok := component.(*TestComponent)
		s.True(ok)
		protoassert.ProtoEqual(s.T(), expectedTestComponent.ComponentData, testComponent.ComponentData)

		// TODO: Can we assert other fields?
		// Right now the chasm Field generated by setTestComponentFields() doesn't have a backing node.
	}

	testCases := []struct {
		name            string
		chasmContextFn  func(root *Node) Context
		ref             ComponentRef
		expectedErr     error
		nodeDirty       bool
		assertComponent func(Component)
	}{
		{
			name: "path not found",
			chasmContextFn: func(root *Node) Context {
				return NewContext(context.Background(), root)
			},
			ref: ComponentRef{
				componentPath: []string{"unknownComponent"},
			},
			expectedErr: errComponentNotFound,
		},
		{
			name: "initialVT mismatch",
			chasmContextFn: func(root *Node) Context {
				return NewMutableContext(context.Background(), root)
			},
			ref: ComponentRef{
				componentPath: []string{"SubComponent1", "SubComponent11"},
				// should be (1, 1) but we set it to (2, 2)
				componentInitialVT: &persistencespb.VersionedTransition{
					NamespaceFailoverVersion: 2,
					TransitionCount:          2,
				},
			},
			expectedErr: errComponentNotFound,
		},
		{
			name: "validation failure",
			chasmContextFn: func(root *Node) Context {
				return NewMutableContext(context.Background(), root)
			},
			ref: ComponentRef{
				componentPath: []string{"SubComponent1"},
				componentInitialVT: &persistencespb.VersionedTransition{
					NamespaceFailoverVersion: 1,
					TransitionCount:          1,
				},
				validationFn: func(_ NodeBackend, _ Context, _ Component, _ *Registry) error {
					return errValidation
				},
			},
			expectedErr: errValidation,
		},
		{
			name: "success readonly access",
			chasmContextFn: func(root *Node) Context {
				return NewContext(context.Background(), root)
			},
			ref: ComponentRef{
				componentPath: []string{}, // root
				componentInitialVT: &persistencespb.VersionedTransition{
					NamespaceFailoverVersion: 1,
					TransitionCount:          1,
				},
				validationFn: func(_ NodeBackend, _ Context, _ Component, _ *Registry) error {
					return nil
				},
			},
			expectedErr:     nil,
			assertComponent: assertTestComponent,
		},
		{
			name: "success mutable access",
			chasmContextFn: func(root *Node) Context {
				return NewMutableContext(context.Background(), root)
			},
			ref: ComponentRef{
				componentPath: []string{}, // root
			},
			expectedErr:     nil,
			nodeDirty:       true,
			assertComponent: assertTestComponent,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			root, err := s.newTestTree(testComponentSerializedNodes())
			s.NoError(err)

			component, err := root.Component(tc.chasmContextFn(root), tc.ref)
			s.Equal(tc.expectedErr, err)

			node, ok := root.findNode(tc.ref.componentPath)
			if tc.expectedErr == nil {
				s.True(ok)
				tc.assertComponent(component)
			}

			if ok {
				if tc.nodeDirty {
					s.Greater(node.valueState, valueStateSynced)
				} else {
					s.LessOrEqual(node.valueState, valueStateSynced)
				}
			}
		})
	}
}

func (s *nodeSuite) TestRef() {
	workflowKey := definition.NewWorkflowKey(
		primitives.NewUUID().String(),
		primitives.NewUUID().String(),
		primitives.NewUUID().String(),
	)
	executionKey := ExecutionKey{
		NamespaceID: workflowKey.NamespaceID,
		BusinessID:  workflowKey.WorkflowID,
		RunID:       workflowKey.RunID,
	}
	currentVT := &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: 2,
		TransitionCount:          2,
	}
	s.nodeBackend = &MockNodeBackend{
		HandleCurrentVersionedTransition: func() *persistencespb.VersionedTransition {
			return currentVT
		},
		HandleGetWorkflowKey: func() definition.WorkflowKey {
			return workflowKey
		},
	}

	root, err := s.newTestTree(testComponentSerializedNodes())
	s.NoError(err)

	chasmContext := NewContext(context.Background(), root)
	rootComponent, err := root.Component(chasmContext, NewComponentRef[*TestComponent](executionKey))
	s.NoError(err)
	testComponent, ok := rootComponent.(*TestComponent)
	s.True(ok)

	rc, ok := s.registry.ComponentFor(testComponent)
	s.True(ok)
	archetypeID := rc.componentID

	subComponent1 := testComponent.SubComponent1.Get(chasmContext)
	subComponent11 := subComponent1.SubComponent11.Get(chasmContext)

	testCases := []struct {
		name             string
		component        Component
		expectErr        bool
		expectedPath     []string
		expectedInitalVT *persistencespb.VersionedTransition
	}{
		{
			name:             "root",
			component:        testComponent,
			expectErr:        false,
			expectedPath:     nil, // same as []string{}
			expectedInitalVT: nil,
		},
		{
			name:         "subComponent1",
			component:    subComponent1,
			expectErr:    false,
			expectedPath: []string{"SubComponent1"},
			expectedInitalVT: &persistencespb.VersionedTransition{
				NamespaceFailoverVersion: 1,
				TransitionCount:          1,
			},
		},
		{
			name:         "subComponent11",
			component:    subComponent11,
			expectErr:    false,
			expectedPath: []string{"SubComponent1", "SubComponent11"},
			expectedInitalVT: &persistencespb.VersionedTransition{
				NamespaceFailoverVersion: 1,
				TransitionCount:          1,
			},
		},
		{
			name:      "unknown",
			component: &TestComponent{}, // a new instance of TestComponent
			expectErr: true,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {

			encodedRef, err := root.Ref(tc.component)
			if tc.expectErr {
				s.Error(err)
				return
			}

			s.NoError(err)
			expectedRef := ComponentRef{
				ExecutionKey:  executionKey,
				archetypeID:   archetypeID,
				componentPath: tc.expectedPath,

				// Proto fields are validated separately with ProtoEqual.
				// executionLastUpdateVT: currentVT,
				// componentInitialVT: tc.expectedInitalVT,
			}

			actualRef, err := DeserializeComponentRef(encodedRef)
			s.NoError(err)
			s.ProtoEqual(currentVT, actualRef.executionLastUpdateVT)
			s.ProtoEqual(tc.expectedInitalVT, actualRef.componentInitialVT)

			actualRef.executionLastUpdateVT = nil
			actualRef.componentInitialVT = nil
			s.Equal(expectedRef, actualRef)
		})
	}
}

func (s *nodeSuite) TestRef_RootComponentIgnoresInitialVT() {
	workflowKey := definition.NewWorkflowKey(
		primitives.NewUUID().String(),
		primitives.NewUUID().String(),
		primitives.NewUUID().String(),
	)
	currentVT := &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: 101,
		TransitionCount:          5,
	}
	s.nodeBackend = &MockNodeBackend{
		HandleCurrentVersionedTransition: func() *persistencespb.VersionedTransition {
			return currentVT
		},
		HandleGetWorkflowKey: func() definition.WorkflowKey {
			return workflowKey
		},
		HandleGetExecutionInfo: func() *persistencespb.WorkflowExecutionInfo {
			return &persistencespb.WorkflowExecutionInfo{
				TransitionHistory: []*persistencespb.VersionedTransition{currentVT},
			}
		},
	}

	serializedNodes := testComponentSerializedNodes()
	// Mimic a root synthesized while loading an execution with no CHASM nodes, before the
	// backend's current version was known.
	malformedInitialVT := &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: 0,
		TransitionCount:          6,
	}
	serializedNodes[""].Metadata.InitialVersionedTransition = malformedInitialVT
	root, err := s.newTestTree(serializedNodes)
	s.NoError(err)

	chasmContext := NewContext(context.Background(), root)
	rootComponent, err := root.ComponentByPath(chasmContext, nil)
	s.NoError(err)

	encodedRef, err := root.Ref(rootComponent)
	s.NoError(err)
	ref, err := DeserializeComponentRef(encodedRef)
	s.NoError(err)
	s.Nil(ref.componentInitialVT)

	adjustedRef, err := ref.forConsistencyLevel(RefConsistencyLevelComponentCreation)
	s.NoError(err)
	s.Nil(adjustedRef.executionLastUpdateVT)
	s.NoError(root.IsStale(adjustedRef))

	component, err := root.Component(chasmContext, adjustedRef)
	s.NoError(err)
	s.Equal(rootComponent, component)

	// The root is not matched on InitialVersionedTransition, even when the ref's value differs from
	// the persisted one.
	refWithMismatchedVT := ref
	refWithMismatchedVT.componentInitialVT = currentVT
	component, err = root.Component(chasmContext, refWithMismatchedVT)
	s.NoError(err)
	s.Equal(rootComponent, component)

	// Without ignoring it, the malformed value would fail the staleness check, since no transition in
	// the execution's history has failover version 0.
	s.ErrorIs(
		root.IsStale(ComponentRef{executionLastUpdateVT: malformedInitialVT}),
		consts.ErrStaleReference,
	)
}

func (s *nodeSuite) TestCloseTransaction_StampsRootInitialVTOnFirstPersist() {
	// Mimic loading an execution with no CHASM nodes before the backend's current version is known.
	currentVersion := int64(0)
	s.nodeBackend.HandleGetCurrentVersion = func() int64 { return currentVersion }
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 6 }

	root, err := s.newTestTree(nil)
	s.NoError(err)
	s.ProtoEqual(
		&persistencespb.VersionedTransition{NamespaceFailoverVersion: 0, TransitionCount: 6},
		root.serializedNode.GetMetadata().GetInitialVersionedTransition(),
	)

	currentVersion = 101
	s.NoError(root.SetRootComponent(&TestComponent{
		ComponentData: &protoMessageType{CreateRequestId: primitives.NewUUID().String()},
	}))
	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	expectedVT := &persistencespb.VersionedTransition{NamespaceFailoverVersion: 101, TransitionCount: 6}
	rootNode, ok := mutation.UpdatedNodes[""]
	s.True(ok)
	s.ProtoEqual(expectedVT, rootNode.GetMetadata().GetInitialVersionedTransition())
	s.ProtoEqual(expectedVT, rootNode.GetMetadata().GetLastUpdateVersionedTransition())
}

func (s *nodeSuite) TestCloseTransaction_KeepsPersistedRootInitialVT() {
	// Validate we don't existing data with the root saved
	s.nodeBackend.HandleGetCurrentVersion = func() int64 { return 101 }
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 6 }

	persistedInitialVT := &persistencespb.VersionedTransition{NamespaceFailoverVersion: 0, TransitionCount: 1}
	serializedNodes := testComponentSerializedNodes()
	serializedNodes[""].Metadata.InitialVersionedTransition = common.CloneProto(persistedInitialVT)
	root, err := s.newTestTree(serializedNodes)
	s.NoError(err)

	chasmContext := NewMutableContext(context.Background(), root)
	component, err := root.ComponentByPath(chasmContext, nil)
	s.NoError(err)
	component.(*TestComponent).ComponentData = &protoMessageType{CreateRequestId: primitives.NewUUID().String()}
	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	rootNode, ok := mutation.UpdatedNodes[""]
	s.True(ok)
	s.ProtoEqual(persistedInitialVT, rootNode.GetMetadata().GetInitialVersionedTransition())
	s.ProtoEqual(
		&persistencespb.VersionedTransition{NamespaceFailoverVersion: 101, TransitionCount: 6},
		rootNode.GetMetadata().GetLastUpdateVersionedTransition(),
	)
}

func (s *nodeSuite) TestSerializeDeserializeTask() {
	payload := &commonpb.Payload{
		Data: []byte("some-random-data"),
	}
	expectedBlob, err := encodeChasmBlob(payload)
	s.NoError(err)

	testCases := []struct {
		name         string
		task         any
		expectedData []byte
		equalFn      func(t1, t2 any)
	}{
		{
			name: "ProtoTask",
			task: &TestSideEffectTask{
				Data: []byte("some-random-data"),
			},
			expectedData: expectedBlob.GetData(),
			equalFn: func(t1, t2 any) {
				protorequire.ProtoEqual(s.T(), t1.(*TestSideEffectTask), t2.(*TestSideEffectTask))
			},
		},
		{
			name:         "EmptyTask",
			task:         TestOutboundSideEffectTask{},
			expectedData: nil,
			equalFn: func(t1, t2 any) {
				s.IsType(TestOutboundSideEffectTask{}, t1)
				s.IsType(TestOutboundSideEffectTask{}, t2)
				s.Equal(t1, t2)
			},
		},
		{
			name: "StructWithProtoField",
			task: &TestPureTask{
				Data: payload.Data,
			},
			expectedData: expectedBlob.GetData(),
			equalFn: func(t1, t2 any) {
				protorequire.ProtoEqual(s.T(), t1.(*TestPureTask), t2.(*TestPureTask))
			},
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			rt, ok := s.registry.taskFor(tc.task)
			s.True(ok)

			blob, err := serializeTask(rt, reflect.ValueOf(tc.task))
			s.NoError(err)

			s.NotNil(blob)
			s.Equal(enumspb.ENCODING_TYPE_PROTO3, blob.GetEncodingType())
			s.Equal(tc.expectedData, blob.GetData())

			deserializedTaskValue, err := deserializeTask(rt, blob)
			s.NoError(err)
			tc.equalFn(tc.task, deserializedTaskValue.Interface())
		})
	}
}

func (s *nodeSuite) TestCloseTransaction_Success() {
	node := s.testComponentTree()
	chasmCtx := NewMutableContext(context.Background(), node)
	tc, err := node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	tc.(*TestComponent).SubData1 = NewEmptyField[*protoMessageType]()
	tc.(*TestComponent).ComponentData = &protoMessageType{CreateRequestId: primitives.NewUUID().String()}

	mutations, err := node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Len(mutations.UpdatedNodes, 4)
	s.Contains(mutations.UpdatedNodes, "", "root component must be in UpdatedNodes")
	s.Contains(mutations.UpdatedNodes, "SubComponent1", "SubComponent1 component must be in UpdatedNodes")
	s.Contains(mutations.UpdatedNodes, "SubComponent1/SubComponent11", "SubComponent1/SubComponent11 component must be in UpdatedNodes")
	s.Contains(mutations.UpdatedNodes, "SubComponent1/SubData11", "SubComponent1/SubData11 component must be in UpdatedNodes")
	// SubData1 was never persisted (nil LVT), so no storage delete is needed.
	s.Empty(mutations.DeletedNodes)

	sc1 := tc.(*TestComponent).SubComponent1.Get(chasmCtx)
	s.NotNil(sc1)

	mutations, err = node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Empty(mutations.UpdatedNodes)
	s.Empty(mutations.DeletedNodes)
}

func (s *nodeSuite) TestPrepareAndFinishCloseTransaction() {
	baseTime := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name          string
		pure          bool
		expectedTasks int
	}{
		{name: "PureTimers", pure: true, expectedTasks: 1},
		{name: "SideEffectTimers", expectedTasks: 2},
	} {
		s.Run(tc.name, func() {
			s.timeSource.Update(baseTime)
			s.nodeBackend = &MockNodeBackend{HandleNow: s.timeSource.Now}
			root, err := s.newTestTree(nil)
			s.NoError(err)
			component := &TestComponent{ComponentData: &protoMessageType{}}
			s.NoError(root.SetRootComponent(component))
			ctx := NewMutableContext(s.T().Context(), root)
			for _, offset := range []time.Duration{time.Hour, 3 * time.Hour} {
				attrs := TaskAttributes{ScheduledTime: baseTime.Add(offset)}
				if tc.pure {
					ctx.AddTask(component, attrs, &TestPureTask{})
				} else {
					ctx.AddTask(component, attrs, &commonpb.Payload{})
				}
			}
			if tc.pure {
				s.testLibrary.mockPureTaskHandler.EXPECT().
					Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(2)
			} else {
				s.testLibrary.mockSideEffectTaskHandler.EXPECT().
					Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(2)
			}

			s.NoError(root.PrepareCloseTransaction(s.T().Context(), true))
			s.Zero(s.nodeBackend.NumTasksAdded(), "preparation must not generate physical tasks")
			s.NotEmpty(root.mutation.UpdatedNodes)
			s.NotEmpty(root.newTasks, "transaction state must remain available until finishing")
			s.True(root.subtreeIsDirty)
			transition := root.FindTimeSkippingTarget(NewContext(s.T().Context(), root))
			s.Require().NotNil(transition)
			s.Equal(baseTime.Add(time.Hour), transition.GetTargetTime(), "pending timers must be visible after preparation")

			mutation, err := root.FinishCloseTransaction(s.T().Context(), true)
			s.NoError(err)
			s.Contains(mutation.UpdatedNodes, "")
			s.Equal(tc.expectedTasks, s.nodeBackend.NumTasksAdded())
			s.Nil(root.preparedCloseTransaction)
			s.Empty(root.mutation.UpdatedNodes)
			s.Empty(root.newTasks)
			s.False(root.subtreeIsDirty)
		})
	}
}

func (s *nodeSuite) TestPrepareCloseTransactionFailure() {
	cancelled := 0
	s.nodeBackend.HandleCancelChasmMemoryTimers = func() { cancelled++ }
	root, err := s.newTestTree(nil)
	s.NoError(err)
	component := &TestComponent{ComponentData: &protoMessageType{}}
	s.NoError(root.SetRootComponent(component))
	ctx := NewMutableContext(s.T().Context(), root)
	ctx.AddTask(component, TaskAttributes{ScheduledTime: ctx.Now(component).Add(time.Hour)}, &TestPureTask{})
	expectedErr := errors.New("task validation failed")
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(false, expectedErr)

	s.ErrorIs(root.PrepareCloseTransaction(s.T().Context(), true), expectedErr)
	s.Nil(root.preparedCloseTransaction)
	s.Zero(s.nodeBackend.NumTasksAdded())
	s.Equal(1, cancelled)
	s.Empty(root.newTasks)
	s.Empty(root.mutation.UpdatedNodes)
}

func (s *nodeSuite) TestFinishCloseTransactionFailure() {
	cancelled := 0
	s.nodeBackend.HandleCancelChasmMemoryTimers = func() { cancelled++ }
	root := s.testComponentTree()
	s.nodeBackend.HandleIsTimeSkippingFeatureEnabled = func(ArchetypeID) bool { return true }
	s.nodeBackend.HandleGetExecutionInfo = func() *persistencespb.WorkflowExecutionInfo {
		return &persistencespb.WorkflowExecutionInfo{TimeSkippingInfo: &persistencespb.TimeSkippingInfo{
			Config: &commonpb.TimeSkippingConfig{Enabled: true},
		}}
	}
	s.NoError(root.PrepareCloseTransaction(s.T().Context(), true))
	s.Zero(cancelled, "successful preparation must retain in-memory timers until finishing")
	s.logger.(*testlogger.TestLogger).Expect(testlogger.Error, "does not implement TimeSkippingRuntimeGate")

	mutation, err := root.FinishCloseTransaction(s.T().Context(), true)
	s.ErrorContains(err, "time skipping is not implemented")
	s.Equal(NodesMutation{}, mutation)
	s.Equal(1, cancelled)
	s.Nil(root.preparedCloseTransaction)
	s.Empty(root.mutation.UpdatedNodes)
}

func (s *nodeSuite) TestCloseTransactionPhaseOrdering() {
	root, err := s.newTestTree(nil)
	s.NoError(err)
	logger := s.logger.(*testlogger.TestLogger)
	logger.Expect(testlogger.Error, "CHASM close transaction is not prepared")
	_, err = root.FinishCloseTransaction(s.T().Context(), true)
	s.ErrorContains(err, "not prepared")

	s.NoError(root.PrepareCloseTransaction(s.T().Context(), true))
	logger.Expect(testlogger.Error, "CHASM close transaction is already prepared")
	s.ErrorContains(root.PrepareCloseTransaction(s.T().Context(), true), "already prepared")
	s.Nil(root.preparedCloseTransaction)
}

func (s *nodeSuite) TestPassiveCloseTransactionRejectsSpeculativeTransition() {
	for _, phase := range []string{"Close", "Prepare"} {
		s.Run(phase, func() {
			root, _ := s.cleanTestComponentTree()
			ctx := NewMutableContext(s.T().Context(), root)
			component, err := root.Component(ctx, ComponentRef{})
			s.NoError(err)
			component.(*TestComponent).ComponentData = &protoMessageType{CreateRequestId: "speculative"}
			s.NoError(root.ApplySpeculativeTransition(s.T().Context()))
			ctx.AddTask(component, TaskAttributes{}, &TestPureTask{})
			cancelled := 0
			s.nodeBackend.HandleCancelChasmMemoryTimers = func() { cancelled++ }

			switch phase {
			case "Close":
				_, err = root.CloseTransaction(s.T().Context(), false)
			case "Prepare":
				err = root.PrepareCloseTransaction(s.T().Context(), false)
			default:
				s.FailNow("unknown close transaction phase")
			}
			s.ErrorContains(err, "passive transaction cannot persist a pending speculative CHASM transition")
			s.ErrorAs(err, new(*serviceerror.Unavailable))
			s.True(root.speculativeTransitionPending)
			s.Zero(cancelled)
			s.NotEmpty(root.immediatePureTasks)
		})
	}
}

func (s *nodeSuite) TestCloseTransaction_EmptyNode() {
	var nilSerializedNodes map[string]*persistencespb.ChasmNode
	// Create an empty tree.
	node, err := s.newTestTree(nilSerializedNodes)
	s.NoError(err)
	s.Nil(node.value)

	mutations, err := node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Empty(mutations.UpdatedNodes, "there should be no updated nodes because tree was initialized with empty serialized nodes")
	s.Empty(mutations.DeletedNodes, "there should be no deleted nodes because tree was initialized with empty serialized nodes")
}

func (s *nodeSuite) TestCloseTransaction_LifecycleChange() {
	node := s.testComponentTree()

	chasmCtx := NewMutableContext(context.Background(), node)
	_, err := node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	_, err = node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, s.nodeBackend.LastUpdateWorkflowState())
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.nodeBackend.LastUpdateWorkflowStatus())

	// Test force terminate case
	_, err = node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	node.terminated = true
	_, err = node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, s.nodeBackend.LastUpdateWorkflowState())
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.nodeBackend.LastUpdateWorkflowStatus())

	node.terminated = false
	tc, err := node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	tc.(*TestComponent).Complete(chasmCtx)
	_, err = node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, s.nodeBackend.LastUpdateWorkflowState())
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, s.nodeBackend.LastUpdateWorkflowStatus())

	tc, err = node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	tc.(*TestComponent).Fail(chasmCtx)
	_, err = node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, s.nodeBackend.LastUpdateWorkflowState())
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, s.nodeBackend.LastUpdateWorkflowStatus())
}

func (s *nodeSuite) TestCloseTransaction_ForceUpdateVisibility_RootLifecycleChanged() {
	node := s.testComponentTree()

	chasmCtx := NewMutableContext(context.Background(), node)
	testComponent, err := node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)

	nextTransitionCount := int64(1)
	s.nodeBackend.HandleGetCurrentVersion = func() int64 { return 1 }
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTransitionCount }
	s.nodeBackend.HandleUpdateWorkflowStateStatus = func(state enumsspb.WorkflowExecutionState, status enumspb.WorkflowExecutionStatus) (bool, error) {
		return true, nil
	}

	// Init visiblity component
	testComponent.(*TestComponent).Visibility = NewComponentField(chasmCtx, NewVisibility(chasmCtx))
	mutation, err := node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	pVisibilityNode, ok := mutation.UpdatedNodes["Visibility"]
	s.True(ok)
	s.Len(pVisibilityNode.GetMetadata().GetComponentAttributes().SideEffectTasks, 1)
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, s.nodeBackend.UpdateCalls[0].State)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.nodeBackend.UpdateCalls[0].Status)

	// Change ComponentData which is used as Memo. Even though lifecycle didn't change,
	// visibility should be updated because memo changed.
	nextTransitionCount = 2
	testComponent, err = node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	testComponent.(*TestComponent).ComponentData = &protoMessageType{
		CreateRequestId: "some-updated-component-data",
	}
	s.nodeBackend.HandleUpdateWorkflowStateStatus = func(state enumsspb.WorkflowExecutionState, status enumspb.WorkflowExecutionStatus) (bool, error) {
		return false, nil
	}
	mutation, err = node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	pVisibilityNode, ok = mutation.UpdatedNodes["Visibility"]
	s.True(ok, "visibility should be updated when memo changes")
	s.Len(pVisibilityNode.GetMetadata().GetComponentAttributes().SideEffectTasks, 1)

	// Close the run, visibility should be force updated
	// even if not explicitly updated.
	nextTransitionCount = 3
	testComponent, err = node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	testComponent.(*TestComponent).Complete(chasmCtx)
	s.nodeBackend.HandleUpdateWorkflowStateStatus = func(state enumsspb.WorkflowExecutionState, status enumspb.WorkflowExecutionStatus) (bool, error) {
		return true, nil
	}
	mutation, err = node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	pVisibilityNode, ok = mutation.UpdatedNodes["Visibility"]
	s.True(ok)
	s.Len(pVisibilityNode.GetMetadata().GetComponentAttributes().SideEffectTasks, 1)
}

func (s *nodeSuite) TestCloseTransaction_ForceUpdateVisibility_RootSAMemoChanged() {
	node := s.testComponentTree()
	chasmCtx := NewMutableContext(context.Background(), node)
	testComponent, err := node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)

	nextTransitionCount := int64(1)
	s.nodeBackend.HandleNextTransitionCount = func() int64 {
		return nextTransitionCount
	}

	// Init visiblity component
	testComponent.(*TestComponent).Visibility = NewComponentField(chasmCtx, NewVisibility(chasmCtx))
	s.nodeBackend.HandleUpdateWorkflowStateStatus = func(state enumsspb.WorkflowExecutionState, status enumspb.WorkflowExecutionStatus) (bool, error) {
		return true, nil
	}
	mutation, err := node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	pVisibilityNode, ok := mutation.UpdatedNodes["Visibility"]
	s.True(ok)
	s.Len(pVisibilityNode.GetMetadata().GetComponentAttributes().SideEffectTasks, 1)

	// Update root component state, which results in a change to the search attributes and memo.
	// CHASM framework should automatically detect the change and generate a visibility task.
	nextTransitionCount = 2
	testComponent, err = node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	testComponent.(*TestComponent).ComponentData = &protoMessageType{
		StartTime: timestamppb.Now(),
	}
	s.nodeBackend.HandleUpdateWorkflowStateStatus = func(state enumsspb.WorkflowExecutionState, status enumspb.WorkflowExecutionStatus) (bool, error) {
		return false, nil
	}
	mutation, err = node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	pVisibilityNode, ok = mutation.UpdatedNodes["Visibility"]
	s.True(ok)
	s.Len(pVisibilityNode.GetMetadata().GetComponentAttributes().SideEffectTasks, 1)
}

func (s *nodeSuite) TestCloseTransaction_CleanupTasksAfterInvalidTask() {
	now := s.timeSource.Now().UTC()

	task1Attributes := TaskAttributes{}
	task1 := &TestPureTask{
		Data: []byte("some-random-data"),
	}
	task2 := &TestPureTask{
		Data: []byte("more-random-data"),
	}
	task1Blob, err := encodeChasmBlob(task1)
	s.NoError(err)
	task2Blob, err := encodeChasmBlob(task2)
	s.NoError(err)

	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 3,
								Data:                      task1Blob,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
							{
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now.Add(1 * time.Minute)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 3,
								Data:                      task2Blob,
								PhysicalTaskStatus:        physicalTaskStatusNone,
							},
						},
					},
				},
			},
		},
	}
	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)
	s.NotNil(root)

	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Eq(TaskInvocation{TaskAttributes: task1Attributes}), gomock.Eq(task1)).
		Return(false, nil).
		Times(1)
	executed, err := root.ExecutePureTask(s.T().Context(), task1Attributes, task1)
	s.NoError(err)
	s.False(executed)
	s.Equal(valueStateSynced, root.valueState)

	nextTransitionCount := int64(1)
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTransitionCount }

	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), protoEq(task1)).
		Return(false, nil).
		Times(1)
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), protoEq(task2)).
		Return(true, nil).
		Times(1)

	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	s.Equal(now.Add(1*time.Minute), s.nodeBackend.LastDeletePureTaskCall())

	s.Len(mutation.UpdatedNodes, 1)
	for _, updatedNode := range mutation.UpdatedNodes {
		s.Equal(nextTransitionCount, updatedNode.GetMetadata().GetLastUpdateVersionedTransition().TransitionCount)
	}
	s.Empty(mutation.DeletedNodes)

	componentAttr := root.serializedNode.Metadata.GetComponentAttributes()
	s.Len(componentAttr.PureTasks, 1)
	s.Equal(testPureTaskTypeID, componentAttr.PureTasks[0].GetTypeId())
	s.ProtoEqual(task2Blob, componentAttr.PureTasks[0].GetData())
	s.Equal(1, s.nodeBackend.NumTasksAdded()) // physical task is generated for the second pure task
}

func (s *nodeSuite) TestCloseTransaction_InvalidateComponentTasks() {
	payload := &commonpb.Payload{
		Data: []byte("some-random-data"),
	}
	taskBlob, err := encodeChasmBlob(payload)
	s.NoError(err)
	emptyTaskBlob := s.emptyDataBlob()

	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
						SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testSideEffectTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 1,
								Data:                      taskBlob,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
							{
								TypeId:                    testOutboundSideEffectTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 2,
								Data:                      emptyTaskBlob,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
						},
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testPureTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 3,
								Data:                      taskBlob,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
						},
					},
				},
			},
		},
		"SubComponent1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testSubComponent1TypeID,
						SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testSideEffectTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 4,
								Data:                      taskBlob,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
						},
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testPureTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 5,
								Data:                      taskBlob,
								PhysicalTaskStatus:        physicalTaskStatusNone,
							},
						},
					},
				},
			},
		},
	}
	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	nextTransitionCount := int64(2)
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTransitionCount }

	// The idea is to mark the node as dirty by accessing it with a mutable context.
	mutableContext := NewMutableContext(context.Background(), root)
	_, err = root.Component(mutableContext, ComponentRef{})
	s.NoError(err)

	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(false, nil).Times(2)
	s.testLibrary.mockOutboundSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(false, nil).Times(2)

	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	s.Equal(tasks.MaximumKey.FireTime, s.nodeBackend.LastDeletePureTaskCall())

	s.Len(mutation.UpdatedNodes, 2)
	for _, updatedNode := range mutation.UpdatedNodes {
		s.Equal(nextTransitionCount, updatedNode.GetMetadata().GetLastUpdateVersionedTransition().TransitionCount)
	}
	s.Empty(mutation.DeletedNodes)

	componentAttr := root.serializedNode.Metadata.GetComponentAttributes()
	s.Empty(componentAttr.PureTasks)
	s.Len(componentAttr.SideEffectTasks, 1)
	s.Equal(testOutboundSideEffectTaskTypeID, componentAttr.SideEffectTasks[0].GetTypeId())

	componentAttr = root.children["SubComponent1"].serializedNode.Metadata.GetComponentAttributes()
	s.Empty(componentAttr.PureTasks)
	s.Empty(componentAttr.SideEffectTasks)
}

// TestCloseTransaction_PausedStateInvalidatesTasks verifies that all logical tasks are
// invalidated when a component (or one of its non-detached ancestors) is paused, without
// invoking the task-specific validator.
func (s *nodeSuite) TestCloseTransaction_PausedStateInvalidatesTasks() {
	payload := &commonpb.Payload{
		Data: []byte("some-random-data"),
	}
	taskBlob, err := encodeChasmBlob(payload)
	s.NoError(err)

	makeTask := func(typeID uint32, offset int64) *persistencespb.ChasmComponentAttributes_Task {
		return &persistencespb.ChasmComponentAttributes_Task{
			TypeId:                    typeID,
			VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
			VersionedTransitionOffset: offset,
			Data:                      taskBlob,
			PhysicalTaskStatus:        physicalTaskStatusCreated,
		}
	}

	s.Run("paused component invalidates its own tasks without calling task validator", func() {
		persistenceNodes := map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId:          testComponentTypeID,
							SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{makeTask(testSideEffectTaskTypeID, 1)},
							PureTasks:       []*persistencespb.ChasmComponentAttributes_Task{makeTask(testPureTaskTypeID, 2)},
						},
					},
				},
			},
		}
		root, err := s.newTestTree(persistenceNodes)
		s.NoError(err)

		nextTransitionCount := int64(2)
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTransitionCount }

		// Pause the root component.
		mutableContext := NewMutableContext(context.Background(), root)
		tc, err := root.Component(mutableContext, ComponentRef{})
		s.NoError(err)
		tc.(*TestComponent).Pause(mutableContext)

		// Task-specific validators must NOT be called - paused state short-circuits them.
		// (no EXPECT calls on mock handlers)

		mutation, err := root.CloseTransaction(context.Background(), true)
		s.NoError(err)

		componentAttr := root.serializedNode.Metadata.GetComponentAttributes()
		s.Empty(componentAttr.SideEffectTasks, "paused component should have no side-effect tasks")
		s.Empty(componentAttr.PureTasks, "paused component should have no pure tasks")

		// Node must be marked updated so the invalidation is persisted.
		s.Len(mutation.UpdatedNodes, 1)
	})

	s.Run("paused parent invalidates non-detached sub-component tasks", func() {
		persistenceNodes := map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
						},
					},
				},
			},
			"SubComponent1": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId:          testSubComponent1TypeID,
							SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{makeTask(testSideEffectTaskTypeID, 1)},
							PureTasks:       []*persistencespb.ChasmComponentAttributes_Task{makeTask(testPureTaskTypeID, 2)},
						},
					},
				},
			},
		}
		root, err := s.newTestTree(persistenceNodes)
		s.NoError(err)

		nextTransitionCount := int64(2)
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTransitionCount }

		// Pause the root - its non-detached sub-component's tasks should also be invalidated.
		mutableContext := NewMutableContext(context.Background(), root)
		tc, err := root.Component(mutableContext, ComponentRef{})
		s.NoError(err)
		tc.(*TestComponent).Pause(mutableContext)

		mutation, err := root.CloseTransaction(context.Background(), true)
		s.NoError(err)

		subAttr := root.children["SubComponent1"].serializedNode.Metadata.GetComponentAttributes()
		s.Empty(subAttr.SideEffectTasks, "non-detached sub-component tasks should be invalidated when parent is paused")
		s.Empty(subAttr.PureTasks)
		s.Len(mutation.UpdatedNodes, 2) // root (paused) + SubComponent1 (task cleanup)
	})

	s.Run("detached sub-component tasks are NOT invalidated by parent pause", func() {
		persistenceNodes := map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
						},
					},
				},
			},
			"SubComponent1": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId:          testSubComponent1TypeID,
							Detached:        true,
							SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{makeTask(testSideEffectTaskTypeID, 1)},
						},
					},
				},
			},
		}
		root, err := s.newTestTree(persistenceNodes)
		s.NoError(err)

		nextTransitionCount := int64(2)
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTransitionCount }

		// Pause the root.
		mutableContext := NewMutableContext(context.Background(), root)
		tc, err := root.Component(mutableContext, ComponentRef{})
		s.NoError(err)
		tc.(*TestComponent).Pause(mutableContext)

		// The detached sub-component's validator IS called (it decides independently).
		s.testLibrary.mockSideEffectTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)

		mutation, err := root.CloseTransaction(context.Background(), true)
		s.NoError(err)

		subAttr := root.children["SubComponent1"].serializedNode.Metadata.GetComponentAttributes()
		s.Len(subAttr.SideEffectTasks, 1, "detached sub-component tasks should survive parent pause")
		_ = mutation
	})

	s.Run("write access accepted on paused component", func() {
		// Requirement: for now accept chasm engine requests on paused component.
		root, err := s.newTestTree(testComponentSerializedNodes())
		s.NoError(err)

		ctx := NewContext(
			NewContextWithOperationIntent(context.Background(), OperationIntentProgress),
			root,
		)

		// Pause the root.
		err = root.prepareComponentValue(ctx)
		s.NoError(err)
		root.value.(*TestComponent).Pause(NewMutableContext(context.Background(), root))

		// validateAccess should still succeed - paused does NOT block writes.
		subNode, ok := root.findNode([]string{"SubComponent1"})
		s.True(ok)
		err = subNode.validateAccess(ctx, false)
		s.NoError(err, "write access to sub-component of paused parent should be accepted")
	})
}

// TestCloseTransaction_TaskValidationSubtreeDirty verifies that task validation is
// skipped for component nodes whose entire lineage is clean, and runs for nodes
// whose own subtree or an ancestor is dirty.
func (s *nodeSuite) TestCloseTransaction_TaskValidationSubtreeDirty() {
	payload := &commonpb.Payload{Data: []byte("some-random-data")}
	taskBlob, err := encodeChasmBlob(payload)
	s.NoError(err)

	makeTask := func(typeID uint32, offset int64) *persistencespb.ChasmComponentAttributes_Task {
		return &persistencespb.ChasmComponentAttributes_Task{
			TypeId:                    typeID,
			VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
			VersionedTransitionOffset: offset,
			Data:                      taskBlob,
			PhysicalTaskStatus:        physicalTaskStatusCreated,
		}
	}

	// Tree shape: root (testComponent) with two sibling children SubComponent1 and SubComponent2.
	baseNodes := func() map[string]*persistencespb.ChasmNode {
		return map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
						},
					},
				},
			},
			"SubComponent1": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId:          testSubComponent1TypeID,
							SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{makeTask(testSideEffectTaskTypeID, 1)},
						},
					},
				},
			},
			"SubComponent2": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId:          testSubComponent2TypeID,
							SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{makeTask(testSideEffectTaskTypeID, 1)},
						},
					},
				},
			},
		}
	}

	s.Run("unrelated sibling subtree tasks are not validated", func() {
		// Dirty SubComponent1. SubComponent2 is untouched and in an unrelated subtree,
		// so its task validator must not be called.
		root, err := s.newTestTree(baseNodes())
		s.NoError(err)
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }

		mutableCtx := NewMutableContext(context.Background(), root)
		sc1Ref := ComponentRef{componentPath: []string{"SubComponent1"}}
		sc1, err := root.Component(mutableCtx, sc1Ref)
		s.NoError(err)
		// Mutate SubComponent1 to make it dirty.
		sc1.(*TestSubComponent1).SubComponent1Data = &protoMessageType{}

		// SubComponent1's task validator is called (it's dirty).
		s.testLibrary.mockSideEffectTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)

		// SubComponent2's validator must NOT be called - its subtree is clean.
		// (no EXPECT on mockSideEffectTaskHandler for SubComponent2)

		_, err = root.CloseTransaction(context.Background(), true)
		s.NoError(err)

		sc2Attr := root.children["SubComponent2"].serializedNode.Metadata.GetComponentAttributes()
		s.Len(sc2Attr.SideEffectTasks, 1, "unrelated subtree tasks should be untouched")
	})

	s.Run("dirty ancestor causes descendant tasks to be validated", func() {
		// Dirty the root. SubComponent1 is a descendant and must have its tasks validated
		// because a parent closing/pausing affects descendant task validity.
		root, err := s.newTestTree(baseNodes())
		s.NoError(err)
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }

		mutableCtx := NewMutableContext(context.Background(), root)
		tc, err := root.Component(mutableCtx, ComponentRef{})
		s.NoError(err)
		tc.(*TestComponent).Pause(mutableCtx)

		// Both sub-components' tasks are invalidated by the paused ancestor
		// (validateAccess short-circuits before calling task validators).
		_, err = root.CloseTransaction(context.Background(), true)
		s.NoError(err)

		sc1Attr := root.children["SubComponent1"].serializedNode.Metadata.GetComponentAttributes()
		s.Empty(sc1Attr.SideEffectTasks, "descendant tasks should be invalidated when ancestor is paused")
		sc2Attr := root.children["SubComponent2"].serializedNode.Metadata.GetComponentAttributes()
		s.Empty(sc2Attr.SideEffectTasks, "descendant tasks should be invalidated when ancestor is paused")
	})

	s.Run("dirty descendant causes ancestor tasks to be validated", func() {
		// Give the root component a task, then dirty a child. The root's task validator
		// must be called because a descendant's state can affect ancestor task validity.
		nodes := baseNodes()
		nodes[""].Metadata.GetComponentAttributes().SideEffectTasks = []*persistencespb.ChasmComponentAttributes_Task{
			makeTask(testSideEffectTaskTypeID, 1),
		}
		root, err := s.newTestTree(nodes)
		s.NoError(err)
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }

		mutableCtx := NewMutableContext(context.Background(), root)
		sc1Ref := ComponentRef{componentPath: []string{"SubComponent1"}}
		sc1, err := root.Component(mutableCtx, sc1Ref)
		s.NoError(err)
		sc1.(*TestSubComponent1).SubComponent1Data = &protoMessageType{}

		// Root's validator is called because its subtree (SubComponent1) is dirty.
		s.testLibrary.mockSideEffectTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
		// SubComponent1's validator is also called (it's dirty itself).
		s.testLibrary.mockSideEffectTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)

		_, err = root.CloseTransaction(context.Background(), true)
		s.NoError(err)
	})

	s.Run("subtreeIsDirty resets after CloseTransaction", func() {
		root, err := s.newTestTree(baseNodes())
		s.NoError(err)
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }

		mutableCtx := NewMutableContext(context.Background(), root)
		sc1Ref := ComponentRef{componentPath: []string{"SubComponent1"}}
		sc1, err := root.Component(mutableCtx, sc1Ref)
		s.NoError(err)
		sc1.(*TestSubComponent1).SubComponent1Data = &protoMessageType{}

		s.testLibrary.mockSideEffectTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)

		_, err = root.CloseTransaction(context.Background(), true)
		s.NoError(err)

		// After CloseTransaction, subtreeIsDirty must be reset on all nodes.
		for _, node := range root.andAllChildren() {
			s.False(node.subtreeIsDirty, "subtreeIsDirty must be reset after CloseTransaction")
		}
	})

	s.Run("ExecutePureTask with no state mutations still cleans up the executed task", func() {
		nodes := map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId:    testComponentTypeID,
							PureTasks: []*persistencespb.ChasmComponentAttributes_Task{makeTask(testPureTaskTypeID, 1)},
						},
					},
				},
			},
		}
		root, err := s.newTestTree(nodes)
		s.NoError(err)
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }

		pureTask := &TestPureTask{Data: []byte("some-data")}

		// Validator returns invalid: once in ExecutePureTask's own check, and once more
		// during CloseTransaction's task cleanup pass (triggered by markSubtreeDirty).
		s.testLibrary.mockPureTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(false, nil).Times(2)

		executed, err := root.ExecutePureTask(context.Background(), TaskAttributes{}, pureTask)
		s.NoError(err)
		s.False(executed)
		s.True(root.subtreeIsDirty, "ExecutePureTask must mark subtreeIsDirty even when task is invalid")

		_, err = root.CloseTransaction(context.Background(), true)
		s.NoError(err)

		componentAttr := root.serializedNode.Metadata.GetComponentAttributes()
		s.Empty(componentAttr.PureTasks, "invalid pure task should be cleaned up after CloseTransaction")
	})
}

func (s *nodeSuite) TestCloseTransaction_LifecycleChange_PausedRootKeepsRunning() {
	// When the root component is paused, the execution state should remain RUNNING
	// because paused is an OPEN lifecycle state.
	node := s.testComponentTree()

	chasmCtx := NewMutableContext(context.Background(), node)
	rootComp, err := node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	rootComp.(*TestComponent).Pause(chasmCtx)

	_, err = node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, s.nodeBackend.LastUpdateWorkflowState())
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.nodeBackend.LastUpdateWorkflowStatus())
}

// useStatefulExecutionState makes the backend remember the execution state set by
// CloseTransaction, so that a closed execution stays closed across transactions.
func (s *nodeSuite) useStatefulExecutionState() {
	executionState := &persistencespb.WorkflowExecutionState{
		State:  enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
		Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	s.nodeBackend.HandleGetExecutionState = func() *persistencespb.WorkflowExecutionState {
		return executionState
	}
	s.nodeBackend.HandleUpdateWorkflowStateStatus = func(
		state enumsspb.WorkflowExecutionState,
		status enumspb.WorkflowExecutionStatus,
	) (bool, error) {
		changed := executionState.State != state || executionState.Status != status
		executionState.State = state
		executionState.Status = status
		return changed, nil
	}
}

func principalContext(principal *commonpb.Principal) context.Context {
	return headers.SetPrincipal(context.Background(), principal)
}

func (s *nodeSuite) rootComponentAttributes(node *Node) *persistencespb.ChasmComponentAttributes {
	return node.serializedNode.GetMetadata().GetComponentAttributes()
}

func (s *nodeSuite) TestCloseTransaction_RecordPrincipal() {
	alice := &commonpb.Principal{Type: "jwt", Name: "alice"}
	bob := &commonpb.Principal{Type: "jwt", Name: "bob"}
	worker := &commonpb.Principal{Type: "jwt", Name: "worker"}

	s.useStatefulExecutionState()
	node := s.testComponentTree()
	chasmCtx := NewMutableContext(context.Background(), node)

	// Creating the execution records the starter.
	mutation, err := node.CloseTransaction(principalContext(alice), true)
	s.NoError(err)
	s.Require().Contains(mutation.UpdatedNodes, "")
	s.ProtoEqual(alice, mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes().GetStartedByPrincipal())
	s.Nil(s.rootComponentAttributes(node).GetClosedByPrincipal())

	// A later request that leaves the execution open records nothing.
	tc, err := node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	tc.(*TestComponent).ComponentData.CreateRequestId = "updated"
	_, err = node.CloseTransaction(principalContext(bob), true)
	s.NoError(err)
	s.ProtoEqual(alice, s.rootComponentAttributes(node).GetStartedByPrincipal())
	s.Nil(s.rootComponentAttributes(node).GetClosedByPrincipal())

	// The request that closes the execution records the closer.
	tc, err = node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	tc.(*TestComponent).Complete(chasmCtx)
	mutation, err = node.CloseTransaction(principalContext(worker), true)
	s.NoError(err)
	s.Require().Contains(mutation.UpdatedNodes, "")
	s.ProtoEqual(alice, mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes().GetStartedByPrincipal())
	s.ProtoEqual(worker, mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes().GetClosedByPrincipal())

	// Requests after close never overwrite either principal.
	tc, err = node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	tc.(*TestComponent).Fail(chasmCtx)
	_, err = node.CloseTransaction(principalContext(bob), true)
	s.NoError(err)
	s.ProtoEqual(alice, s.rootComponentAttributes(node).GetStartedByPrincipal())
	s.ProtoEqual(worker, s.rootComponentAttributes(node).GetClosedByPrincipal())
}

func (s *nodeSuite) TestCloseTransaction_RecordPrincipal_Terminate() {
	alice := &commonpb.Principal{Type: "jwt", Name: "alice"}
	bob := &commonpb.Principal{Type: "jwt", Name: "bob"}

	s.nodeBackend.HandleGetNamespaceEntry = func() *namespace.Namespace {
		return namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Name: "test-namespace"}, nil, false, nil, 0)
	}
	s.useStatefulExecutionState()
	node := s.testComponentTree()
	_, err := node.CloseTransaction(principalContext(alice), true)
	s.NoError(err)

	err = node.Terminate(
		TerminateComponentRequest{Reason: "test-terminate"},
		ExecutionForceTerminationReasonMutableStateSizeExceedsLimit,
	)
	s.NoError(err)
	mutation, err := node.CloseTransaction(principalContext(bob), true)
	s.NoError(err)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.nodeBackend.GetExecutionState().GetStatus())
	s.Require().Contains(mutation.UpdatedNodes, "")
	s.ProtoEqual(alice, mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes().GetStartedByPrincipal())
	s.ProtoEqual(bob, mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes().GetClosedByPrincipal())
}

func (s *nodeSuite) TestCloseTransaction_RecordPrincipal_CloseWithoutPrincipal() {
	alice := &commonpb.Principal{Type: "jwt", Name: "alice"}
	bob := &commonpb.Principal{Type: "jwt", Name: "bob"}

	s.useStatefulExecutionState()
	node := s.testComponentTree()
	chasmCtx := NewMutableContext(context.Background(), node)
	_, err := node.CloseTransaction(principalContext(alice), true)
	s.NoError(err)

	// A close without a caller (e.g. a timeout task) leaves closed_by empty.
	tc, err := node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	tc.(*TestComponent).Fail(chasmCtx)
	_, err = node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, s.nodeBackend.GetExecutionState().GetState())
	s.Nil(s.rootComponentAttributes(node).GetClosedByPrincipal())

	// A later request with a principal doesn't backfill it, since it didn't close the execution.
	tc, err = node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	tc.(*TestComponent).Complete(chasmCtx)
	_, err = node.CloseTransaction(principalContext(bob), true)
	s.NoError(err)
	s.ProtoEqual(alice, s.rootComponentAttributes(node).GetStartedByPrincipal())
	s.Nil(s.rootComponentAttributes(node).GetClosedByPrincipal())
}

func (s *nodeSuite) TestCloseTransaction_RecordPrincipal_Passive() {
	alice := &commonpb.Principal{Type: "jwt", Name: "alice"}
	bob := &commonpb.Principal{Type: "jwt", Name: "bob"}

	s.useStatefulExecutionState()
	node := s.testComponentTree()
	chasmCtx := NewMutableContext(context.Background(), node)
	_, err := node.CloseTransaction(principalContext(alice), true)
	s.NoError(err)

	// A passive transaction never records the closer, even with a principal in ctx.
	tc, err := node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)
	tc.(*TestComponent).Complete(chasmCtx)
	_, err = node.CloseTransaction(principalContext(bob), false)
	s.NoError(err)
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, s.nodeBackend.GetExecutionState().GetState())
	s.ProtoEqual(alice, s.rootComponentAttributes(node).GetStartedByPrincipal())
	s.Nil(s.rootComponentAttributes(node).GetClosedByPrincipal())
}

func (s *nodeSuite) TestCloseTransaction_RecordStartedByPrincipal() {
	alice := &commonpb.Principal{Type: "jwt", Name: "alice"}
	bob := &commonpb.Principal{Type: "jwt", Name: "bob"}

	s.Run("RecordedOnCreate", func() {
		node := s.testComponentTree()
		mutation, err := node.CloseTransaction(principalContext(alice), true)
		s.NoError(err)
		s.Require().Contains(mutation.UpdatedNodes, "")
		s.ProtoEqual(alice, mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes().GetStartedByPrincipal())

		// A later request never overwrites started_by.
		chasmCtx := NewMutableContext(context.Background(), node)
		tc, err := node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
		s.NoError(err)
		tc.(*TestComponent).ComponentData.CreateRequestId = "updated"
		_, err = node.CloseTransaction(principalContext(bob), true)
		s.NoError(err)
		s.ProtoEqual(alice, s.rootComponentAttributes(node).GetStartedByPrincipal())
	})

	s.Run("NoPrincipal", func() {
		node := s.testComponentTree()
		_, err := node.CloseTransaction(context.Background(), true)
		s.NoError(err)
		s.Nil(s.rootComponentAttributes(node).GetStartedByPrincipal())

		// A later request doesn't backfill started_by, since it didn't create the execution.
		chasmCtx := NewMutableContext(context.Background(), node)
		tc, err := node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
		s.NoError(err)
		tc.(*TestComponent).ComponentData.CreateRequestId = "updated"
		_, err = node.CloseTransaction(principalContext(bob), true)
		s.NoError(err)
		s.Nil(s.rootComponentAttributes(node).GetStartedByPrincipal())
	})

	s.Run("Passive", func() {
		node := s.testComponentTree()
		_, err := node.CloseTransaction(principalContext(alice), false)
		s.NoError(err)
		s.Nil(s.rootComponentAttributes(node).GetStartedByPrincipal())
	})

	s.Run("ArchetypeNotOptedIn", func() {
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return 1 }
		s.nodeBackend.HandleGetCurrentVersion = func() int64 { return 1 }
		var nilSerializedNodes map[string]*persistencespb.ChasmNode
		node, err := s.newTestTree(nilSerializedNodes)
		s.NoError(err)
		s.NoError(node.SetRootComponent(&TestTimeSkippingImplComponent{
			ComponentData: &protoMessageType{CreateRequestId: "not-opted-in"},
		}))
		_, err = node.CloseTransaction(principalContext(alice), true)
		s.NoError(err)
		s.Nil(s.rootComponentAttributes(node).GetStartedByPrincipal())
	})
}

func (s *nodeSuite) TestCloseTransaction_NewComponentTasks() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
		"SubComponent1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testSubComponent1TypeID,
					},
				},
			},
		},
		"SubComponent2": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testSubComponent2TypeID,
					},
				},
			},
		},
	}

	s.nodeBackend.HandleNextTransitionCount = func() int64 {
		return 2
	}

	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	mutableContext := NewMutableContext(context.Background(), root)
	c, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)

	// Add a valid side effect task.
	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	testComponent := c.(*TestComponent)
	mutableContext.AddTask(testComponent, TaskAttributes{}, &TestSideEffectTask{
		Data: []byte("some-random-data"),
	})

	// Add an invalid outbound side effect task.
	// the invalid task should not be created.
	s.testLibrary.mockOutboundSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(false, nil).Times(1)
	mutableContext.AddTask(
		testComponent,
		TaskAttributes{Destination: "destination"},
		TestOutboundSideEffectTask{},
	)

	// Add a valid pure task.
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	mutableContext.AddTask(
		testComponent,
		TaskAttributes{ScheduledTime: s.timeSource.Now()},
		&TestPureTask{
			Data: []byte("valid-pure-task"),
		},
	)

	// Add an invalid pure task.
	// the invalid task should not be created.
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(false, nil).Times(1)
	mutableContext.AddTask(
		testComponent,
		TaskAttributes{ScheduledTime: s.timeSource.Now()},
		&TestPureTask{
			Data: []byte("invalid-pure-task"),
		},
	)

	// Add a valid outbound side effect task to a sub-component.
	s.testLibrary.mockOutboundSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	subComponent2 := testComponent.SubComponent2.Get(mutableContext)
	mutableContext.AddTask(
		subComponent2,
		TaskAttributes{Destination: "destination"},
		TestOutboundSideEffectTask{},
	)

	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	s.Equal(s.timeSource.Now().UTC(), s.nodeBackend.LastDeletePureTaskCall())

	rootAttr := mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Len(rootAttr.SideEffectTasks, 1) // Only one valid side effect task.
	newSideEffectTask := rootAttr.SideEffectTasks[0]
	newSideEffectTask.Data = nil // This is tested by TestSerializeTask()
	s.ProtoEqual(&persistencespb.ChasmComponentAttributes_Task{
		TypeId:                    testSideEffectTaskTypeID,
		ScheduledTime:             timestamppb.New(time.Time{}),
		VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 2},
		VersionedTransitionOffset: 1,
		PhysicalTaskStatus:        physicalTaskStatusCreated,
	}, newSideEffectTask)
	s.Len(s.nodeBackend.TasksByCategory[tasks.CategoryTransfer], 1)
	chasmTask := s.nodeBackend.TasksByCategory[tasks.CategoryTransfer][0].(*tasks.ChasmTask)
	s.ProtoEqual(&persistencespb.ChasmTaskInfo{
		ComponentInitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
		ComponentLastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
		Path:                                   rootPath,
		TypeId:                                 testSideEffectTaskTypeID,
		Data:                                   chasmTask.Info.GetData(), // This is tested by TestSerializeTask()
		ArchetypeId:                            testComponentTypeID,
		TaskVersionedTransition:                &persistencespb.VersionedTransition{TransitionCount: 2},
		TaskVersionedTransitionOffset:          1,
	}, chasmTask.Info)

	s.Len(rootAttr.PureTasks, 1) // Only one valid side effect task.
	newPureTask := rootAttr.PureTasks[0]
	newPureTask.Data = nil // This is tested by TestSerializeTask()
	s.ProtoEqual(&persistencespb.ChasmComponentAttributes_Task{
		TypeId:                    testPureTaskTypeID,
		ScheduledTime:             timestamppb.New(s.timeSource.Now()),
		VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 2},
		VersionedTransitionOffset: 2,
		PhysicalTaskStatus:        physicalTaskStatusCreated,
	}, newPureTask)
	s.Len(s.nodeBackend.TasksByCategory[tasks.CategoryTimer], 1)
	chasmPureTask := s.nodeBackend.TasksByCategory[tasks.CategoryTimer][0].(*tasks.ChasmTaskPure)
	s.Equal(tasks.CategoryTimer, chasmPureTask.GetCategory())
	s.True(chasmPureTask.VisibilityTimestamp.Equal(s.timeSource.Now()))

	subComponent2Attr := mutation.UpdatedNodes["SubComponent2"].GetMetadata().GetComponentAttributes()
	newOutboundSideEffectTask := subComponent2Attr.SideEffectTasks[0]
	newOutboundSideEffectTask.Data = nil // This is tested by TestSerializeTask()
	s.ProtoEqual(&persistencespb.ChasmComponentAttributes_Task{
		TypeId:                    testOutboundSideEffectTaskTypeID,
		Destination:               "destination",
		ScheduledTime:             timestamppb.New(time.Time{}),
		VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 2},
		VersionedTransitionOffset: 3,
		PhysicalTaskStatus:        physicalTaskStatusCreated,
	}, newOutboundSideEffectTask)
	s.Len(s.nodeBackend.TasksByCategory[tasks.CategoryOutbound], 1)
	chasmTask = s.nodeBackend.TasksByCategory[tasks.CategoryOutbound][0].(*tasks.ChasmTask)
	s.ProtoEqual(&persistencespb.ChasmTaskInfo{
		ComponentInitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
		ComponentLastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
		Path:                                   []string{"SubComponent2"},
		TypeId:                                 testOutboundSideEffectTaskTypeID,
		Data:                                   chasmTask.Info.GetData(), // This is tested by TestSerializeTask()
		ArchetypeId:                            testComponentTypeID,
		TaskVersionedTransition:                &persistencespb.VersionedTransition{TransitionCount: 2},
		TaskVersionedTransitionOffset:          3,
	}, chasmTask.Info)
}

func (s *nodeSuite) TestApplyUpdates_ChildBeforeParentResetsTaskStatus() {
	transition := &persistencespb.VersionedTransition{TransitionCount: 1}
	parent := &persistencespb.ChasmNode{Metadata: &persistencespb.ChasmNodeMetadata{
		InitialVersionedTransition:    transition,
		LastUpdateVersionedTransition: transition,
		Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{ComponentAttributes: &persistencespb.ChasmComponentAttributes{
			TypeId: testSubComponent1TypeID,
			SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{{
				TypeId: testSideEffectTaskTypeID, VersionedTransition: transition, VersionedTransitionOffset: 1,
			}},
			PureTasks: []*persistencespb.ChasmComponentAttributes_Task{{
				TypeId: testPureTaskTypeID, ScheduledTime: timestamppb.New(s.timeSource.Now().Add(time.Hour)),
				VersionedTransition: transition, VersionedTransitionOffset: 2,
			}},
		}},
	}}
	child := &persistencespb.ChasmNode{Metadata: &persistencespb.ChasmNodeMetadata{
		InitialVersionedTransition: transition, LastUpdateVersionedTransition: transition,
		Attributes: &persistencespb.ChasmNodeMetadata_DataAttributes{DataAttributes: &persistencespb.ChasmDataAttributes{}},
	}}

	root := &persistencespb.ChasmNode{Metadata: &persistencespb.ChasmNodeMetadata{
		InitialVersionedTransition: transition, LastUpdateVersionedTransition: transition,
		Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{ComponentAttributes: &persistencespb.ChasmComponentAttributes{TypeId: testComponentTypeID}},
	}}
	// Cluster A generates its physical tasks before the component is replicated.
	source, err := s.newTestTree(map[string]*persistencespb.ChasmNode{"": root, "parent": parent, "parent/child": child})
	s.Require().NoError(err)
	_, err = source.CloseTransaction(context.Background(), true)
	s.Require().NoError(err)
	sourceTasks := s.nodeBackend.TasksByCategory
	s.Require().Len(sourceTasks[tasks.CategoryTransfer], 1)
	s.Require().Len(sourceTasks[tasks.CategoryTimer], 1)
	sourceParentNode, ok := source.findNode([]string{"parent"})
	s.Require().True(ok)
	sourceParent := proto.Clone(sourceParentNode.serializedNode).(*persistencespb.ChasmNode)
	s.Equal(physicalTaskStatusCreated, sourceParent.GetMetadata().GetComponentAttributes().GetSideEffectTasks()[0].GetPhysicalTaskStatus())
	s.Equal(physicalTaskStatusCreated, sourceParent.GetMetadata().GetComponentAttributes().GetPureTasks()[0].GetPhysicalTaskStatus())

	// Cluster B receives the child first, creating a placeholder for the parent.
	s.nodeBackend.TasksByCategory = nil
	destination, err := s.newTestTree(map[string]*persistencespb.ChasmNode{"": proto.Clone(root).(*persistencespb.ChasmNode)})
	s.Require().NoError(err)
	s.Require().NoError(destination.applyUpdates(map[string]*persistencespb.ChasmNode{"parent/child": proto.Clone(child).(*persistencespb.ChasmNode)}, false))
	s.Require().NoError(destination.applyUpdates(map[string]*persistencespb.ChasmNode{"parent": proto.Clone(sourceParent).(*persistencespb.ChasmNode)}, false))
	destinationParentNode, ok := destination.findNode([]string{"parent"})
	s.Require().True(ok)
	destinationAttrs := destinationParentNode.serializedNode.GetMetadata().GetComponentAttributes()
	s.Equal(physicalTaskStatusNone, destinationAttrs.GetSideEffectTasks()[0].GetPhysicalTaskStatus())
	s.Equal(physicalTaskStatusNone, destinationAttrs.GetPureTasks()[0].GetPhysicalTaskStatus())
	_, err = destination.CloseTransaction(context.Background(), true)
	s.Require().NoError(err)

	// The destination creates equivalent physical tasks and reaches the same task state.
	destinationTasks := s.nodeBackend.TasksByCategory
	s.Require().Len(destinationTasks[tasks.CategoryTransfer], 1)
	s.Require().Len(destinationTasks[tasks.CategoryTimer], 1)
	sourceSideEffect := sourceTasks[tasks.CategoryTransfer][0].(*tasks.ChasmTask)
	destinationSideEffect := destinationTasks[tasks.CategoryTransfer][0].(*tasks.ChasmTask)
	s.Equal(sourceSideEffect.WorkflowKey, destinationSideEffect.WorkflowKey)
	s.Equal(sourceSideEffect.VisibilityTimestamp, destinationSideEffect.VisibilityTimestamp)
	s.Equal(sourceSideEffect.Destination, destinationSideEffect.Destination)
	s.ProtoEqual(sourceSideEffect.Info, destinationSideEffect.Info)
	s.Equal(sourceTasks[tasks.CategoryTimer][0], destinationTasks[tasks.CategoryTimer][0])
	s.ProtoEqual(sourceParent.GetMetadata().GetComponentAttributes(), destinationParentNode.serializedNode.GetMetadata().GetComponentAttributes())
}

func (s *nodeSuite) TestCloseTransaction_ApplyMutation_SideEffectTasks() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
						SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testSideEffectTaskTypeID,
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 1,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
						},
					},
				},
			},
		},
	}

	incomingMutation := NodesMutation{
		UpdatedNodes: map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
							SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{
								{
									TypeId:                    testSideEffectTaskTypeID,
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
									VersionedTransitionOffset: 1,
									PhysicalTaskStatus:        physicalTaskStatusCreated,
								},
								{
									TypeId:                    testSideEffectTaskTypeID,
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 2},
									VersionedTransitionOffset: 1,
									PhysicalTaskStatus:        physicalTaskStatusNone,
								},
								{
									TypeId:                    testSideEffectTaskTypeID,
									Destination:               "destination",
									ScheduledTime:             timestamppb.New(TaskScheduledTimeImmediate),
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 2},
									VersionedTransitionOffset: 2,
									PhysicalTaskStatus:        physicalTaskStatusNone,
								},
								{
									TypeId:                    testSideEffectTaskTypeID,
									ScheduledTime:             timestamppb.New(s.timeSource.Now().Add(time.Minute)),
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 2},
									VersionedTransitionOffset: 3,
									PhysicalTaskStatus:        physicalTaskStatusNone,
								},
							},
						},
					},
				},
			},
		},
	}

	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	err = root.ApplyMutation(incomingMutation)
	s.NoError(err)

	expectedCategories := []tasks.Category{tasks.CategoryTimer, tasks.CategoryOutbound, tasks.CategoryTransfer}
	_, err = root.CloseTransaction(context.Background(), true)
	for _, category := range expectedCategories {
		for _, task := range s.nodeBackend.TasksByCategory[category] {
			s.IsType(&tasks.ChasmTask{}, task)
			s.Equal(category, task.GetCategory())
		}
	}

	s.NoError(err)
}

func (s *nodeSuite) TestCloseTransaction_ApplyMutation_PureTasks() {
	now := s.timeSource.Now().UTC()
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now.Add(time.Second)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 1,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
							},
						},
					},
				},
			},
		},
		"SubComponent1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testSubComponent1TypeID,
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now.Add(time.Minute)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 2,
								PhysicalTaskStatus:        physicalTaskStatusNone,
							},
						},
					},
				},
			},
		},
	}

	incomingMutation := NodesMutation{
		UpdatedNodes: map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 2},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
							PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
								{
									TypeId:                    testPureTaskTypeID,
									ScheduledTime:             timestamppb.New(now.Add(2 * time.Minute)),
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 2},
									VersionedTransitionOffset: 1,
									PhysicalTaskStatus:        physicalTaskStatusNone,
								},
							},
						},
					},
				},
			},
		},
	}

	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	err = root.ApplyMutation(incomingMutation)
	s.NoError(err)

	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	s.Equal(now.Add(time.Minute), s.nodeBackend.LastDeletePureTaskCall())

	// Although only root is mutated in ApplyMutation, we generated a pure task for the child node,
	// and need to persist that as well.
	s.Len(mutation.UpdatedNodes, 2)

	s.Len(s.nodeBackend.TasksByCategory[tasks.CategoryTimer], 1)
	task := s.nodeBackend.TasksByCategory[tasks.CategoryTimer][0]
	s.IsType(&tasks.ChasmTaskPure{}, task)
	s.True(now.Add(time.Minute).Equal(task.GetKey().FireTime))
}

func (s *nodeSuite) TestTerminate() {
	metricsHandler := metricstest.NewCaptureHandler()
	s.metricsHandler = metricsHandler
	s.nodeBackend.HandleGetNamespaceEntry = func() *namespace.Namespace {
		return namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Name: "test-namespace"}, nil, false, nil, 0)
	}
	node := s.testComponentTree()

	// First closeTransaction once to make the tree clean.
	_, err := node.CloseTransaction(context.Background(), true)
	s.NoError(err)

	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, s.nodeBackend.LastUpdateWorkflowState())
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.nodeBackend.LastUpdateWorkflowStatus())

	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)

	// Then terminate the node and verify only that node will be in the mutation.
	err = node.Terminate(
		TerminateComponentRequest{Reason: "test-force-reason"},
		ExecutionForceTerminationReasonMutableStateSizeExceedsLimit,
	)
	s.NoError(err)
	s.True(node.terminated)
	recordings := capture.Snapshot()[metrics.ExecutionForceTerminations.Name()]
	s.Len(recordings, 1)
	s.Equal(int64(1), recordings[0].Value)
	s.Equal("test-namespace", recordings[0].Tags["namespace"])
	s.Equal(testComponentFQN, recordings[0].Tags["archetype"])
	s.Equal(string(ExecutionForceTerminationReasonMutableStateSizeExceedsLimit), recordings[0].Tags["reason"])

	mutations, err := node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Len(mutations.UpdatedNodes, 1)
	s.Empty(mutations.DeletedNodes)
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, s.nodeBackend.LastUpdateWorkflowState())
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.nodeBackend.LastUpdateWorkflowStatus())

	// Test updating a terminated node will NOT change the state & status in mutable state.
	// Here we simulate mutable state reload case since the terminate flag is not persisted.
	s.nodeBackend.HandleGetExecutionState = func() *persistencespb.WorkflowExecutionState {
		return &persistencespb.WorkflowExecutionState{
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
		}
	}

	snapshot := node.Snapshot(nil)
	node, err = s.newTestTree(snapshot.Nodes)
	s.NoError(err)

	mutableContext := NewMutableContext(context.Background(), node)
	_, err = node.Component(mutableContext, ComponentRef{})
	s.NoError(err)

	mutations, err = node.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Empty(mutations.UpdatedNodes)
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, s.nodeBackend.LastUpdateWorkflowState())
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.nodeBackend.LastUpdateWorkflowStatus())
}

func (s *nodeSuite) preorderAndAssertParent(
	n *Node,
	parent *Node,
) []*persistencespb.ChasmNode {
	s.Equal(parent, n.parent)

	var nodes []*persistencespb.ChasmNode
	nodes = append(nodes, n.serializedNode)

	childNames := make([]string, 0, len(n.children))
	for childName := range n.children {
		childNames = append(childNames, childName)
	}
	sort.Strings(childNames)

	for _, childName := range childNames {
		nodes = append(nodes, s.preorderAndAssertParent(n.children[childName], n)...)
	}

	return nodes
}

type testNodePathEncoder struct{}

var _ NodePathEncoder = (*testNodePathEncoder)(nil)

func (e *testNodePathEncoder) Encode(
	_ *Node,
	path []string,
) (string, error) {
	return strings.Join(path, "/"), nil
}

func (e *testNodePathEncoder) Decode(
	encodedPath string,
) ([]string, error) {
	if encodedPath == "" {
		return rootPath, nil
	}
	return strings.Split(encodedPath, "/"), nil
}

func (s *nodeSuite) nodeBase() *nodeBase {
	return &nodeBase{
		registry:    s.registry,
		backend:     s.nodeBackend,
		pathEncoder: s.nodePathEncoder,

		taskValueCache:   make(map[*commonpb.DataBlob]reflect.Value),
		transactionState: newTransactionState(),
	}
}

// Helper method to create a test tree for TestComponent.
func (s *nodeSuite) testComponentTree() *Node {
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 1 }
	s.nodeBackend.HandleGetCurrentVersion = func() int64 { return 1 }

	var nilSerializedNodes map[string]*persistencespb.ChasmNode
	// Create an empty tree.
	node, err := s.newTestTree(nilSerializedNodes)
	s.NoError(err)
	s.Nil(node.value)

	tc := &TestComponent{}
	setTestComponentFields(tc, s.nodeBackend)
	err = node.SetRootComponent(tc)
	s.False(node.needsPointerResolution)
	s.NoError(err)
	s.Empty(node.mutation.DeletedNodes)

	return node // maybe tc too
}

func (s *nodeSuite) TestContextNowStableWithinContext() {
	root := s.testComponentTree()

	startTime := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	updatedTime := startTime.Add(time.Minute)
	laterTime := updatedTime.Add(time.Minute)
	finalTime := laterTime.Add(time.Minute)

	s.timeSource.Update(startTime)

	mutableContext := NewMutableContext(context.Background(), root)
	s.timeSource.Update(updatedTime)

	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)

	s.Equal(startTime, mutableContext.Now(component))
	s.Equal(startTime, mutableContext.Now(component))

	childComponent := testComponent.SubComponent1.Get(mutableContext)
	s.Equal(startTime, mutableContext.Now(childComponent))

	contextWithValue := ContextWithValue(mutableContext, "test-key", "test-value")
	s.Equal("test-value", contextWithValue.Value("test-key"))
	s.Equal(startTime, contextWithValue.Now(component))

	s.timeSource.Update(laterTime)
	s.Equal(startTime, contextWithValue.Now(component))
	s.Equal(laterTime, NewMutableContext(context.Background(), root).Now(component))

	immutableContext := NewContext(context.Background(), root)
	s.Equal(laterTime, immutableContext.Now(component))

	s.timeSource.Update(finalTime)
	s.Equal(laterTime, immutableContext.Now(component))
}

func (s *nodeSuite) TestExecuteImmediatePureTask() {
	root := s.testComponentTree()

	mutations, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	// Start a clean transaction.

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)

	taskAttributes := TaskAttributes{ScheduledTime: TaskScheduledTimeImmediate}
	mutableContext.AddTask(
		testComponent,
		taskAttributes,
		&TestPureTask{
			Data: []byte("root-task-payload"),
		},
	)

	sc1 := testComponent.SubComponent1.Get(mutableContext)

	mutableContext.AddTask(
		sc1,
		taskAttributes,
		&TestPureTask{
			Data: []byte("sc1-task-payload"),
		},
	)

	// One valid task, one invalid task.
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Eq(TaskInvocation{TaskAttributes: taskAttributes}), gomock.Any()).
		DoAndReturn(func(_ Context, _ any, _ TaskInvocation, task *TestPureTask) (bool, error) {
			return string(task.Data) != "root-task-payload", nil
		}).Times(2)
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Execute(
			gomock.AssignableToTypeOf(&mutableCtx{}),
			gomock.Any(),
			gomock.Eq(taskAttributes),
			gomock.Any(),
		).Return(nil).Times(1)

	mutations, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Empty(mutations.UpdatedNodes)
	s.Empty(mutations.DeletedNodes)

	// immedidate pure tasks will be executed inline and no physical chasm pure task will be generated.
	s.Equal(tasks.MaximumKey.FireTime, s.nodeBackend.LastDeletePureTaskCall())
}

// cleanTestComponentTree returns a test tree with its creation transaction already closed, and a
// counter of NextTransitionCount calls made after that.
func (s *nodeSuite) cleanTestComponentTree() (*Node, *int) {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	transitionCountCalls := 0
	s.nodeBackend.HandleNextTransitionCount = func() int64 {
		transitionCountCalls++
		return 2
	}
	return root, &transitionCountCalls
}

func (s *nodeSuite) TestApplySpeculativeTransition_KeepsMutation() {
	root, transitionCountCalls := s.cleanTestComponentTree()

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	component.(*TestComponent).ComponentData = &protoMessageType{CreateRequestId: "speculative"}

	s.NoError(root.ApplySpeculativeTransition(context.Background()))
	s.True(root.IsDirty())
	s.Zero(*transitionCountCalls)

	mutations, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Contains(mutations.UpdatedNodes, "")
	s.Positive(*transitionCountCalls)
}

func (s *nodeSuite) TestRef_SpeculativeComponent() {
	root, _ := s.cleanTestComponentTree()
	savedTransitionCount := int64(1)
	s.nodeBackend.HandleCurrentVersionedTransition = func() *persistencespb.VersionedTransition {
		return &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: savedTransitionCount}
	}

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)
	testComponent.SubComponent2 = NewComponentField(mutableContext, &TestSubComponent2{
		SubComponent2Data: &protoMessageType{CreateRequestId: "speculative"},
	})
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	// Components persisted before the speculative transition keep their refs.
	_, err = root.Ref(testComponent)
	s.NoError(err)
	_, err = root.Ref(testComponent.SubComponent1.Get(mutableContext))
	s.NoError(err)

	speculativeChild := testComponent.SubComponent2.Get(mutableContext)
	_, err = root.Ref(speculativeChild)
	s.ErrorIs(err, ErrSpeculativeComponentRef)

	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	savedTransitionCount = 2
	_, err = root.Ref(speculativeChild)
	s.NoError(err)
}

func (s *nodeSuite) TestApplySpeculativeTransition_PendingUntilActiveClose() {
	root, _ := s.cleanTestComponentTree()
	s.nodeBackend.HandleGetCurrentVersion = func() int64 { return 5 }
	_, pending := root.SpeculativeTransitionFailoverVersion()
	s.False(pending)

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	component.(*TestComponent).ComponentData = &protoMessageType{CreateRequestId: "speculative"}
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	version, pending := root.SpeculativeTransitionFailoverVersion()
	s.True(pending)
	s.Equal(int64(5), version)

	mutations, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Contains(mutations.UpdatedNodes, "")
	_, pending = root.SpeculativeTransitionFailoverVersion()
	s.False(pending)
}

func (s *nodeSuite) TestApplySpeculativeTransition_RunsImmediatePureTasks() {
	root, _ := s.cleanTestComponentTree()

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)

	taskAttributes := TaskAttributes{ScheduledTime: TaskScheduledTimeImmediate}
	mutableContext.AddTask(component, taskAttributes, &TestPureTask{Data: []byte("immediate")})

	executionCount := 0
	// Times(1) also checks the real close does not run the task again.
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Execute(gomock.Any(), gomock.Any(), gomock.Eq(taskAttributes), gomock.Any()).
		DoAndReturn(func(MutableContext, any, TaskAttributes, *TestPureTask) error {
			executionCount++
			return nil
		}).Times(1)

	s.NoError(root.ApplySpeculativeTransition(context.Background()))
	s.Equal(1, executionCount)

	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
}

func (s *nodeSuite) TestApplySpeculativeTransition_SyncsNewSubComponent() {
	root, _ := s.cleanTestComponentTree()

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	component.(*TestComponent).SubComponent2 = NewComponentField(mutableContext, &TestSubComponent2{
		SubComponent2Data: &protoMessageType{CreateRequestId: "sub2"},
	})
	s.NotContains(root.children, "SubComponent2")

	s.NoError(root.ApplySpeculativeTransition(context.Background()))
	s.Contains(root.children, "SubComponent2")

	s.NoError(root.ApplySpeculativeTransition(context.Background()))
	s.Contains(root.children, "SubComponent2")
}

func (s *nodeSuite) TestSpeculativeTransitionDecision() {
	s.useStatefulExecutionState()
	node := s.testComponentTree()
	_, err := node.CloseTransaction(context.Background(), true)
	s.NoError(err)

	chasmCtx := NewMutableContext(context.Background(), node)
	tc, err := node.Component(chasmCtx, ComponentRef{componentPath: rootPath})
	s.NoError(err)

	// A transition that leaves the execution running stays speculative and notifies pollers.
	tc.(*TestComponent).ComponentData.CreateRequestId = "updated"
	decision, err := node.SpeculativeTransitionDecision(context.Background())
	s.NoError(err)
	s.Equal(TransitionDecision{PersistNow: false, NotifyPollers: true}, decision)

	// A transition that closes the execution must be persisted.
	tc.(*TestComponent).Complete(chasmCtx)
	decision, err = node.SpeculativeTransitionDecision(context.Background())
	s.NoError(err)
	s.True(decision.PersistNow)
}

func (s *nodeSuite) TestSpeculativeTransitionDecision_Terminated() {
	s.useStatefulExecutionState()
	node := s.testComponentTree()
	_, err := node.CloseTransaction(context.Background(), true)
	s.NoError(err)

	node.terminated = true
	decision, err := node.SpeculativeTransitionDecision(context.Background())
	s.NoError(err)
	s.True(decision.PersistNow)
}

func (s *nodeSuite) TestApplySpeculativeTransition_KeepsNewTasks() {
	root, _ := s.cleanTestComponentTree()
	s.nodeBackend.TasksByCategory = nil

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	mutableContext.AddTask(component, TaskAttributes{}, &TestSideEffectTask{Data: []byte("deferred")})

	s.NoError(root.ApplySpeculativeTransition(context.Background()))
	s.Empty(s.nodeBackend.TasksByCategory)

	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Len(s.nodeBackend.TasksByCategory[tasks.CategoryTransfer], 1)
}

func (s *nodeSuite) TestApplySpeculativeTransition_RejectsUnregisteredTask() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	logger, ok := s.logger.(*testlogger.TestLogger)
	s.True(ok)
	logger.Expect(testlogger.Error, "task type for goType is not registered")

	ctx := context.Background()
	mutableContext := NewMutableContext(ctx, root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	mutableContext.AddTask(component, TaskAttributes{}, &struct{}{})

	err = root.ApplySpeculativeTransition(ctx)
	internalErr, ok := errors.AsType[*serviceerror.Internal](err)
	s.True(ok, "expected an internal error, got %v", err)
	s.ErrorContains(internalErr, "task type for goType is not registered: *struct {}")
}

func (n *Node) takeDueSpeculativeTasks(now time.Time, maxSideEffectTasks int) ([]SpeculativeTask, error) {
	due, err := n.dueSpeculativeTasks(now)
	if err != nil {
		return nil, err
	}
	return n.takeSpeculativeTasks(due, maxSideEffectTasks)
}

func (s *nodeSuite) TestTakeDueSpeculativeTasks_RemovesDueOnly() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.allowSpeculativeTaskValidation()
	now := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	mutableContext.AddTask(component, TaskAttributes{}, &TestSideEffectTask{Data: []byte("now")})
	mutableContext.AddTask(component, TaskAttributes{ScheduledTime: now.Add(time.Minute)}, &TestPureTask{Data: []byte("later")})
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	due, err := root.takeDueSpeculativeTasks(now, 0)
	s.NoError(err)
	s.Len(due, 1)
	s.Equal([]byte("now"), due[0].task.(*TestSideEffectTask).Data)
	s.False(due[0].isPure)
	s.Same(root, due[0].node)

	next, ok := root.nextSpeculativeTaskTime()
	s.True(ok)
	s.Equal(now.Add(time.Minute), next)

	due, err = root.takeDueSpeculativeTasks(now.Add(time.Minute), 0)
	s.NoError(err)
	s.Len(due, 1)
	s.True(due[0].isPure)
	s.Empty(root.newTasks)

	_, ok = root.nextSpeculativeTaskTime()
	s.False(ok)
}

func (s *nodeSuite) TestTakeDueSpeculativeTasks_DropsDeletedComponent() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)
	subComponent1 := testComponent.SubComponent1.Get(mutableContext)
	mutableContext.AddTask(subComponent1, TaskAttributes{}, &TestSideEffectTask{Data: []byte("deleted")})
	testComponent.SubComponent1 = NewEmptyField[*TestSubComponent1]()
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	due, err := root.takeDueSpeculativeTasks(time.Now(), 0)
	s.NoError(err)
	s.Empty(due)
	s.NotContains(root.newTasks, subComponent1)
}

func (s *nodeSuite) TestTakeDueSpeculativeTasks_TakesChildTasks() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.allowSpeculativeTaskValidation()

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	subComponent11 := component.(*TestComponent).SubComponent1.Get(mutableContext).SubComponent11.Get(mutableContext)
	mutableContext.AddTask(subComponent11, TaskAttributes{}, &TestSideEffectTask{Data: []byte("child")})
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	due, err := root.takeDueSpeculativeTasks(time.Now(), 0)
	s.NoError(err)
	s.Len(due, 1)
	s.Equal([]byte("child"), due[0].task.(*TestSideEffectTask).Data)
	s.Same(root.valueToNode[subComponent11], due[0].node)
	s.Empty(root.newTasks)
}

func (s *nodeSuite) TestTakeDueSpeculativeTasks_DropsReplacedComponentTasks() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.allowSpeculativeTaskValidation()

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)
	oldSubComponent1 := testComponent.SubComponent1.Get(mutableContext)
	now := time.Now()
	mutableContext.AddTask(oldSubComponent1, TaskAttributes{ScheduledTime: now.Add(time.Minute)}, &TestPureTask{Data: []byte("old")})
	// Replacing the component in place detaches the old one, so its tasks must not run.
	testComponent.SubComponent1 = NewComponentField(mutableContext, &TestSubComponent1{
		SubComponent1Data: &protoMessageType{CreateRequestId: "new"},
	})
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	_, ok := root.nextSpeculativeTaskTime()
	s.False(ok)
	due, err := root.takeDueSpeculativeTasks(now.Add(time.Hour), 0)
	s.NoError(err)
	s.Empty(due)
	s.Empty(root.newTasks)
}

func (s *nodeSuite) TestTakeDueSpeculativeTasks_RootNotOptedIn() {
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 1 }
	s.nodeBackend.HandleGetCurrentVersion = func() int64 { return 1 }
	var nilSerializedNodes map[string]*persistencespb.ChasmNode
	root, err := s.newTestTree(nilSerializedNodes)
	s.NoError(err)
	s.NoError(root.SetRootComponent(&TestTimeSkippingImplComponent{
		ComponentData: &protoMessageType{CreateRequestId: "not-opted-in"},
	}))
	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.nodeBackend.TasksByCategory = nil

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	mutableContext.AddTask(component, TaskAttributes{}, &TestSideEffectTask{Data: []byte("not-opted-in")})
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	due, err := root.takeDueSpeculativeTasks(time.Now(), 0)
	s.NoError(err)
	s.Empty(due)
	_, ok := root.nextSpeculativeTaskTime()
	s.False(ok)

	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Len(s.nodeBackend.TasksByCategory[tasks.CategoryTransfer], 1)
}

func (s *nodeSuite) TestTakeDueSpeculativeTasks_Singleton() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.allowSpeculativeTaskValidation()

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	mutableContext.AddTask(component, TaskAttributes{}, &TestSingletonReplaceSideEffectTask{Data: []byte("replace-first")})
	mutableContext.AddTask(component, TaskAttributes{}, &TestSingletonReplaceSideEffectTask{Data: []byte("replace-second")})
	mutableContext.AddTask(component, TaskAttributes{}, &TestSingletonIgnoreSideEffectTask{Data: []byte("ignore-first")})
	mutableContext.AddTask(component, TaskAttributes{}, &TestSingletonIgnoreSideEffectTask{Data: []byte("ignore-second")})
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	due, err := root.takeDueSpeculativeTasks(time.Now(), 0)
	s.NoError(err)
	s.Len(due, 2)
	s.Equal([]byte("replace-second"), due[0].task.(*TestSingletonReplaceSideEffectTask).Data)
	s.Equal([]byte("ignore-first"), due[1].task.(*TestSingletonIgnoreSideEffectTask).Data)
}

func (s *nodeSuite) TestSpeculativeSingletonReplacesPersistedTasks() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.allowSpeculativeTaskValidation()
	s.testLibrary.mockSingletonReplacePureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()
	s.nodeBackend.HandleChasmSkipPersistenceEnabled = func() bool { return true }
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	nextPureTime := now.Add(time.Hour)

	mutableCtx := NewMutableContext(ctx, root)
	component, err := root.Component(mutableCtx, ComponentRef{})
	s.NoError(err)
	mutableCtx.AddTask(component, TaskAttributes{ScheduledTime: now}, &TestSingletonReplacePureTask{})
	mutableCtx.AddTask(component, TaskAttributes{ScheduledTime: nextPureTime}, &TestPureTask{})
	mutableCtx.AddTask(component, TaskAttributes{}, &TestSingletonReplaceSideEffectTask{})
	_, err = root.CloseTransaction(ctx, true)
	s.NoError(err)
	s.Require().Len(s.nodeBackend.TasksByCategory[tasks.CategoryTimer], 1)
	s.nodeBackend.TasksByCategory = nil
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 3 }

	mutableCtx = NewMutableContext(ctx, root)
	component, err = root.Component(mutableCtx, ComponentRef{})
	s.NoError(err)
	replacementPure := &TestSingletonReplacePureTask{Data: []byte("next pure task")}
	replacementSideEffect := &TestSingletonReplaceSideEffectTask{Data: []byte("next side effect")}
	mutableCtx.AddTask(component, TaskAttributes{ScheduledTime: now}, replacementPure)
	mutableCtx.AddTask(component, TaskAttributes{}, replacementSideEffect)
	s.NoError(root.ApplySpeculativeTransition(ctx))

	s.Empty(s.nodeBackend.TasksByCategory)

	due, err := root.takeDueSpeculativeTasks(now, 0)
	s.NoError(err)
	s.Require().Len(due, 2)
	s.ProtoEqual(replacementSideEffect, due[0].task.(*TestSingletonReplaceSideEffectTask))
	s.Same(replacementPure, due[1].task)

	// The old pure timer sees no due logical task, even after the replacement leaves newTasks.
	s.NoError(root.EachPureTask(now, func(NodePureTask, TaskAttributes, any) (bool, error) {
		s.FailNow("superseded pure task reached its executor")
		return false, nil
	}))

	mutation, err := root.CloseTransaction(ctx, true)
	s.NoError(err)
	componentAttr := mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Require().Len(componentAttr.GetPureTasks(), 1)
	s.Equal(testPureTaskTypeID, componentAttr.GetPureTasks()[0].GetTypeId())
	s.Empty(componentAttr.GetSideEffectTasks())

	s.Require().Len(s.nodeBackend.TasksByCategory[tasks.CategoryTimer], 1)
	s.Equal(nextPureTime, s.nodeBackend.TasksByCategory[tasks.CategoryTimer][0].GetVisibilityTime())
}

func (s *nodeSuite) TestInvalidSpeculativeSingletonReplacementKeepsPersistedTask() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.allowSpeculativeTaskValidation()
	ctx := context.Background()
	mutableCtx := NewMutableContext(ctx, root)
	component, err := root.Component(mutableCtx, ComponentRef{})
	s.NoError(err)
	mutableCtx.AddTask(component, TaskAttributes{}, &TestSingletonReplaceSideEffectTask{Data: []byte("old")})
	_, err = root.CloseTransaction(ctx, true)
	s.NoError(err)
	persisted := root.serializedNode.GetMetadata().GetComponentAttributes().GetSideEffectTasks()
	s.Require().Len(persisted, 1)
	oldTask := common.CloneProto(persisted[0])

	tl, ok := s.logger.(*testlogger.TestLogger)
	s.Require().True(ok)
	tl.Expect(testlogger.Error, "task attributes cannot have both destination and scheduled specified")
	mutableCtx = NewMutableContext(ctx, root)
	component, err = root.Component(mutableCtx, ComponentRef{})
	s.NoError(err)
	mutableCtx.AddTask(component, TaskAttributes{
		ScheduledTime: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Destination:   "outbound",
	}, &TestSingletonReplaceSideEffectTask{Data: []byte("replacement")})
	var internalErr *serviceerror.Internal
	s.ErrorAs(root.ApplySpeculativeTransition(ctx), &internalErr)

	persisted = root.serializedNode.GetMetadata().GetComponentAttributes().GetSideEffectTasks()
	s.Require().Len(persisted, 1)
	s.ProtoEqual(oldTask, persisted[0])
}

func (s *nodeSuite) TestSpeculativeSingletonIgnoresNewTaskWhilePersistedTaskIsValid() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	oldValid := true
	s.testLibrary.mockSingletonIgnoreSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ Context, _ any, _ TaskInvocation, task *TestSingletonIgnoreSideEffectTask) (bool, error) {
			return string(task.Data) != "old" || oldValid, nil
		}).AnyTimes()
	ctx := context.Background()
	mutableCtx := NewMutableContext(ctx, root)
	component, err := root.Component(mutableCtx, ComponentRef{})
	s.NoError(err)
	mutableCtx.AddTask(component, TaskAttributes{}, &TestSingletonIgnoreSideEffectTask{Data: []byte("old")})
	_, err = root.CloseTransaction(ctx, true)
	s.NoError(err)

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	replacement := &TestSingletonIgnoreSideEffectTask{Data: []byte("new")}
	s.addSpeculativeTasks(root, replacement)
	due, err := root.takeDueSpeculativeTasks(now, 0)
	s.NoError(err)
	s.Empty(due)
	s.Len(root.serializedNode.GetMetadata().GetComponentAttributes().GetSideEffectTasks(), 1)

	oldValid = false
	s.addSpeculativeTasks(root, replacement)
	due, err = root.takeDueSpeculativeTasks(now, 0)
	s.NoError(err)
	s.Require().Len(due, 1)
	s.ProtoEqual(replacement, due[0].task.(*TestSingletonIgnoreSideEffectTask))
	s.Empty(root.serializedNode.GetMetadata().GetComponentAttributes().GetSideEffectTasks())
}

// allowSpeculativeTaskValidation accepts every task that ApplySpeculativeTransition validates.
func (s *nodeSuite) allowSpeculativeTaskValidation() {
	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()
	s.testLibrary.mockSingletonReplaceSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()
	s.testLibrary.mockSingletonIgnoreSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()
}

// addSpeculativeTasks adds tasks to the root component in one speculative transition.
func (s *nodeSuite) addSpeculativeTasks(root *Node, newTasks ...any) {
	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	for _, task := range newTasks {
		mutableContext.AddTask(component, TaskAttributes{}, task)
	}
	s.NoError(root.ApplySpeculativeTransition(context.Background()))
}

func (s *nodeSuite) TestApplySpeculativeTransition_InvalidReplaceTaskKeepsEarlier() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.testLibrary.mockSingletonReplaceSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ Context, _ any, _ TaskInvocation, task *TestSingletonReplaceSideEffectTask) (bool, error) {
			return string(task.Data) == "valid", nil
		}).AnyTimes()

	s.addSpeculativeTasks(root, &TestSingletonReplaceSideEffectTask{Data: []byte("valid")})
	s.addSpeculativeTasks(root, &TestSingletonReplaceSideEffectTask{Data: []byte("invalid")})

	due, err := root.takeDueSpeculativeTasks(time.Now(), 0)
	s.NoError(err)
	s.Require().Len(due, 1)
	s.Equal([]byte("valid"), due[0].task.(*TestSingletonReplaceSideEffectTask).Data)
}

func (s *nodeSuite) TestApplySpeculativeTransition_InvalidIgnoreTaskKeepsLater() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.testLibrary.mockSingletonIgnoreSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ Context, _ any, _ TaskInvocation, task *TestSingletonIgnoreSideEffectTask) (bool, error) {
			return string(task.Data) == "valid", nil
		}).AnyTimes()

	s.addSpeculativeTasks(root,
		&TestSingletonIgnoreSideEffectTask{Data: []byte("invalid")},
		&TestSingletonIgnoreSideEffectTask{Data: []byte("valid")},
	)

	due, err := root.takeDueSpeculativeTasks(time.Now(), 0)
	s.NoError(err)
	s.Require().Len(due, 1)
	s.Equal([]byte("valid"), due[0].task.(*TestSingletonIgnoreSideEffectTask).Data)
}

func (s *nodeSuite) TestApplySpeculativeTransition_ReplacedTaskStaysReplaced() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	replacementValid := true
	s.testLibrary.mockSingletonReplaceSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ Context, _ any, _ TaskInvocation, task *TestSingletonReplaceSideEffectTask) (bool, error) {
			return string(task.Data) == "replaced" || replacementValid, nil
		}).AnyTimes()

	s.addSpeculativeTasks(root, &TestSingletonReplaceSideEffectTask{Data: []byte("replaced")})
	s.addSpeculativeTasks(root, &TestSingletonReplaceSideEffectTask{Data: []byte("replacement")})
	// A later transition invalidates the replacement. The replaced task must not come back.
	replacementValid = false
	s.addSpeculativeTasks(root)

	due, err := root.takeDueSpeculativeTasks(time.Now(), 0)
	s.NoError(err)
	s.Empty(due)
}

func (s *nodeSuite) TestRequeueSpeculativeTask_ReplacedComponent() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)
	now := time.Now()
	task := s.takeOneSpeculativeSideEffectTask(root, testComponent.SubComponent1.Get(mutableContext), now)

	mutableContext = NewMutableContext(context.Background(), root)
	component, err = root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	component.(*TestComponent).SubComponent1 = NewComponentField(mutableContext, &TestSubComponent1{
		SubComponent1Data: &protoMessageType{CreateRequestId: "new"},
	})
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	s.False(root.RequeueSpeculativeTask(task, now.Add(time.Second)))
	s.Empty(root.newTasks)
}

func (s *nodeSuite) TestRequeueSpeculativeTask_DurableReplacementWins() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.allowSpeculativeTaskValidation()
	ctx := context.Background()
	now := s.timeSource.Now()
	s.addSpeculativeTasks(root, &TestSingletonReplaceSideEffectTask{Data: []byte("old")})
	due, err := root.takeDueSpeculativeTasks(now, 0)
	s.Require().NoError(err)
	s.Require().Len(due, 1)

	// A normal update persists a replacement while the old handler is running.
	mutableCtx := NewMutableContext(ctx, root)
	component, err := root.Component(mutableCtx, ComponentRef{})
	s.Require().NoError(err)
	mutableCtx.AddTask(component, TaskAttributes{}, &TestSingletonReplaceSideEffectTask{Data: []byte("new")})
	_, err = root.CloseTransaction(ctx, true)
	s.Require().NoError(err)
	s.False(root.RequeueSpeculativeTask(due[0], now))
	s.Empty(root.newTasks)
}

func (s *nodeSuite) TestRequeueSpeculativeTask_NewerSingletonWins() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.testLibrary.mockSingletonReplaceSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()

	s.addSpeculativeTasks(root, &TestSingletonReplaceSideEffectTask{Data: []byte("older")})
	due, err := root.takeDueSpeculativeTasks(time.Now(), 0)
	s.NoError(err)
	s.Require().Len(due, 1)

	s.addSpeculativeTasks(root, &TestSingletonReplaceSideEffectTask{Data: []byte("newer")})
	s.False(root.RequeueSpeculativeTask(due[0], time.Time{}))

	due, err = root.takeDueSpeculativeTasks(time.Now(), 0)
	s.NoError(err)
	s.Require().Len(due, 1)
	s.Equal([]byte("newer"), due[0].task.(*TestSingletonReplaceSideEffectTask).Data)
}

func (s *nodeSuite) TestComponent_InMemoryRef_SameNode() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	subComponent1 := component.(*TestComponent).SubComponent1.Get(mutableContext)
	node := root.valueToNode[subComponent1]
	ref := ComponentRef{componentPath: node.path(), inMemoryNode: node}

	resolved, err := root.Component(NewContext(context.Background(), root), ref)
	s.NoError(err)
	s.Same(subComponent1, resolved)
}

func (s *nodeSuite) TestComponent_InMemoryRef_Recreated() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)
	node := root.valueToNode[testComponent.SubComponent1.Get(mutableContext)]
	ref := ComponentRef{componentPath: node.path(), inMemoryNode: node}

	testComponent.SubComponent1 = NewEmptyField[*TestSubComponent1]()
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	mutableContext = NewMutableContext(context.Background(), root)
	component, err = root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	component.(*TestComponent).SubComponent1 = NewComponentField(mutableContext, &TestSubComponent1{
		SubComponent1Data: &protoMessageType{CreateRequestId: "recreated"},
	})
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	recreatedNode, ok := root.findNode(ref.componentPath)
	s.True(ok)
	s.NotSame(node, recreatedNode)

	_, err = root.Component(NewContext(context.Background(), root), ref)
	s.ErrorIs(err, errComponentNotFound)
}

func (s *nodeSuite) takeOneSpeculativeSideEffectTask(
	root *Node,
	component Component,
	now time.Time,
) SpeculativeTask {
	mutableContext := NewMutableContext(context.Background(), root)
	mutableContext.AddTask(component, TaskAttributes{Destination: "destination"}, &TestSideEffectTask{Data: []byte("speculative")})
	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	s.NoError(root.ApplySpeculativeTransition(context.Background()))
	due, err := root.takeDueSpeculativeTasks(now, 0)
	s.NoError(err)
	s.Require().Len(due, 1)
	return due[0]
}

func (s *nodeSuite) TestExecuteSpeculativeSideEffectTask_InMemoryRef() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	subComponent1 := component.(*TestComponent).SubComponent1.Get(mutableContext)
	task := s.takeOneSpeculativeSideEffectTask(root, subComponent1, time.Now())

	executionKey := ExecutionKey{NamespaceID: "ns", BusinessID: "id", RunID: "run"}
	validated := false
	validate := func(NodeBackend, Context, Component) error {
		validated = true
		return nil
	}
	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Execute(gomock.Any(), gomock.Any(), gomock.Eq(TaskAttributes{Destination: "destination"}), gomock.Any()).
		DoAndReturn(func(_ context.Context, ref ComponentRef, _ TaskAttributes, task *TestSideEffectTask) error {
			s.Equal(executionKey, ref.ExecutionKey)
			s.Equal(root.ArchetypeID(), ref.archetypeID)
			s.Equal([]string{"SubComponent1"}, ref.componentPath)
			s.Same(root.valueToNode[subComponent1], ref.inMemoryNode)
			encoded, err := ref.Serialize(s.registry)
			s.ErrorContains(err, "cannot serialize an in-memory CHASM task reference")
			s.Empty(encoded)
			s.Nil(ref.componentInitialVT)
			s.Nil(ref.executionLastUpdateVT)
			s.Equal([]byte("speculative"), task.Data)

			resolved, err := root.Component(NewContext(context.Background(), root), ref)
			s.NoError(err)
			s.Same(subComponent1, resolved)
			return nil
		}).Times(1)

	ctx := NewEngineContext(context.Background(), NewMockEngine(s.controller))
	s.NoError(root.ExecuteSpeculativeSideEffectTask(ctx, executionKey, task, validate))
	s.True(validated)
}

func (s *nodeSuite) TestSpeculativeSideEffectTask_PayloadSnapshot() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.allowSpeculativeTaskValidation()
	input := &TestSideEffectTask{Data: []byte("A")}
	s.addSpeculativeTasks(root, input)
	now := s.timeSource.Now()
	due, err := root.takeDueSpeculativeTasks(now, 1)
	s.Require().NoError(err)
	s.Require().Len(due, 1)
	input.Data[0] = 'B'

	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Execute(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ ComponentRef, _ TaskAttributes, payload *TestSideEffectTask) error {
			s.Same(due[0].task, payload)
			s.Equal("A", string(payload.Data))
			payload.Data[0] = 'C'
			return errors.New("retry")
		})
	ctx := NewEngineContext(context.Background(), NewMockEngine(s.controller))
	err = root.ExecuteSpeculativeSideEffectTask(ctx, ExecutionKey{}, due[0], nil)
	s.Require().ErrorContains(err, "retry")
	s.Equal("B", string(input.Data))
	s.Require().True(root.RequeueSpeculativeTask(due[0], now))
	retry, err := root.takeDueSpeculativeTasks(now, 1)
	s.Require().NoError(err)
	s.Require().Len(retry, 1)
	s.Equal("A", string(retry[0].task.(*TestSideEffectTask).Data))
}

func (s *nodeSuite) TestExecuteSpeculativeSideEffectTask_ArchetypeIDFromTake() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	task := s.takeOneSpeculativeSideEffectTask(root, component, time.Now())
	takenArchetypeID := root.ArchetypeID()

	// The handler runs without the execution lock, so a locked writer may replace the root node.
	replacedRoot := common.CloneProto(root.serializedNode)
	replacedRoot.GetMetadata().GetComponentAttributes().TypeId = takenArchetypeID + 1
	root.serializedNode = replacedRoot

	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Execute(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, ref ComponentRef, _ TaskAttributes, _ *TestSideEffectTask) error {
			s.Equal(takenArchetypeID, ref.archetypeID)
			return nil
		}).Times(1)

	ctx := NewEngineContext(context.Background(), NewMockEngine(s.controller))
	s.NoError(root.ExecuteSpeculativeSideEffectTask(ctx, ExecutionKey{}, task,
		func(NodeBackend, Context, Component) error { return nil }))
}

func (s *nodeSuite) TestSpeculativeSideEffectTask_ValidationAttempts() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	now := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	var attempts []int
	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ Context, _ any, invocation TaskInvocation, _ *TestSideEffectTask) (bool, error) {
			attempts = append(attempts, invocation.Attempt)
			return true, nil
		}).AnyTimes()
	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Execute(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, ref ComponentRef, _ TaskAttributes, _ *TestSideEffectTask) error {
			_, err := root.Component(NewContext(ctx, root), ref)
			return err
		}).Times(2)

	executionKey := ExecutionKey{NamespaceID: "ns", BusinessID: "id", RunID: "run"}
	validate := func(NodeBackend, Context, Component) error { return nil }
	ctx := NewEngineContext(context.Background(), NewMockEngine(s.controller))
	runDueTask := func() SpeculativeTask {
		due, err := root.takeDueSpeculativeTasks(now, 0)
		s.NoError(err)
		s.Require().Len(due, 1)
		s.NoError(root.ExecuteSpeculativeSideEffectTask(ctx, executionKey, due[0], validate))
		return due[0]
	}

	s.addSpeculativeTasks(root, &TestSideEffectTask{})
	task := runDueTask()
	s.True(root.RequeueSpeculativeTask(task, now))
	s.addSpeculativeTasks(root)
	runDueTask()

	// Validation when a transition is applied reports 0; runs report 1 and then 2.
	s.Equal([]int{0, 1, 0, 2}, attempts)
}

func (s *nodeSuite) TestRequeueSpeculativeTask_RetryOnceThenDrop() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	now := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	task := s.takeOneSpeculativeSideEffectTask(root, component, now)

	s.True(root.RequeueSpeculativeTask(task, now.Add(time.Second)))
	next, ok := root.nextSpeculativeTaskTime()
	s.True(ok)
	s.Equal(now.Add(time.Second), next)

	due, err := root.takeDueSpeculativeTasks(now, 0)
	s.NoError(err)
	s.Empty(due)

	due, err = root.takeDueSpeculativeTasks(now.Add(time.Second), 0)
	s.NoError(err)
	s.Require().Len(due, 1)
	s.Equal(1, due[0].attempt)
	s.Equal(TaskAttributes{Destination: "destination"}, due[0].attributes)

	s.False(root.RequeueSpeculativeTask(due[0], now.Add(2*time.Second)))
	s.Empty(root.newTasks)
}

func (s *nodeSuite) TestDeferSpeculativeTask_PreservesHandlerAttempts() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	now := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	component, err := root.Component(NewMutableContext(context.Background(), root), ComponentRef{})
	s.Require().NoError(err)
	task := s.takeOneSpeculativeSideEffectTask(root, component, now)

	take := func() SpeculativeTask {
		due, err := root.takeDueSpeculativeTasks(now, 0)
		s.Require().NoError(err)
		s.Require().Len(due, 1)
		return due[0]
	}
	deferAndTake := func(task SpeculativeTask) SpeculativeTask {
		s.Require().True(root.DeferSpeculativeTask(task, now.Add(time.Second)))
		due, err := root.takeDueSpeculativeTasks(now, 0)
		s.Require().NoError(err)
		s.Empty(due)
		now = now.Add(time.Second)
		return take()
	}

	task.BreakerRejections = 2
	first := deferAndTake(task)
	s.Equal(2, first.BreakerRejections)
	s.Equal(0, first.attempt)
	s.Require().True(root.RequeueSpeculativeTask(first, now))
	last := deferAndTake(take())
	s.Zero(last.BreakerRejections)
	s.Equal(1, last.attempt)
	s.False(root.RequeueSpeculativeTask(last, now))
	s.Empty(root.newTasks)
}

func (s *nodeSuite) TestRequeueSpeculativeTask_ComponentGone() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)
	task := s.takeOneSpeculativeSideEffectTask(root, testComponent.SubComponent1.Get(mutableContext), time.Now())

	mutableContext = NewMutableContext(context.Background(), root)
	component, err = root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	component.(*TestComponent).SubComponent1 = NewEmptyField[*TestSubComponent1]()
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	s.False(root.RequeueSpeculativeTask(task, time.Now()))
	s.Empty(root.newTasks)
}

func (s *nodeSuite) TestRunMemoryWakeup_RunsPureReturnsSideEffect() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	now := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	s.nodeBackend.HandleNow = func() time.Time { return now }

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	mutableContext.AddTask(component, TaskAttributes{ScheduledTime: now}, &TestPureTask{Data: []byte("pure")})
	mutableContext.AddTask(component, TaskAttributes{}, &TestSideEffectTask{Data: []byte("side-effect")})
	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(2)

	// A scheduled pure task is validated when its transition is applied, before it runs, and after,
	// to check it invalidated itself.
	gomock.InOrder(
		s.testLibrary.mockPureTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil),
		s.testLibrary.mockPureTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil),
		s.testLibrary.mockPureTaskHandler.EXPECT().
			Execute(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ MutableContext, c any, _ TaskAttributes, _ *TestPureTask) error {
				c.(*TestComponent).ComponentData = &protoMessageType{CreateRequestId: "pure-ran"}
				return nil
			}),
		s.testLibrary.mockPureTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(false, nil),
	)
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	result, err := root.RunMemoryWakeup(context.Background(), now, 0)
	s.NoError(err)
	s.Equal(TransitionDecision{NotifyPollers: true}, result.Decision)
	s.Require().Len(result.SideEffectTasks, 1)
	s.Equal([]byte("side-effect"), result.SideEffectTasks[0].task.(*TestSideEffectTask).Data)
	s.Equal("pure-ran", component.(*TestComponent).ComponentData.GetCreateRequestId())
	s.Empty(root.newTasks)

	// Nothing is left to run.
	result, err = root.RunMemoryWakeup(context.Background(), now, 0)
	s.NoError(err)
	s.Equal(MemoryWakeupResult{}, result)
}

func (s *nodeSuite) TestRunMemoryWakeup_PureTaskForcesDurableSideEffect() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	now := s.timeSource.Now()
	ctx := s.T().Context()
	mutableCtx := NewMutableContext(ctx, root)
	component, err := root.Component(mutableCtx, ComponentRef{})
	s.Require().NoError(err)
	mutableCtx.AddTask(component, TaskAttributes{ScheduledTime: now}, &TestPureTask{})
	mutableCtx.AddTask(component, TaskAttributes{Destination: "endpoint"}, &TestSideEffectTask{})
	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()
	ran := false
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(Context, any, TaskInvocation, *TestPureTask) (bool, error) { return !ran, nil }).AnyTimes()
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Execute(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx MutableContext, c any, _ TaskAttributes, _ *TestPureTask) error {
			ran = true
			c.(*TestComponent).Complete(ctx)
			return nil
		})
	s.Require().NoError(root.ApplySpeculativeTransition(ctx))
	result, err := root.RunMemoryWakeup(ctx, now, 1)
	s.Require().NoError(err)
	s.True(result.Decision.PersistNow)
	s.Empty(result.SideEffectTasks)
	s.nodeBackend.TasksByCategory = nil
	_, err = root.CloseTransaction(ctx, true)
	s.Require().NoError(err)
	s.Len(s.nodeBackend.TasksByCategory[tasks.CategoryOutbound], 1)
}

func (s *nodeSuite) TestRunMemoryWakeup_LimitsSideEffectTasks() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.allowSpeculativeTaskValidation()
	now := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	s.nodeBackend.HandleNow = func() time.Time { return now }
	scheduled := s.recordMemoryTimers()

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	for _, ago := range []time.Duration{time.Second, 3 * time.Second, 2 * time.Second} {
		mutableContext.AddTask(component, TaskAttributes{ScheduledTime: now.Add(-ago)}, &TestSideEffectTask{Data: []byte(ago.String())})
	}
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	taskData := func(result MemoryWakeupResult) []string {
		var data []string
		for _, task := range result.SideEffectTasks {
			data = append(data, string(task.task.(*TestSideEffectTask).Data))
		}
		return data
	}

	result, err := root.RunMemoryWakeup(context.Background(), now, 2)
	s.NoError(err)
	s.Equal(TransitionDecision{}, result.Decision)
	s.Equal([]string{"3s", "2s"}, taskData(result))

	// The task left behind gets another wake-up.
	s.NoError(root.ScheduleMemoryWakeup())
	s.Equal([]time.Time{now.Add(-3 * time.Second), now.Add(-time.Second)}, *scheduled)

	result, err = root.RunMemoryWakeup(context.Background(), now, 2)
	s.NoError(err)
	s.Equal([]string{"1s"}, taskData(result))
	s.Empty(root.newTasks)
}

func (s *nodeSuite) enableSpeculativeTasks() {
	s.setSpeculativeOptions(func(*namespace.Namespace) SpeculativeOptions {
		return SpeculativeOptions{EnableTasks: true}
	})
}

func (s *nodeSuite) TestMemoryWakeup_SpeculativeTasksAndAutoPersist() {
	s.setSpeculativeOptions(func(*namespace.Namespace) SpeculativeOptions {
		return SpeculativeOptions{
			EnableTasks: true,
			AutoPersist: AutoPersistOptions{MaxUnpersistedDuration: time.Minute},
		}
	})
	root, _ := s.cleanTestComponentTree()
	s.allowSpeculativeTaskValidation()
	start := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	s.timeSource.Update(start)

	scheduled := s.recordMemoryTimers()
	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	mutableContext.AddTask(component, TaskAttributes{ScheduledTime: start.Add(time.Hour)}, &TestSideEffectTask{})
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	persistAt := start.Add(time.Minute + autoPersistWakeupBuffer)
	s.Equal([]time.Time{persistAt}, *scheduled)
	result, err := root.RunMemoryWakeup(context.Background(), start.Add(time.Hour), 0)
	s.NoError(err)
	s.True(result.Decision.PersistNow)
	s.Empty(result.SideEffectTasks)
	s.Len(root.newTasks[component], 1)
}

func (s *nodeSuite) TestRunMemoryWakeup_RunsScheduledPureWhenDue() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	now := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	s.timeSource.Update(now)
	scheduled := s.recordMemoryTimers()
	due := now.Add(time.Minute)

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	mutableContext.AddTask(component, TaskAttributes{ScheduledTime: due}, &TestPureTask{Data: []byte("pure")})

	// A scheduled pure task is validated when its transition is applied, before it runs, and after,
	// to check it invalidated itself.
	gomock.InOrder(
		s.testLibrary.mockPureTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil),
		s.testLibrary.mockPureTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil),
		s.testLibrary.mockPureTaskHandler.EXPECT().
			Execute(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ MutableContext, c any, _ TaskAttributes, _ *TestPureTask) error {
				c.(*TestComponent).ComponentData = &protoMessageType{CreateRequestId: "pure-ran"}
				return nil
			}),
		s.testLibrary.mockPureTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(false, nil),
	)
	s.NoError(root.ApplySpeculativeTransition(context.Background()))
	s.Equal([]time.Time{due}, *scheduled)

	result, err := root.RunMemoryWakeup(context.Background(), now, 0)
	s.NoError(err)
	s.Equal(MemoryWakeupResult{}, result)

	s.timeSource.Update(due)
	result, err = root.RunMemoryWakeup(context.Background(), due, 0)
	s.NoError(err)
	s.Equal(TransitionDecision{NotifyPollers: true}, result.Decision)
	s.Equal("pure-ran", component.(*TestComponent).ComponentData.GetCreateRequestId())
	_, hasWakeup := root.nextMemoryWakeupTime()
	s.False(hasWakeup)
}

func (s *nodeSuite) TestSpeculativePureSingletonReplacesPersistedTask() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.testLibrary.mockSingletonReplacePureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()
	s.nodeBackend.HandleChasmSkipPersistenceEnabled = func() bool { return true }
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	nextPureTime := now.Add(time.Hour)

	mutableCtx := NewMutableContext(ctx, root)
	component, err := root.Component(mutableCtx, ComponentRef{})
	s.NoError(err)
	mutableCtx.AddTask(component, TaskAttributes{ScheduledTime: now}, &TestSingletonReplacePureTask{})
	mutableCtx.AddTask(component, TaskAttributes{ScheduledTime: nextPureTime}, &TestPureTask{})
	_, err = root.CloseTransaction(ctx, true)
	s.NoError(err)
	s.Require().Len(s.nodeBackend.TasksByCategory[tasks.CategoryTimer], 1)
	s.nodeBackend.TasksByCategory = nil
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 3 }

	mutableCtx = NewMutableContext(ctx, root)
	component, err = root.Component(mutableCtx, ComponentRef{})
	s.NoError(err)
	replacement := &TestSingletonReplacePureTask{Data: []byte("next pure task")}
	mutableCtx.AddTask(component, TaskAttributes{ScheduledTime: now}, replacement)
	s.NoError(root.ApplySpeculativeTransition(ctx))
	s.Empty(s.nodeBackend.TasksByCategory)

	due, err := root.takeDueSpeculativeTasks(now, 0)
	s.NoError(err)
	s.Require().Len(due, 1)
	s.Same(replacement, due[0].task)

	s.NoError(root.EachPureTask(now, func(NodePureTask, TaskAttributes, any) (bool, error) {
		s.FailNow("superseded pure task reached its executor")
		return false, nil
	}))
	mutation, err := root.CloseTransaction(ctx, true)
	s.NoError(err)
	componentAttr := mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Require().Len(componentAttr.GetPureTasks(), 1)
	s.Equal(testPureTaskTypeID, componentAttr.GetPureTasks()[0].GetTypeId())
	s.Require().Len(s.nodeBackend.TasksByCategory[tasks.CategoryTimer], 1)
	s.Equal(nextPureTime, s.nodeBackend.TasksByCategory[tasks.CategoryTimer][0].GetVisibilityTime())
}

func (s *nodeSuite) TestInvalidSpeculativePureSingletonReplacementKeepsPersistedTask() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	s.testLibrary.mockSingletonReplacePureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	mutableCtx := NewMutableContext(ctx, root)
	component, err := root.Component(mutableCtx, ComponentRef{})
	s.NoError(err)
	mutableCtx.AddTask(component, TaskAttributes{ScheduledTime: now}, &TestSingletonReplacePureTask{Data: []byte("old")})
	_, err = root.CloseTransaction(ctx, true)
	s.NoError(err)
	persisted := root.serializedNode.GetMetadata().GetComponentAttributes().GetPureTasks()
	s.Require().Len(persisted, 1)
	oldTask := common.CloneProto(persisted[0])

	tl, ok := s.logger.(*testlogger.TestLogger)
	s.Require().True(ok)
	tl.Expect(testlogger.Error, "task attributes cannot have both destination and scheduled specified")
	mutableCtx = NewMutableContext(ctx, root)
	component, err = root.Component(mutableCtx, ComponentRef{})
	s.NoError(err)
	mutableCtx.AddTask(component, TaskAttributes{
		ScheduledTime: now,
		Destination:   "outbound",
	}, &TestSingletonReplacePureTask{Data: []byte("replacement")})
	var internalErr *serviceerror.Internal
	s.ErrorAs(root.ApplySpeculativeTransition(ctx), &internalErr)

	persisted = root.serializedNode.GetMetadata().GetComponentAttributes().GetPureTasks()
	s.Require().Len(persisted, 1)
	s.ProtoEqual(oldTask, persisted[0])
}

func (s *nodeSuite) TestSpeculativePureSingletonIgnoresNewTaskWhilePersistedTaskIsValid() {
	s.enableSpeculativeTasks()
	root, _ := s.cleanTestComponentTree()
	oldValid := true
	s.testLibrary.mockSingletonIgnorePureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ Context, _ any, _ TaskInvocation, task *TestSingletonIgnorePureTask) (bool, error) {
			return string(task.Data) != "old" || oldValid, nil
		}).AnyTimes()
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	addTask := func(task *TestSingletonIgnorePureTask) {
		mutableCtx := NewMutableContext(ctx, root)
		component, err := root.Component(mutableCtx, ComponentRef{})
		s.NoError(err)
		mutableCtx.AddTask(component, TaskAttributes{ScheduledTime: now}, task)
	}
	addTask(&TestSingletonIgnorePureTask{Data: []byte("old")})
	_, err := root.CloseTransaction(ctx, true)
	s.NoError(err)

	replacement := &TestSingletonIgnorePureTask{Data: []byte("new")}
	addTask(replacement)
	s.NoError(root.ApplySpeculativeTransition(ctx))
	due, err := root.takeDueSpeculativeTasks(now, 0)
	s.NoError(err)
	s.Empty(due)
	s.Len(root.serializedNode.GetMetadata().GetComponentAttributes().GetPureTasks(), 1)

	oldValid = false
	addTask(replacement)
	s.NoError(root.ApplySpeculativeTransition(ctx))
	due, err = root.takeDueSpeculativeTasks(now, 0)
	s.NoError(err)
	s.Require().Len(due, 1)
	s.Same(replacement, due[0].task)
	s.Empty(root.serializedNode.GetMetadata().GetComponentAttributes().GetPureTasks())
}

func (s *nodeSuite) TestMemoryWakeup_ScheduledPureAndAutoPersist() {
	s.setSpeculativeOptions(func(*namespace.Namespace) SpeculativeOptions {
		return SpeculativeOptions{
			EnableTasks: true,
			AutoPersist: AutoPersistOptions{MaxUnpersistedDuration: time.Minute},
		}
	})
	root, _ := s.cleanTestComponentTree()
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil)
	start := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	s.timeSource.Update(start)

	scheduled := s.recordMemoryTimers()
	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	mutableContext.AddTask(component, TaskAttributes{ScheduledTime: start.Add(time.Hour)}, &TestPureTask{})
	s.NoError(root.ApplySpeculativeTransition(context.Background()))

	persistAt := start.Add(time.Minute + autoPersistWakeupBuffer)
	s.Equal([]time.Time{persistAt}, *scheduled)
	result, err := root.RunMemoryWakeup(context.Background(), start.Add(time.Hour), 0)
	s.NoError(err)
	s.True(result.Decision.PersistNow)
	s.Len(root.newTasks[component], 1)
}

func (s *nodeSuite) TestScheduleMemoryWakeup_NothingToRun() {
	root, _ := s.cleanTestComponentTree()
	s.nodeBackend.HandleScheduleChasmMemoryTimer = func(time.Time) error {
		s.FailNow("no timer expected")
		return nil
	}
	s.NoError(root.ScheduleMemoryWakeup())
	s.NoError(root.ApplySpeculativeTransition(context.Background()))
}

func (s *nodeSuite) TestCloseTransaction_CancelsMemoryTimers() {
	root, _ := s.cleanTestComponentTree()
	cancelled := 0
	s.nodeBackend.HandleCancelChasmMemoryTimers = func() { cancelled++ }

	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Equal(1, cancelled)
}

func (s *nodeSuite) TestAutoPersist_Disabled() {
	root, _ := s.cleanTestComponentTree()
	s.nodeBackend.HandleScheduleChasmMemoryTimer = func(time.Time) error {
		s.FailNow("no timer expected")
		return nil
	}
	start := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	s.timeSource.Update(start)

	s.applySpeculativeChange(root, "a")

	s.timeSource.Update(start.Add(time.Hour))
	s.applySpeculativeChange(root, "b")
	decision, err := root.SpeculativeTransitionDecision(context.Background())
	s.NoError(err)
	s.False(decision.PersistNow)
}

func (s *nodeSuite) TestAutoPersist_OffForNamespace() {
	root, _ := s.cleanTestComponentTree()
	var namespaces []string
	s.setSpeculativeOptions(func(ns *namespace.Namespace) SpeculativeOptions {
		namespaces = append(namespaces, ns.Name().String())
		return SpeculativeOptions{}
	})
	s.nodeBackend.HandleScheduleChasmMemoryTimer = func(time.Time) error {
		s.FailNow("no timer expected")
		return nil
	}
	start := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	s.timeSource.Update(start)

	s.applySpeculativeChange(root, "a")

	s.timeSource.Update(start.Add(time.Hour))
	s.applySpeculativeChange(root, "b")
	decision, err := root.SpeculativeTransitionDecision(context.Background())
	s.NoError(err)
	s.False(decision.PersistNow)
	// The first speculative transition reads the options; the change stays pending after it.
	s.Equal([]string{"test-namespace"}, namespaces)
}

func (s *nodeSuite) TestAutoPersist_FirstTransitionSetsDeadline() {
	root, _ := s.cleanTestComponentTree()
	s.enableAutoPersist(5 * time.Second)
	scheduled := s.recordMemoryTimers()
	start := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	s.timeSource.Update(start)

	s.applySpeculativeChange(root, "a")
	decision, err := root.SpeculativeTransitionDecision(context.Background())
	s.NoError(err)
	s.False(decision.PersistNow)

	// A later transition before the deadline keeps the deadline.
	s.timeSource.Update(start.Add(2 * time.Second))
	s.applySpeculativeChange(root, "b")
	decision, err = root.SpeculativeTransitionDecision(context.Background())
	s.NoError(err)
	s.False(decision.PersistNow)

	fireTime := start.Add(5*time.Second + autoPersistWakeupBuffer)
	s.Equal([]time.Time{fireTime, fireTime}, *scheduled)
}

func (s *nodeSuite) TestAutoPersist_TransitionAfterDeadlinePersists() {
	root, _ := s.cleanTestComponentTree()
	s.enableAutoPersist(5 * time.Second)
	armed := s.recordMemoryTimers()
	start := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	s.timeSource.Update(start)
	s.applySpeculativeChange(root, "a")

	s.timeSource.Update(start.Add(5 * time.Second))
	s.applySpeculativeChange(root, "b")
	decision, err := root.SpeculativeTransitionDecision(context.Background())
	s.NoError(err)
	s.True(decision.PersistNow)
	// The due transition persists now, so only the first transition arms a timer.
	s.Len(*armed, 1)
}

func (s *nodeSuite) TestAutoPersist_WakeupPersistsWhenDue() {
	root, _ := s.cleanTestComponentTree()
	s.enableAutoPersist(5 * time.Second)
	start := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	s.timeSource.Update(start)
	s.applySpeculativeChange(root, "a")

	result, err := root.RunMemoryWakeup(context.Background(), start.Add(time.Second), 0)
	s.NoError(err)
	s.False(result.Decision.PersistNow)

	result, err = root.RunMemoryWakeup(context.Background(), start.Add(5*time.Second), 0)
	s.NoError(err)
	s.True(result.Decision.PersistNow)
}

func (s *nodeSuite) TestAutoPersist_CloseStartsNewWindow() {
	root, _ := s.cleanTestComponentTree()
	s.enableAutoPersist(5 * time.Second)
	scheduled := s.recordMemoryTimers()
	start := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	s.timeSource.Update(start)
	s.applySpeculativeChange(root, "a")

	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	_, ok := root.nextMemoryWakeupTime()
	s.False(ok)

	// A stale timer finds nothing to persist.
	result, err := root.RunMemoryWakeup(context.Background(), start.Add(time.Hour), 0)
	s.NoError(err)
	s.False(result.Decision.PersistNow)

	next := start.Add(3 * time.Second)
	s.timeSource.Update(next)
	s.applySpeculativeChange(root, "b")
	s.Equal([]time.Time{
		start.Add(5*time.Second + autoPersistWakeupBuffer),
		next.Add(5*time.Second + autoPersistWakeupBuffer),
	}, *scheduled)
}

// enableAutoPersist sets AutoPersist on the test library's root component for this test's registry.
func (s *nodeSuite) enableAutoPersist(maxUnpersistedDuration time.Duration) {
	s.setSpeculativeOptions(func(*namespace.Namespace) SpeculativeOptions {
		return SpeculativeOptions{AutoPersist: AutoPersistOptions{MaxUnpersistedDuration: maxUnpersistedDuration}}
	})
}

func (s *nodeSuite) setSpeculativeOptions(speculativeOptions func(*namespace.Namespace) SpeculativeOptions) {
	rc, ok := s.registry.ComponentFor(&TestComponent{})
	s.Require().True(ok)
	rc.speculativeOptions = speculativeOptions
	s.nodeBackend.HandleGetNamespaceEntry = func() *namespace.Namespace {
		return namespace.NewNamespaceForTest(&persistencespb.NamespaceInfo{Name: "test-namespace"}, nil, false, nil, 0)
	}
}

func (s *nodeSuite) applySpeculativeChange(root *Node, requestID string) {
	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	component.(*TestComponent).ComponentData = &protoMessageType{CreateRequestId: requestID}
	s.NoError(root.ApplySpeculativeTransition(context.Background()))
}

// recordMemoryTimers records the fire times the tree asks the backend to arm.
func (s *nodeSuite) recordMemoryTimers() *[]time.Time {
	var scheduled []time.Time
	s.nodeBackend.HandleScheduleChasmMemoryTimer = func(fireTime time.Time) error {
		scheduled = append(scheduled, fireTime)
		return nil
	}
	return &scheduled
}

func (s *nodeSuite) TestImmediatePureTaskNowStableWithinTaskOnly() {
	root := s.testComponentTree()

	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	taskStartTime := time.Date(2026, 1, 1, 2, 0, 0, 0, time.UTC)
	nextTaskTime := taskStartTime.Add(time.Minute)
	s.timeSource.Update(taskStartTime)

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)

	taskAttributes := TaskAttributes{ScheduledTime: TaskScheduledTimeImmediate}
	mutableContext.AddTask(
		component,
		taskAttributes,
		&TestPureTask{},
	)
	mutableContext.AddTask(
		component,
		taskAttributes,
		&TestPureTask{},
	)

	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Eq(TaskInvocation{TaskAttributes: taskAttributes}), gomock.Any()).Return(true, nil).Times(2)

	var observedTimes []time.Time
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Execute(
			gomock.AssignableToTypeOf(&mutableCtx{}),
			gomock.AssignableToTypeOf(&TestComponent{}),
			gomock.Eq(taskAttributes),
			gomock.Any(),
		).
		DoAndReturn(func(ctx MutableContext, component any, _ TaskAttributes, _ *TestPureTask) error {
			chasmComponent := component.(Component)
			firstNow := ctx.Now(chasmComponent)
			secondNow := ctx.Now(chasmComponent)
			s.Equal(firstNow, secondNow)

			observedTimes = append(observedTimes, firstNow)
			if len(observedTimes) == 1 {
				s.timeSource.Update(nextTaskTime)
			}
			return nil
		}).
		Times(2)

	mutations, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Empty(mutations.DeletedNodes)
	s.Equal([]time.Time{taskStartTime, nextTaskTime}, observedTimes)
}

// TestExecuteImmediatePureTaskSkipsPostExecutionValidation verifies that immediate pure tasks
// do not undergo post-execution validation, even when DLQScheduledPureTaskOnValidation is enabled.
// Immediate tasks that remain valid after execution succeed without error.
func (s *nodeSuite) TestExecuteImmediatePureTaskSkipsPostExecutionValidation() {
	root := s.testComponentTree()
	// Enable the DLQ validation flag to confirm it has no effect on immediate tasks.
	s.nodeBackend.HandleChasmDLQScheduledPureTaskOnValidationEnabled = func() bool { return true }

	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	mutableContext := NewMutableContext(context.Background(), root)
	component, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := component.(*TestComponent)

	taskAttributes := TaskAttributes{ScheduledTime: TaskScheduledTimeImmediate}
	pureTask := &TestPureTask{
		Data: []byte("root-task-payload"),
	}
	mutableContext.AddTask(testComponent, taskAttributes, pureTask)

	// Pre-execution validate (true) then execute succeed; no post-execution validate expected.
	gomock.InOrder(
		s.testLibrary.mockPureTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Eq(TaskInvocation{TaskAttributes: taskAttributes}), gomock.Eq(pureTask)).Return(true, nil).Times(1),
		s.testLibrary.mockPureTaskHandler.EXPECT().
			Execute(
				gomock.AssignableToTypeOf(&mutableCtx{}),
				gomock.Any(),
				gomock.Eq(taskAttributes),
				gomock.Eq(pureTask),
			).Return(nil).Times(1),
	)

	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
}

func (s *nodeSuite) TestEachPureTask() {
	now := s.timeSource.Now()

	mustEncode := func(m proto.Message) *commonpb.DataBlob {
		taskBlob, err := encodeChasmBlob(m)
		s.NoError(err)
		return taskBlob
	}

	// Set up a tree with expired and unexpired pure tasks.
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								// Expired
								TypeId:                    testPureTaskTypeID,
								ScheduledTime:             timestamppb.New(now),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 1,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
								Data: mustEncode(&commonpb.Payload{
									Data: []byte("some-random-data-root"),
								}),
							},
						},
					},
				},
			},
		},
		"SubComponent1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testSubComponent1TypeID,
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId: testPureTaskTypeID,
								// Not expired yet.
								ScheduledTime:             timestamppb.New(now.Add(time.Hour)),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 2,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
								Data: mustEncode(&commonpb.Payload{
									Data: []byte("some-random-data-sc1"),
								}),
							},
						},
					},
				},
			},
		},
		"SubComponent1/SubComponent11": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testSubComponent11TypeID,
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId: testPureTaskTypeID,
								// Expired, and physical task not created
								ScheduledTime:             timestamppb.New(now),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 3,
								PhysicalTaskStatus:        physicalTaskStatusNone,
								Data: mustEncode(&commonpb.Payload{
									Data: []byte("some-random-data-sc11-1"),
								}),
							},
							{
								TypeId: testPureTaskTypeID,
								// Expired, but when processing this task, delete the SubComponent11 itself.
								ScheduledTime:             timestamppb.New(now),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 4,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
								Data: mustEncode(&commonpb.Payload{
									Data: []byte("some-random-data-sc11-2"),
								}),
							},
							{
								TypeId: testPureTaskTypeID,
								// Expired, but should not be executed because previous task deletes SubComponent1
								// (this node's parent).
								ScheduledTime:             timestamppb.New(now),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 5,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
								Data: mustEncode(&commonpb.Payload{
									Data: []byte("some-random-data-sc11-3"),
								}),
							},
						},
					},
				},
			},
		},
		"SubComponent2": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testSubComponent2TypeID,
						PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
							{
								TypeId: testPureTaskTypeID,
								// Expired. However, this task won't be executed because the node is deleted
								// when processing the pure task from the root component.
								ScheduledTime:             timestamppb.New(now),
								VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
								VersionedTransitionOffset: 6,
								PhysicalTaskStatus:        physicalTaskStatusCreated,
								Data: mustEncode(&commonpb.Payload{
									Data: []byte("some-random-data-sc2"),
								}),
							},
						},
					},
				},
			},
		},
	}

	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)
	s.NotNil(root)

	processedTaskData := [][]byte{}
	err = root.EachPureTask(now.Add(time.Minute), func(handler NodePureTask, taskAttributes TaskAttributes, task any) (bool, error) {
		s.NotNil(handler)
		s.NotNil(taskAttributes)

		testPureTask, ok := task.(*TestPureTask)
		s.True(ok)

		processedTaskData = append(processedTaskData, testPureTask.Data)

		// When processing root component task, delete SubComponent2 to verify its task is not executed.
		if slices.Equal(
			testPureTask.Data,
			[]byte("some-random-data-root"),
		) {
			mutableContext := NewMutableContext(context.Background(), root)
			rootComponent, err := root.Component(mutableContext, ComponentRef{})
			s.NoError(err)

			rootComponent.(*TestComponent).SubComponent2 = NewEmptyField[*TestSubComponent2]()
		}

		// When processing task for SubComponent11, delete its parent SubComponent1 so that the remaining task is not executed.
		if slices.Equal(
			testPureTask.Data,
			[]byte("some-random-data-sc11-2"),
		) {
			mutableContext := NewMutableContext(context.Background(), root)
			rootComponent, err := root.Component(mutableContext, ComponentRef{})
			s.NoError(err)

			rootComponent.(*TestComponent).SubComponent1 = NewEmptyField[*TestSubComponent1]()
		}

		return true, nil
	})
	s.NoError(err)
	s.Equal([][]byte{
		[]byte("some-random-data-root"),
		[]byte("some-random-data-sc11-1"),
		[]byte("some-random-data-sc11-2"),
	}, processedTaskData)
	s.Len(root.taskValueCache, 1) // only one task from root component
}

func (s *nodeSuite) TestExecutePureTask() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
	}

	taskAttributes := TaskAttributes{ScheduledTime: s.timeSource.Now()}
	pureTask := &TestPureTask{
		Data: []byte("some-random-data"),
	}

	metricsHandler := metricstest.NewCaptureHandler()
	s.metricsHandler = metricsHandler
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	notInvalidatedRecordings := func() []*metricstest.CapturedRecording {
		return capture.Snapshot()[metrics.ChasmPureTaskNotInvalidated.Name()]
	}

	s.nodeBackend.HandleChasmDLQScheduledPureTaskOnValidationEnabled = func() bool { return true }
	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)
	s.NotNil(root)
	ctx := context.Background()

	expectExecute := func(result error) {
		s.testLibrary.mockPureTaskHandler.EXPECT().
			Execute(
				gomock.AssignableToTypeOf(&mutableCtx{}),
				gomock.AssignableToTypeOf(&TestComponent{}),
				gomock.Eq(taskAttributes),
				gomock.Eq(pureTask),
			).Return(result).Times(1)
	}

	expectValidate := func(retValue bool, errValue error) {
		s.testLibrary.mockPureTaskHandler.EXPECT().
			Validate(gomock.Any(), gomock.Any(), gomock.Eq(TaskInvocation{TaskAttributes: taskAttributes}), gomock.Eq(pureTask)).
			Return(retValue, errValue).
			Times(1)
	}
	type validateResult struct {
		valid bool
		err   error
	}
	expectValidateSequence := func(results ...validateResult) {
		calls := make([]*gomock.Call, 0, len(results))
		for _, result := range results {
			calls = append(calls, s.testLibrary.mockPureTaskHandler.EXPECT().
				Validate(gomock.Any(), gomock.Any(), gomock.Eq(TaskInvocation{TaskAttributes: taskAttributes}), gomock.Any()).
				Return(result.valid, result.err).Times(1))
		}
		orderedCalls := make([]any, 0, len(calls))
		for _, call := range calls {
			orderedCalls = append(orderedCalls, call)
		}
		gomock.InOrder(orderedCalls...)
	}

	// Succeed task execution and post-execution validation reports the task is invalid.
	root.setValueState(valueStateSynced)
	expectExecute(nil)
	expectValidateSequence(
		validateResult{valid: true},
		validateResult{valid: false},
	)
	executed, err := root.ExecutePureTask(ctx, taskAttributes, pureTask)
	s.NoError(err)
	s.True(executed)
	s.Equal(valueStateNeedSyncStructure, root.valueState)
	s.Empty(notInvalidatedRecordings())

	expectedErr := errors.New("dummy")

	// Succeed validation, fail execution.
	root.setValueState(valueStateSynced)
	expectExecute(expectedErr)
	expectValidate(true, nil)
	_, err = root.ExecutePureTask(ctx, taskAttributes, pureTask)
	s.ErrorIs(expectedErr, err)
	s.Equal(valueStateNeedSyncStructure, root.valueState)

	// Succeed execution, but post-execution validation still returns valid.
	root.setValueState(valueStateSynced)
	expectExecute(nil)
	expectValidateSequence(
		validateResult{valid: true},
		validateResult{valid: true},
	)
	_, err = root.ExecutePureTask(ctx, taskAttributes, pureTask)
	s.ErrorContains(err, "CHASM pure task remained valid after successful execution")
	s.NotContains(err.Error(), "LogicalTask{")
	var taskNotInvalidatedErr *TaskNotInvalidatedError
	s.ErrorAs(err, &taskNotInvalidatedErr)
	s.True(taskNotInvalidatedErr.IsTerminalTaskError())
	s.Equal("pure", taskNotInvalidatedErr.TaskKind)
	s.Equal(testPureTaskFQN, taskNotInvalidatedErr.TaskType)
	s.Equal(testPureTaskTypeID, taskNotInvalidatedErr.TaskTypeID)
	s.Equal(testComponentTypeID, taskNotInvalidatedErr.ArchetypeID)
	s.Empty(taskNotInvalidatedErr.ComponentPath)
	s.Empty(taskNotInvalidatedErr.EncodedComponentPath)
	s.Equal(taskAttributes.ScheduledTime, taskNotInvalidatedErr.TaskAttributes.ScheduledTime)
	s.False(taskNotInvalidatedErr.TaskAttributes.IsImmediate())
	logTags := logTagValues(taskNotInvalidatedErr.LogTags())
	s.Equal(testPureTaskFQN, logTags["chasm-task-type"])
	s.Equal(testPureTaskTypeID, logTags["chasm-task-type-id"])
	s.Empty(logTags["chasm-component-path"])
	s.Equal(taskAttributes.ScheduledTime, logTags["chasm-task-scheduled-time"])
	s.Equal(valueStateNeedSyncStructure, root.valueState)
	recordings := notInvalidatedRecordings()
	s.Len(recordings, 1)
	s.Equal(int64(1), recordings[0].Value)
	s.Equal(testComponentFQN, recordings[0].Tags[metrics.ArchetypeTagName])
	s.Equal(testPureTaskFQN, recordings[0].Tags[metrics.ChasmTaskTypeTagName])

	// Succeed execution, but post-execution validation errors.
	root.setValueState(valueStateSynced)
	expectExecute(nil)
	expectValidateSequence(
		validateResult{valid: true},
		validateResult{valid: false, err: expectedErr},
	)
	_, err = root.ExecutePureTask(ctx, taskAttributes, pureTask)
	s.ErrorIs(expectedErr, err)
	s.Equal(valueStateNeedSyncStructure, root.valueState)

	// Fail task validation (no execution occurs).
	root.setValueState(valueStateSynced)
	expectValidate(false, nil)
	executed, err = root.ExecutePureTask(ctx, taskAttributes, pureTask)
	s.NoError(err)
	s.False(executed)
	s.Equal(valueStateSynced, root.valueState)
	s.True(root.subtreeIsDirty)

	// Error during task validation (no execution occurs).
	root.setValueState(valueStateSynced)
	expectValidate(false, expectedErr)
	_, err = root.ExecutePureTask(ctx, taskAttributes, pureTask)
	s.ErrorIs(expectedErr, err)
	s.Equal(valueStateSynced, root.valueState) // task not executed, so node is clean

	// When DLQScheduledPureTaskOnValidation is disabled, remaining valid after execution is not an
	// error, but the metric is still emitted.
	s.nodeBackend.HandleChasmDLQScheduledPureTaskOnValidationEnabled = func() bool { return false }
	rootNoDLQ, err := s.newTestTree(persistenceNodes)
	s.NoError(err)
	rootNoDLQ.setValueState(valueStateSynced)
	expectExecute(nil)
	expectValidateSequence(
		validateResult{valid: true},
		validateResult{valid: true},
	)
	executed, err = rootNoDLQ.ExecutePureTask(ctx, taskAttributes, pureTask)
	s.NoError(err)
	s.True(executed)
	recordings = notInvalidatedRecordings()
	s.Len(recordings, 2)
	s.Equal(testComponentFQN, recordings[1].Tags[metrics.ArchetypeTagName])
	s.Equal(testPureTaskFQN, recordings[1].Tags[metrics.ChasmTaskTypeTagName])

	// When disabled, post-execution validation that invalidates the task emits no metric.
	rootNoDLQ.setValueState(valueStateSynced)
	expectExecute(nil)
	expectValidateSequence(
		validateResult{valid: true},
		validateResult{valid: false},
	)
	executed, err = rootNoDLQ.ExecutePureTask(ctx, taskAttributes, pureTask)
	s.NoError(err)
	s.True(executed)
	s.Len(notInvalidatedRecordings(), 2)

	// When disabled, post-execution validation errors do not fail the task.
	rootNoDLQ.setValueState(valueStateSynced)
	expectExecute(nil)
	expectValidateSequence(
		validateResult{valid: true},
		validateResult{valid: false, err: expectedErr},
	)
	executed, err = rootNoDLQ.ExecutePureTask(ctx, taskAttributes, pureTask)
	s.NoError(err)
	s.True(executed)
	s.Len(notInvalidatedRecordings(), 2)
}

func (s *nodeSuite) TestExecuteSideEffectTask() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
		"SubComponent1": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testSubComponent1TypeID,
					},
				},
			},
		},
	}

	emptyTaskBlob := s.emptyDataBlob()
	taskInfo := &persistencespb.ChasmTaskInfo{
		ComponentInitialVersionedTransition: &persistencespb.VersionedTransition{
			TransitionCount: 1,
		},
		ComponentLastUpdateVersionedTransition: &persistencespb.VersionedTransition{
			TransitionCount: 1,
		},
		Path:        []string{"SubComponent1"},
		TypeId:      testSideEffectTaskTypeID,
		ArchetypeId: testComponentTypeID,
		Data:        emptyTaskBlob,
	}
	workflowKey := definition.NewWorkflowKey(
		primitives.NewUUID().String(),
		primitives.NewUUID().String(),
		primitives.NewUUID().String(),
	)
	chasmTask := &tasks.ChasmTask{
		WorkflowKey:         workflowKey,
		VisibilityTimestamp: s.timeSource.Now(),
		TaskID:              123,
		Category:            tasks.CategoryOutbound,
		Destination:         "destination",
		Info:                taskInfo,
	}
	executionKey := ExecutionKey{
		NamespaceID: chasmTask.NamespaceID,
		BusinessID:  chasmTask.WorkflowID,
		RunID:       chasmTask.RunID,
	}

	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)
	s.NotNil(root)

	mockEngine := NewMockEngine(s.controller)
	ctx := NewEngineContext(context.Background(), mockEngine)

	chasmContext := NewMutableContext(ctx, root)
	var backendValidtionFnCalled bool
	// This won't be called until access time.
	dummyValidationFn := func(_ NodeBackend, _ Context, _ Component) error {
		backendValidtionFnCalled = true
		return nil
	}
	expectValidate := func(valid bool, validationErr error) {
		backendValidtionFnCalled = false
		s.testLibrary.mockSideEffectTaskHandler.EXPECT().Validate(
			gomock.Any(),
			gomock.Any(),
			gomock.Any(),
			gomock.Any(),
		).Return(valid, validationErr).Times(1)
	}
	expectExecute := func(result error) {
		s.testLibrary.mockSideEffectTaskHandler.EXPECT().
			Execute(
				gomock.Any(),
				gomock.Any(),
				gomock.Eq(TaskAttributes{
					ScheduledTime: chasmTask.GetVisibilityTime(),
					Destination:   chasmTask.Destination,
				}),
				gomock.Any(),
			).DoAndReturn(
			func(_ context.Context, ref ComponentRef, _ TaskAttributes, _ *TestSideEffectTask) error {
				s.NotNil(ref.validationFn)
				s.Equal(taskInfo.GetArchetypeId(), uint32(ref.archetypeID))

				// Accessing the Component should trigger the validationFn.
				component, err := root.Component(chasmContext, ref)
				if err != nil {
					return err
				}
				s.IsType(&TestSubComponent1{}, component)
				return result
			}).Times(1)
	}

	// Succeed task execution.
	expectValidate(true, nil)
	expectExecute(nil)
	err = root.ExecuteSideEffectTask(ctx, executionKey, chasmTask, dummyValidationFn)
	s.NoError(err)
	s.True(backendValidtionFnCalled)
	s.True(chasmTask.DeserializedTask.IsValid())

	// Invalid task.
	expectValidate(false, nil)
	expectExecute(nil)
	err = root.ExecuteSideEffectTask(ctx, executionKey, chasmTask, dummyValidationFn)
	s.Error(err)
	s.IsType(&serviceerror.NotFound{}, err)
	s.True(chasmTask.DeserializedTask.IsValid())

	// Failed to validate task.
	validationErr := errors.New("validation error")
	expectValidate(false, validationErr)
	expectExecute(nil)
	err = root.ExecuteSideEffectTask(ctx, executionKey, chasmTask, dummyValidationFn)
	s.ErrorIs(validationErr, err)
	s.False(chasmTask.DeserializedTask.IsValid())

	// Fail task execution.
	expectValidate(true, nil)
	executionErr := errors.New("execution error")
	expectExecute(executionErr)
	err = root.ExecuteSideEffectTask(ctx, executionKey, chasmTask, dummyValidationFn)
	s.ErrorIs(executionErr, err)
	s.True(backendValidtionFnCalled)
	s.False(chasmTask.DeserializedTask.IsValid())
}

func (s *nodeSuite) TestExecuteSideEffectTask_RootComponentIgnoresInitialVT() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
	}
	workflowKey := definition.NewWorkflowKey(
		primitives.NewUUID().String(),
		primitives.NewUUID().String(),
		primitives.NewUUID().String(),
	)
	chasmTask := &tasks.ChasmTask{
		WorkflowKey:         workflowKey,
		VisibilityTimestamp: s.timeSource.Now(),
		TaskID:              123,
		Category:            tasks.CategoryOutbound,
		Destination:         "destination",
		Info: &persistencespb.ChasmTaskInfo{
			// Deliberately differs from the root node's InitialVersionedTransition.
			ComponentInitialVersionedTransition: &persistencespb.VersionedTransition{
				NamespaceFailoverVersion: 2,
				TransitionCount:          1,
			},
			ComponentLastUpdateVersionedTransition: &persistencespb.VersionedTransition{
				TransitionCount: 1,
			},
			Path:        []string{},
			TypeId:      testSideEffectTaskTypeID,
			ArchetypeId: testComponentTypeID,
			Data:        s.emptyDataBlob(),
		},
	}
	executionKey := ExecutionKey{
		NamespaceID: chasmTask.NamespaceID,
		BusinessID:  chasmTask.WorkflowID,
		RunID:       chasmTask.RunID,
	}

	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	ctx := NewEngineContext(context.Background(), NewMockEngine(s.controller))
	chasmContext := NewMutableContext(ctx, root)

	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(true, nil).Times(1)
	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Execute(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, ref ComponentRef, _ TaskAttributes, _ *TestSideEffectTask) error {
			s.Nil(ref.componentInitialVT)

			component, err := root.Component(chasmContext, ref)
			if err != nil {
				return err
			}
			s.IsType(&TestComponent{}, component)
			return nil
		}).Times(1)

	err = root.ExecuteSideEffectTask(
		ctx,
		executionKey,
		chasmTask,
		func(_ NodeBackend, _ Context, _ Component) error { return nil },
	)
	s.NoError(err)
}

func (s *nodeSuite) TestExecuteSideEffectDiscardTask() {
	setup := func() (*Node, *tasks.ChasmTask, ExecutionKey, context.Context, Context) {
		persistenceNodes := map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
						},
					},
				},
			},
			"SubComponent1": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testSubComponent1TypeID,
						},
					},
				},
			},
		}

		root, err := s.newTestTree(persistenceNodes)
		s.NoError(err)
		s.NotNil(root)

		workflowKey := definition.NewWorkflowKey(
			primitives.NewUUID().String(),
			primitives.NewUUID().String(),
			primitives.NewUUID().String(),
		)
		emptyTaskBlob := s.emptyDataBlob()
		chasmTask := &tasks.ChasmTask{
			WorkflowKey:         workflowKey,
			VisibilityTimestamp: s.timeSource.Now(),
			TaskID:              123,
			Category:            tasks.CategoryOutbound,
			Destination:         "destination",
			Info: &persistencespb.ChasmTaskInfo{
				ComponentInitialVersionedTransition: &persistencespb.VersionedTransition{
					TransitionCount: 1,
				},
				ComponentLastUpdateVersionedTransition: &persistencespb.VersionedTransition{
					TransitionCount: 1,
				},
				Path:        []string{"SubComponent1"},
				TypeId:      testDiscardableSideEffectTaskTypeID,
				ArchetypeId: testComponentTypeID,
				Data:        emptyTaskBlob,
			},
		}
		executionKey := ExecutionKey{
			NamespaceID: chasmTask.NamespaceID,
			BusinessID:  chasmTask.WorkflowID,
			RunID:       chasmTask.RunID,
		}

		mockEngine := NewMockEngine(s.controller)
		ctx := NewEngineContext(context.Background(), mockEngine)
		chasmContext := NewMutableContext(ctx, root)

		return root, chasmTask, executionKey, ctx, chasmContext
	}

	s.Run("Success", func() {
		root, chasmTask, executionKey, ctx, chasmContext := setup()

		var validationFnCalled bool
		dummyValidationFn := func(_ NodeBackend, _ Context, _ Component) error {
			validationFnCalled = true
			return nil
		}

		s.testLibrary.mockDiscardableSideEffectHandler.EXPECT().Validate(
			gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
		).Return(true, nil).Times(1)
		s.testLibrary.mockDiscardableSideEffectHandler.EXPECT().Discard(
			gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
		).DoAndReturn(func(
			_ context.Context, ref ComponentRef, _ TaskAttributes, _ *TestDiscardableSideEffectTask,
		) error {
			s.NotNil(ref.validationFn)
			s.Equal(chasmTask.Info.GetArchetypeId(), uint32(ref.archetypeID))
			component, err := root.Component(chasmContext, ref)
			if err != nil {
				return err
			}
			s.IsType(&TestSubComponent1{}, component)
			return nil
		}).Times(1)

		err := root.ExecuteSideEffectDiscardTask(ctx, executionKey, chasmTask, dummyValidationFn)
		s.NoError(err)
		s.True(validationFnCalled)
		s.True(chasmTask.DeserializedTask.IsValid())
	})

	s.Run("InvalidTask", func() {
		root, chasmTask, executionKey, ctx, chasmContext := setup()

		s.testLibrary.mockDiscardableSideEffectHandler.EXPECT().Validate(
			gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
		).Return(false, nil).Times(1)
		s.testLibrary.mockDiscardableSideEffectHandler.EXPECT().Discard(
			gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
		).DoAndReturn(func(
			_ context.Context, ref ComponentRef, _ TaskAttributes, _ *TestDiscardableSideEffectTask,
		) error {
			_, err := root.Component(chasmContext, ref)
			return err
		}).Times(1)

		err := root.ExecuteSideEffectDiscardTask(ctx, executionKey, chasmTask, func(_ NodeBackend, _ Context, _ Component) error { return nil })
		s.ErrorAs(err, new(*serviceerror.NotFound))
	})

	s.Run("ValidationError", func() {
		root, chasmTask, executionKey, ctx, chasmContext := setup()

		validationErr := errors.New("validation error")
		s.testLibrary.mockDiscardableSideEffectHandler.EXPECT().Validate(
			gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
		).Return(false, validationErr).Times(1)
		s.testLibrary.mockDiscardableSideEffectHandler.EXPECT().Discard(
			gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
		).DoAndReturn(func(
			_ context.Context, ref ComponentRef, _ TaskAttributes, _ *TestDiscardableSideEffectTask,
		) error {
			_, err := root.Component(chasmContext, ref)
			return err
		}).Times(1)

		err := root.ExecuteSideEffectDiscardTask(
			ctx, executionKey, chasmTask, func(_ NodeBackend, _ Context, _ Component) error { return nil })
		s.ErrorIs(err, validationErr)
	})

	s.Run("DiscardHandlerError", func() {
		root, chasmTask, executionKey, ctx, chasmContext := setup()

		var validationFnCalled bool
		dummyValidationFn := func(_ NodeBackend, _ Context, _ Component) error {
			validationFnCalled = true
			return nil
		}

		s.testLibrary.mockDiscardableSideEffectHandler.EXPECT().Validate(
			gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
		).Return(true, nil).Times(1)
		discardErr := errors.New("discard error")
		s.testLibrary.mockDiscardableSideEffectHandler.EXPECT().Discard(
			gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
		).DoAndReturn(func(
			_ context.Context, ref ComponentRef, _ TaskAttributes, _ *TestDiscardableSideEffectTask,
		) error {
			s.NotNil(ref.validationFn)
			if _, err := root.Component(chasmContext, ref); err != nil {
				return err
			}
			return discardErr
		}).Times(1)

		err := root.ExecuteSideEffectDiscardTask(ctx, executionKey, chasmTask, dummyValidationFn)
		s.ErrorIs(err, discardErr)
		s.True(validationFnCalled)
	})
}

func (s *nodeSuite) TestValidateSideEffectTask() {
	emptyTaskBlob := s.emptyDataBlob()
	taskInfo := &persistencespb.ChasmTaskInfo{
		ComponentInitialVersionedTransition: &persistencespb.VersionedTransition{
			TransitionCount:          1,
			NamespaceFailoverVersion: 1,
		},
		ComponentLastUpdateVersionedTransition: &persistencespb.VersionedTransition{
			TransitionCount:          1,
			NamespaceFailoverVersion: 1,
		},
		Path:   rootPath,
		TypeId: testSideEffectTaskTypeID,
		Data:   emptyTaskBlob,
	}
	workflowKey := definition.NewWorkflowKey(
		primitives.NewUUID().String(),
		primitives.NewUUID().String(),
		primitives.NewUUID().String(),
	)
	chasmTask := &tasks.ChasmTask{
		WorkflowKey:         workflowKey,
		VisibilityTimestamp: s.timeSource.Now(),
		TaskID:              123,
		Category:            tasks.CategoryTransfer,
		Info:                taskInfo,
	}

	root := s.testComponentTree()

	mockEngine := NewMockEngine(s.controller)
	ctx := NewEngineContext(context.Background(), mockEngine)

	expectValidate := func(componentType any, retValue bool, errValue error) {
		s.testLibrary.mockSideEffectTaskHandler.EXPECT().
			Validate(
				gomock.AssignableToTypeOf((*immutableCtx)(nil)),
				gomock.AssignableToTypeOf(componentType),
				gomock.Eq(TaskInvocation{
					TaskAttributes: TaskAttributes{
						ScheduledTime: chasmTask.GetVisibilityTime(),
						Destination:   chasmTask.Destination,
					},
				}),
				gomock.AssignableToTypeOf(&TestSideEffectTask{}),
			).Return(retValue, errValue).Times(1)
	}

	// Succeed validation as valid.
	expectValidate((*TestComponent)(nil), true, nil)
	isTaskInTree, isValidByComponent, err := root.ValidateSideEffectTask(ctx, chasmTask)
	s.True(isTaskInTree)
	s.True(isValidByComponent)
	s.NoError(err)
	s.True(chasmTask.DeserializedTask.IsValid())

	// The physical task's attempt is threaded into the validator's TaskInvocation.
	chasmTask.Attempt = 7
	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(
			gomock.AssignableToTypeOf((*immutableCtx)(nil)),
			gomock.AssignableToTypeOf((*TestComponent)(nil)),
			gomock.Any(),
			gomock.AssignableToTypeOf(&TestSideEffectTask{}),
		).DoAndReturn(func(_ Context, _ any, inv TaskInvocation, _ *TestSideEffectTask) (bool, error) {
		s.Equal(7, inv.Attempt)
		return true, nil
	}).Times(1)
	isTaskInTree, isValidByComponent, err = root.ValidateSideEffectTask(ctx, chasmTask)
	s.True(isTaskInTree)
	s.True(isValidByComponent)
	s.NoError(err)
	chasmTask.Attempt = 0

	// Task is in tree but component says invalid.
	expectValidate((*TestComponent)(nil), false, nil)
	isTaskInTree, isValidByComponent, err = root.ValidateSideEffectTask(ctx, chasmTask)
	s.True(isTaskInTree)
	s.False(isValidByComponent)
	s.NoError(err)
	s.True(chasmTask.DeserializedTask.IsValid())

	// Component validator returns an error — task was found in the tree, but validation failed.
	expectedErr := errors.New("validation failed")
	expectValidate((*TestComponent)(nil), false, expectedErr)
	isTaskInTree, isValidByComponent, err = root.ValidateSideEffectTask(ctx, chasmTask)
	s.True(isTaskInTree)
	s.False(isValidByComponent)
	s.ErrorIs(expectedErr, err)
	s.False(chasmTask.DeserializedTask.IsValid())

	// Succeed validation as valid for a sub component.
	childTaskInfo := taskInfo
	childTaskInfo.Path = []string{"SubComponent1"}
	childWorkflowKey := definition.NewWorkflowKey(
		primitives.NewUUID().String(),
		primitives.NewUUID().String(),
		primitives.NewUUID().String(),
	)
	childChasmTask := &tasks.ChasmTask{
		WorkflowKey:         childWorkflowKey,
		VisibilityTimestamp: s.timeSource.Now(),
		TaskID:              124,
		Category:            tasks.CategoryTransfer,
		Info:                childTaskInfo,
	}
	expectValidate((*TestSubComponent1)(nil), true, nil)
	isTaskInTree, isValidByComponent, err = root.ValidateSideEffectTask(ctx, childChasmTask)
	s.True(isTaskInTree)
	s.True(isValidByComponent)
	s.NoError(err)
	s.True(childChasmTask.DeserializedTask.IsValid())

	// Component access check fails (parent closed) — task is structurally in the tree but
	// isValidByComponent=false because the access rule rejects it.
	mutableCtx := NewMutableContext(ctx, root)
	rootComponent, err := root.ComponentByPath(mutableCtx, rootPath)
	s.NoError(err)
	rootComponent.(*TestComponent).Complete(mutableCtx)
	// Note there's also no mock for the task validator here; the access rule is checked first.
	isTaskInTree, isValidByComponent, err = root.ValidateSideEffectTask(ctx, childChasmTask)
	s.True(isTaskInTree)
	s.False(isValidByComponent)
	s.NoError(err)
	s.True(childChasmTask.DeserializedTask.IsValid())
}

func (s *nodeSuite) TestAndAllChildren_PathIndependence() {
	// Build a tree deep enough to trigger Go's slice capacity doubling.
	// append grows cap: 0→1→2→4. At depth 3, the path slice has len=3, cap=4,
	// so a 4th append reuses the backing array. If node P at depth 3 has siblings
	// S1 and S2 at depth 4, the second sibling's append overwrites S1's path.
	//
	// Tree: root → A → B → C → {S1, S2}
	root := &Node{
		nodeName: "",
		children: map[string]*Node{
			"A": {nodeName: "A", children: map[string]*Node{
				"B": {nodeName: "B", children: map[string]*Node{
					"C": {nodeName: "C", children: map[string]*Node{
						"S1": {nodeName: "S1", children: map[string]*Node{}},
						"S2": {nodeName: "S2", children: map[string]*Node{}},
					}},
				}},
			}},
		},
	}

	// Store raw path slices (not copies!) so we can detect mutation.
	collected := make(map[string][]string)
	for path, node := range root.andAllChildren() {
		collected[node.nodeName] = path
	}

	// Verify S1/S2 do not have a corrupted path
	// because append reused the backing array at depth 3→4.
	s.Equal([]string{"A", "B", "C", "S1"}, collected["S1"])
	s.Equal([]string{"A", "B", "C", "S2"}, collected["S2"])
}

func (s *nodeSuite) newTestTree(
	serializedNodes map[string]*persistencespb.ChasmNode,
) (*Node, error) {
	s.nodeBackend.HandleChasmSkipPersistenceEnabled = func() bool { return true }
	if len(serializedNodes) == 0 {
		return NewEmptyTree(s.registry, s.nodeBackend, s.nodePathEncoder, s.logger, s.metricsHandler), nil
	}
	return NewTreeFromDB(serializedNodes, s.registry, s.nodeBackend, s.nodePathEncoder, s.logger, s.metricsHandler)
}

func (s *nodeSuite) emptyDataBlob() *commonpb.DataBlob {
	blob, err := encodeChasmBlob(nil)
	s.NoError(err)
	return blob
}

type protoMatcher struct {
	x proto.Message
}

func (e protoMatcher) Matches(x any) bool {
	if xx, ok := x.(proto.Message); ok {
		return proto.Equal(e.x, xx)
	}
	return false
}

func (e protoMatcher) String() string {
	return fmt.Sprintf("is proto equal to %s (%T)", e.x, e.x)
}

func protoEq(x proto.Message) gomock.Matcher {
	return protoMatcher{x: x}
}

// TestCloseTransaction_AppliesPendingComponentMetadata verifies that
// SetRequestLinks/SetUserMetadata writes are written onto the root component's
// ChasmComponentAttributes during CloseTransaction, that the touched node is
// added to NodesMutation.UpdatedNodes, and that its LastUpdateVersionedTransition
// is bumped.
func (s *nodeSuite) TestCloseTransaction_AppliesPendingComponentMetadata() {
	const requestID = "req-1"
	link := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "wf", RunId: "run"},
	}}
	md := &sdkpb.UserMetadata{Summary: &commonpb.Payload{Data: []byte("summary")}}

	root := s.testComponentTree() // sets HandleNextTransitionCount = 1, HandleGetCurrentVersion = 1

	// Initial create transaction must close cleanly before we exercise the metadata path.
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	// Bump the transition count so we can verify LastUpdateVersionedTransition was updated.
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }

	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)

	s.NoError(ctx.SetRequestLinks(c, requestID, []*commonpb.Link{link}))
	s.NoError(ctx.SetUserMetadata(c, md))

	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	rootSerialized, ok := mutation.UpdatedNodes[""]
	s.True(ok, "root node must appear in UpdatedNodes after staging metadata")
	attrs := rootSerialized.GetMetadata().GetComponentAttributes()
	s.NotNil(attrs)
	s.Equal([]*commonpb.Link{link}, attrs.GetRequests()[requestID].GetLinks())
	s.Equal(md.GetSummary().GetData(), attrs.GetUserMetadata().GetSummary().GetData())
	s.Equal(int64(2), rootSerialized.GetMetadata().GetLastUpdateVersionedTransition().GetTransitionCount())

	// Pending maps must be cleared after CloseTransaction so a subsequent transaction
	// does not re-apply the same writes.
	s.Empty(root.pendingRequestLinks)
	s.Empty(root.pendingUserMetadata)
}

// TestSetComponentMetadata_MarksTreeDirty verifies that staging a
// SetRequestLinks or SetUserMetadata write flips IsDirty()/IsStateDirty()
// before CloseTransaction runs.
func (s *nodeSuite) TestSetComponentMetadata_MarksTreeDirty() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	s.False(root.IsDirty(), "tree must be clean after the initial close")
	s.False(root.IsStateDirty())

	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)

	s.NoError(ctx.SetRequestLinks(c, "req", []*commonpb.Link{{
		Variant: &commonpb.Link_WorkflowEvent_{
			WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "wf", RunId: "run"},
		},
	}}))
	s.True(root.IsStateDirty(), "staging SetRequestLinks must mark the tree dirty")
	s.True(root.IsDirty())

	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.False(root.IsStateDirty(), "CloseTransaction must clear the dirty flag")

	ctx = NewMutableContext(context.Background(), root)
	c, err = root.Component(ctx, ComponentRef{})
	s.NoError(err)
	s.NoError(ctx.SetUserMetadata(c, &sdkpb.UserMetadata{
		Summary: &commonpb.Payload{Data: []byte("summary")},
	}))
	s.True(root.IsStateDirty(), "staging SetUserMetadata must mark the tree dirty")
	s.True(root.IsDirty())
}

// TestCloseTransaction_DropsOrphanedComponentMetadata verifies that pending
// SetRequestLinks/SetUserMetadata writes against a component value that is
// not registered in the tree are silently dropped during CloseTransaction
// (rather than panicking or surfacing an error), and that the pending maps
// are cleared afterwards.
func (s *nodeSuite) TestCloseTransaction_DropsOrphanedComponentMetadata() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }
	ctx := NewMutableContext(context.Background(), root)

	// Stage writes against a component value that was never set on the tree.
	orphan := &TestComponent{}
	s.NoError(ctx.SetRequestLinks(orphan, "req-id", []*commonpb.Link{{
		Variant: &commonpb.Link_WorkflowEvent_{
			WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "wf", RunId: "run"},
		},
	}}))
	s.NoError(ctx.SetUserMetadata(orphan, &sdkpb.UserMetadata{
		Summary: &commonpb.Payload{Data: []byte("orphan")},
	}))

	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.NotContains(mutation.UpdatedNodes, "", "root must not be updated by orphaned writes")
	s.Empty(root.pendingRequestLinks)
	s.Empty(root.pendingUserMetadata)
}

// TestSetComponentRequestLinks_RejectsEmptyRequestID verifies the framework
// hard-rejects empty requestIDs so two callers cannot silently collide on the
// empty-string key.
func (s *nodeSuite) TestSetComponentRequestLinks_RejectsEmptyRequestID() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)

	err = ctx.SetRequestLinks(c, "", []*commonpb.Link{{
		Variant: &commonpb.Link_WorkflowEvent_{
			WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "wf", RunId: "run"},
		},
	}})
	s.Error(err)
	s.ErrorAs(err, new(*serviceerror.InvalidArgument))

	_, err = ctx.RequestLinks(c, "")
	s.Error(err)
	s.ErrorAs(err, new(*serviceerror.InvalidArgument))
}

// TestSetRequestLinks_MultipleRequestsCoexist verifies that two distinct
// request IDs on the same component land as separate entries in
// ChasmComponentAttributes.requests.
func (s *nodeSuite) TestSetRequestLinks_MultipleRequestsCoexist() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }
	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)

	linkA := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "a", RunId: "run"},
	}}
	linkB := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "b", RunId: "run"},
	}}
	s.NoError(ctx.SetRequestLinks(c, "req-a", []*commonpb.Link{linkA}))
	s.NoError(ctx.SetRequestLinks(c, "req-b", []*commonpb.Link{linkB}))

	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	attrs := mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Len(attrs.GetRequests(), 2)
	s.Equal([]*commonpb.Link{linkA}, attrs.GetRequests()["req-a"].GetLinks())
	s.Equal([]*commonpb.Link{linkB}, attrs.GetRequests()["req-b"].GetLinks())
}

// TestSetRequestLinks_ReplacesEntryForSameRequestID verifies that two
// SetRequestLinks calls with the same requestID — within or across
// transactions — leave only the second value in attrs.Requests.
func (s *nodeSuite) TestSetRequestLinks_ReplacesEntryForSameRequestID() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	linkA := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "a", RunId: "run"},
	}}
	linkB := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "b", RunId: "run"},
	}}

	// Within a single transaction: second SetRequestLinks for the same requestID
	// must overwrite the first.
	nextTC := int64(2)
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTC }
	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)
	s.NoError(ctx.SetRequestLinks(c, "req", []*commonpb.Link{linkA}))
	s.NoError(ctx.SetRequestLinks(c, "req", []*commonpb.Link{linkB}))
	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Equal([]*commonpb.Link{linkB},
		mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes().GetRequests()["req"].GetLinks(),
		"second SetRequestLinks within a transaction must overwrite the first",
	)

	// Across transactions: a later write for the same requestID must replace the
	// previously persisted entry.
	nextTC = 3
	ctx = NewMutableContext(context.Background(), root)
	c, err = root.Component(ctx, ComponentRef{})
	s.NoError(err)
	s.NoError(ctx.SetRequestLinks(c, "req", []*commonpb.Link{linkA}))
	mutation, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Equal([]*commonpb.Link{linkA},
		mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes().GetRequests()["req"].GetLinks(),
		"a follow-up transaction's SetRequestLinks must replace the persisted entry",
	)
}

// TestSetRequestLinks_RemovesEntryWhenEmptyLinks verifies that passing nil/empty
// links for a previously-stored requestID removes that entry from
// ChasmComponentAttributes.requests.
func (s *nodeSuite) TestSetRequestLinks_RemovesEntryWhenEmptyLinks() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	link := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "wf", RunId: "run"},
	}}

	// First persist a link under "req".
	nextTC := int64(2)
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTC }
	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)
	s.NoError(ctx.SetRequestLinks(c, "req", []*commonpb.Link{link}))
	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Contains(mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes().GetRequests(), "req")

	// Then clear it with an empty links slice.
	nextTC = 3
	ctx = NewMutableContext(context.Background(), root)
	c, err = root.Component(ctx, ComponentRef{})
	s.NoError(err)
	s.NoError(ctx.SetRequestLinks(c, "req", nil))
	mutation, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	attrs := mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.NotContains(attrs.GetRequests(), "req", "empty links must remove the entry for requestID")
}

// TestRequestLinks_PrefersPendingOverPersisted verifies that an in-transaction
// SetRequestLinks shadow-reads via RequestLinks / Links return the staged
// (pending) value rather than the previously-persisted entry, so callers
// reading-then-writing within a single transaction never observe stale state.
func (s *nodeSuite) TestRequestLinks_PrefersPendingOverPersisted() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	oldLink := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "old", RunId: "run"},
	}}
	newLink := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "new", RunId: "run"},
	}}

	// Persist [oldLink] under "req".
	nextTC := int64(2)
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTC }
	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)
	s.NoError(ctx.SetRequestLinks(c, "req", []*commonpb.Link{oldLink}))
	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	// Open a new transaction, stage a replace with [newLink] under the same
	// requestID, then read via both APIs before close.
	nextTC = 3
	ctx = NewMutableContext(context.Background(), root)
	c, err = root.Component(ctx, ComponentRef{})
	s.NoError(err)
	s.NoError(ctx.SetRequestLinks(c, "req", []*commonpb.Link{newLink}))

	got, err := ctx.RequestLinks(c, "req")
	s.NoError(err)
	s.Equal([]*commonpb.Link{newLink}, got, "RequestLinks must prefer pending over persisted for the same requestID")
	s.Equal([]*commonpb.Link{newLink}, ctx.Links(c),
		"Links must prefer pending and not return old+new duplicates for the same requestID")
}

// TestCloseTransaction_PersistsAcrossTransactions verifies the realistic
// production flow: write metadata in transaction A, commit, open transaction
// B, read it back through the framework APIs.
func (s *nodeSuite) TestCloseTransaction_PersistsAcrossTransactions() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	link := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "wf", RunId: "run"},
	}}
	md := &sdkpb.UserMetadata{Summary: &commonpb.Payload{Data: []byte("summary")}}

	nextTC := int64(2)
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTC }
	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)
	s.NoError(ctx.SetRequestLinks(c, "req", []*commonpb.Link{link}))
	s.NoError(ctx.SetUserMetadata(c, md))
	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	// New transaction: framework getters must surface the persisted attrs.
	nextTC = 3
	ctx2 := NewMutableContext(context.Background(), root)
	c2, err := root.Component(ctx2, ComponentRef{})
	s.NoError(err)

	got, err := ctx2.RequestLinks(c2, "req")
	s.NoError(err)
	s.Equal([]*commonpb.Link{link}, got)
	s.Equal([]*commonpb.Link{link}, ctx2.Links(c2))
	s.ProtoEqual(md, ctx2.UserMetadata(c2))
}

func (s *nodeSuite) TestCloseTransaction_ReplacedComponentDeletesSubtree() {
	root := s.testComponentTree()
	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Contains(mutation.UpdatedNodes, "SubComponent1/SubComponent11")
	s.Contains(mutation.UpdatedNodes, "SubComponent1/SubData11")

	// The replacement doesn't have SubComponent11, so it must be deleted. SubData11 is rewritten, not deleted.
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }
	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)
	c.(*TestComponent).SubComponent1 = NewComponentField(ctx, &TestSubComponent1{
		SubComponent1Data: &protoMessageType{RunId: "replacement"},
		SubData11:         NewDataField(ctx, &protoMessageType{RunId: "replacement-data"}),
	})
	mutation, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Equal(map[string]struct{}{"SubComponent1/SubComponent11": {}}, mutation.DeletedNodes)
	s.Contains(mutation.UpdatedNodes, "SubComponent1")
	s.Contains(mutation.UpdatedNodes, "SubComponent1/SubData11")
	_, ok := root.findNode([]string{"SubComponent1", "SubComponent11"})
	s.False(ok)
}

func (s *nodeSuite) TestCloseTransaction_RejectsComponentAttachedTwice() {
	const (
		alreadyAttached = "component is already attached to the tree"
		notAtFieldPath  = "field holds a node that isn't at the field's path"
	)
	tl, ok := s.logger.(*testlogger.TestLogger)
	s.Require().True(ok)
	tl.Expect(testlogger.Error, alreadyAttached)
	tl.Expect(testlogger.Error, notAtFieldPath)

	testCases := []struct {
		name        string
		mutate      func(ctx MutableContext, c *TestComponent)
		expectedErr string
	}{
		{
			name: "attached component wrapped by a new field at the same path",
			mutate: func(ctx MutableContext, c *TestComponent) {
				c.SubComponent1 = NewComponentField(ctx, c.SubComponent1.Get(ctx))
			},
			expectedErr: alreadyAttached,
		},
		{
			name: "attached component wrapped by a new field at another path",
			mutate: func(ctx MutableContext, c *TestComponent) {
				c.SubComponents = Map[string, *TestSubComponent1]{
					"k": NewComponentField(ctx, c.SubComponent1.Get(ctx)),
				}
			},
			expectedErr: alreadyAttached,
		},
		{
			name: "attached component moved to another field",
			mutate: func(ctx MutableContext, c *TestComponent) {
				c.SubComponents = Map[string, *TestSubComponent1]{
					"k": NewComponentField(ctx, c.SubComponent1.Get(ctx)),
				}
				c.SubComponent1 = NewEmptyField[*TestSubComponent1]()
			},
			expectedErr: alreadyAttached,
		},
		{
			name: "new component wrapped by fields at two paths",
			mutate: func(ctx MutableContext, c *TestComponent) {
				sub := &TestSubComponent1{SubComponent1Data: &protoMessageType{RunId: "new"}}
				c.SubComponent1 = NewComponentField(ctx, sub)
				c.SubComponents = Map[string, *TestSubComponent1]{
					"k": NewComponentField(ctx, sub),
				}
			},
			expectedErr: alreadyAttached,
		},
		{
			name: "new component field assigned to two paths",
			mutate: func(ctx MutableContext, c *TestComponent) {
				field := NewComponentField(ctx, &TestSubComponent1{SubComponent1Data: &protoMessageType{RunId: "new"}})
				c.SubComponents = Map[string, *TestSubComponent1]{
					"k1": field,
					"k2": field,
				}
			},
			expectedErr: alreadyAttached,
		},
		{
			name: "attached component field copied to another path",
			mutate: func(ctx MutableContext, c *TestComponent) {
				c.SubComponents = Map[string, *TestSubComponent1]{
					"k": c.SubComponent1,
				}
			},
			expectedErr: notAtFieldPath,
		},
		{
			name: "attached data field copied to another path",
			mutate: func(ctx MutableContext, c *TestComponent) {
				c.SubData1 = c.SubComponent1.Get(ctx).SubData11
			},
			expectedErr: notAtFieldPath,
		},
		{
			name: "attached field moved into the component that replaces its parent",
			mutate: func(ctx MutableContext, c *TestComponent) {
				c.SubComponent1 = NewComponentField(ctx, &TestSubComponent1{
					SubComponent11: c.SubComponent1.Get(ctx).SubComponent11,
				})
			},
			expectedErr: notAtFieldPath,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			root := s.testComponentTree()
			_, err := root.CloseTransaction(context.Background(), true)
			s.NoError(err)

			s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }
			ctx := NewMutableContext(context.Background(), root)
			c, err := root.Component(ctx, ComponentRef{})
			s.NoError(err)
			tc.mutate(ctx, c.(*TestComponent))
			_, err = root.CloseTransaction(context.Background(), true)
			var internalErr *serviceerror.Internal
			s.ErrorAs(err, &internalErr)
			s.ErrorContains(err, tc.expectedErr)
		})
	}
}

func (s *nodeSuite) TestCloseTransaction_EphemeralComponent() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	nextTC := int64(2)
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTC }

	// An ephemeral item in a map that wasn't persisted before: neither the item, its subtree, nor the map is persisted.
	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)
	tc := c.(*TestComponent)
	tc.SubComponents = Map[string, *TestSubComponent1]{
		"ephemeral": NewComponentField(ctx, &TestSubComponent1{
			SubComponent1Data: &protoMessageType{RunId: "ephemeral"},
			SubComponent11: NewComponentField(ctx, &TestSubComponent11{
				SubComponent11Data: &protoMessageType{RunId: "ephemeral-child"},
			}),
		}, ComponentFieldEphemeral()),
	}
	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.assertNoSubComponentsPaths(mutation.UpdatedNodes)
	s.assertNoSubComponentsPaths(mutation.DeletedNodes)
	s.assertNoSubComponentsPaths(root.Snapshot(nil).Nodes)
	childNode, ok := root.findNode([]string{"SubComponents", "ephemeral", "SubComponent11"})
	s.True(ok)
	s.True(childNode.ephemeral)

	// Mutating the ephemeral item and setting request links on it doesn't persist it either. Adding a durable item
	// persists the map along with the durable item.
	nextTC = 3
	link := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
		WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns", WorkflowId: "wf", RunId: "run"},
	}}
	ctx = NewMutableContext(context.Background(), root)
	c, err = root.Component(ctx, ComponentRef{})
	s.NoError(err)
	tc = c.(*TestComponent)
	ephemeral := tc.SubComponents["ephemeral"].Get(ctx)
	ephemeral.SubComponent1Data.RunId = "ephemeral-updated"
	s.NoError(ctx.SetRequestLinks(ephemeral, "req", []*commonpb.Link{link}))
	tc.SubComponents["durable"] = NewComponentField(ctx, &TestSubComponent1{
		SubComponent1Data: &protoMessageType{RunId: "durable"},
	})
	mutation, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Contains(mutation.UpdatedNodes, "SubComponents")
	s.Contains(mutation.UpdatedNodes, "SubComponents/durable")
	s.NotContains(mutation.UpdatedNodes, "SubComponents/ephemeral")
	s.NotContains(mutation.UpdatedNodes, "SubComponents/ephemeral/SubComponent11")
	s.NotContains(root.Snapshot(nil).Nodes, "SubComponents/ephemeral")

	// The ephemeral item keeps its in-memory state across transactions.
	readCtx := NewContext(context.Background(), root)
	c, err = root.Component(readCtx, ComponentRef{})
	s.NoError(err)
	ephemeral = c.(*TestComponent).SubComponents["ephemeral"].Get(readCtx)
	s.Equal("ephemeral-updated", ephemeral.SubComponent1Data.GetRunId())
	links, err := readCtx.RequestLinks(ephemeral, "req")
	s.NoError(err)
	s.Equal([]*commonpb.Link{link}, links)

	// Removing the ephemeral item leaves no tombstones, removing the durable item does.
	nextTC = 4
	ctx = NewMutableContext(context.Background(), root)
	c, err = root.Component(ctx, ComponentRef{})
	s.NoError(err)
	delete(c.(*TestComponent).SubComponents, "ephemeral")
	mutation, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.assertNoSubComponentsPaths(mutation.DeletedNodes)

	nextTC = 5
	ctx = NewMutableContext(context.Background(), root)
	c, err = root.Component(ctx, ComponentRef{})
	s.NoError(err)
	delete(c.(*TestComponent).SubComponents, "durable")
	mutation, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Equal(map[string]struct{}{"SubComponents": {}, "SubComponents/durable": {}}, mutation.DeletedNodes)
}

func (s *nodeSuite) TestCloseTransaction_EphemeralComponent_RemovedBeforePersisting() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	nextTC := int64(2)
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTC }
	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)
	c.(*TestComponent).SubComponents = Map[string, *TestSubComponent1]{
		"ephemeral": NewComponentField(ctx, &TestSubComponent1{}, ComponentFieldEphemeral()),
	}
	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	// Emptying the map removes the never-persisted collection without a tombstone.
	nextTC = 3
	ctx = NewMutableContext(context.Background(), root)
	c, err = root.Component(ctx, ComponentRef{})
	s.NoError(err)
	c.(*TestComponent).SubComponents = nil
	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.assertNoSubComponentsPaths(mutation.DeletedNodes)
	_, ok := root.findNode([]string{"SubComponents"})
	s.False(ok)
}

func (s *nodeSuite) TestCloseTransaction_EphemeralComponent_ReplacesDurable() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	nextTC := int64(2)
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTC }
	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)
	c.(*TestComponent).SubComponents = Map[string, *TestSubComponent1]{
		"k": NewComponentField(ctx, &TestSubComponent1{
			SubComponent1Data: &protoMessageType{RunId: "durable"},
			SubComponent11: NewComponentField(ctx, &TestSubComponent11{
				SubComponent11Data: &protoMessageType{RunId: "durable-child"},
			}),
		}),
	}
	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Contains(mutation.UpdatedNodes, "SubComponents/k")
	s.Contains(mutation.UpdatedNodes, "SubComponents/k/SubComponent11")

	// Replacing the durable item with an ephemeral one deletes the durable item and its subtree.
	nextTC = 3
	ctx = NewMutableContext(context.Background(), root)
	c, err = root.Component(ctx, ComponentRef{})
	s.NoError(err)
	c.(*TestComponent).SubComponents["k"] = NewComponentField(ctx, &TestSubComponent1{
		SubComponent1Data: &protoMessageType{RunId: "ephemeral"},
	}, ComponentFieldEphemeral())
	mutation, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Equal(map[string]struct{}{"SubComponents/k": {}, "SubComponents/k/SubComponent11": {}}, mutation.DeletedNodes)
	s.NotContains(mutation.UpdatedNodes, "SubComponents/k")
	s.NotContains(root.Snapshot(nil).Nodes, "SubComponents/k")
	node, ok := root.findNode([]string{"SubComponents", "k"})
	s.True(ok)
	s.True(node.ephemeral)
	s.Empty(node.children)
}

func (s *nodeSuite) TestCloseTransaction_EphemeralComponent_RejectsDurableDataPointer() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	nextTC := int64(2)
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTC }

	// Pointers within the ephemeral subtree are allowed.
	data := &protoMessageType{RunId: "ephemeral-data"}
	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)
	c.(*TestComponent).SubComponents = Map[string, *TestSubComponent1]{
		"ephemeral": NewComponentField(ctx, &TestSubComponent1{
			SubData11: NewDataField(ctx, data),
		}, ComponentFieldEphemeral()),
		"ephemeral-pointer": NewComponentField(ctx, &TestSubComponent1{
			SubData11: DataPointerTo(ctx, data),
		}, ComponentFieldEphemeral()),
	}
	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.assertNoSubComponentsPaths(mutation.UpdatedNodes)

	// A durable pointer to ephemeral data would dangle once the mutable state is reloaded.
	tl, ok := s.logger.(*testlogger.TestLogger)
	s.Require().True(ok)
	tl.Expect(testlogger.Error, "failed to resolve deferred pointer during transaction close")

	nextTC = 3
	ctx = NewMutableContext(context.Background(), root)
	c, err = root.Component(ctx, ComponentRef{})
	s.NoError(err)
	c.(*TestComponent).SubComponents["durable"] = NewComponentField(ctx, &TestSubComponent1{
		SubData11: DataPointerTo(ctx, data),
	})
	_, err = root.CloseTransaction(context.Background(), true)
	s.ErrorContains(err, "targets ephemeral data")
}

func (s *nodeSuite) TestEphemeralComponent_RejectsTasks() {
	s.enableSpeculativeTasks()
	for name, finish := range map[string]func(*Node) error{
		"durable": func(root *Node) error {
			_, err := root.CloseTransaction(context.Background(), true)
			return err
		},
		"speculative": func(root *Node) error { return root.ApplySpeculativeTransition(context.Background()) },
	} {
		s.Run(name, func() {
			root := s.testComponentTree()
			_, err := root.CloseTransaction(context.Background(), true)
			s.NoError(err)

			tl, ok := s.logger.(*testlogger.TestLogger)
			s.Require().True(ok)
			tl.Expect(testlogger.Error, "tasks can't be added to ephemeral components")

			s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }
			ctx := NewMutableContext(context.Background(), root)
			c, err := root.Component(ctx, ComponentRef{})
			s.NoError(err)
			ephemeral := &TestSubComponent1{SubComponent1Data: &protoMessageType{}}
			c.(*TestComponent).SubComponents = Map[string, *TestSubComponent1]{
				"ephemeral": NewComponentField(ctx, ephemeral, ComponentFieldEphemeral()),
			}
			ctx.AddTask(ephemeral, TaskAttributes{}, &TestSideEffectTask{Data: []byte("task")})
			err = finish(root)
			var internalErr *serviceerror.Internal
			s.ErrorAs(err, &internalErr)
		})
	}
}

func (s *nodeSuite) TestApplyMutation_ReplacesEphemeralNode() {
	target := s.testComponentTree()
	mutation, err := target.CloseTransaction(context.Background(), true)
	s.NoError(err)
	persistedNodes := common.CloneProtoMap(mutation.UpdatedNodes)

	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }
	ctx := NewMutableContext(context.Background(), target)
	c, err := target.Component(ctx, ComponentRef{})
	s.NoError(err)
	c.(*TestComponent).SubComponents = Map[string, *TestSubComponent1]{
		"k": NewComponentField(ctx, &TestSubComponent1{
			SubComponent1Data: &protoMessageType{RunId: "ephemeral"},
			SubComponent11:    NewComponentField(ctx, &TestSubComponent11{SubComponent11Data: &protoMessageType{}}),
		}, ComponentFieldEphemeral()),
		"other": NewComponentField(ctx, &TestSubComponent1{
			SubComponent1Data: &protoMessageType{RunId: "ephemeral-other"},
		}, ComponentFieldEphemeral()),
	}
	_, err = target.CloseTransaction(context.Background(), true)
	s.NoError(err)

	// The source cluster doesn't have the ephemeral items and creates a durable item at the same path.
	source, err := s.newTestTree(persistedNodes)
	s.NoError(err)
	ctx = NewMutableContext(context.Background(), source)
	c, err = source.Component(ctx, ComponentRef{})
	s.NoError(err)
	c.(*TestComponent).SubComponents = Map[string, *TestSubComponent1]{
		"k": NewComponentField(ctx, &TestSubComponent1{
			SubComponent1Data: &protoMessageType{RunId: "durable"},
		}),
	}
	mutation, err = source.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Contains(mutation.UpdatedNodes, "SubComponents/k")

	// The durable item replaces the ephemeral one and its subtree, while other ephemeral items are kept.
	s.NoError(target.ApplyMutation(mutation))
	node, ok := target.findNode([]string{"SubComponents", "k"})
	s.True(ok)
	s.False(node.ephemeral)
	s.Empty(node.children)

	readCtx := NewContext(context.Background(), target)
	c, err = target.Component(readCtx, ComponentRef{})
	s.NoError(err)
	subComponents := c.(*TestComponent).SubComponents
	s.Equal("durable", subComponents["k"].Get(readCtx).SubComponent1Data.GetRunId())
	s.Equal("ephemeral-other", subComponents["other"].Get(readCtx).SubComponent1Data.GetRunId())
}

func (s *nodeSuite) TestCloseTransactionIfClean() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }

	update := func(fn func(MutableContext, *TestComponent)) (bool, error) {
		ctx := NewMutableContext(context.Background(), root)
		c, err := root.Component(ctx, ComponentRef{})
		s.NoError(err)
		fn(ctx, c.(*TestComponent))
		s.True(root.IsDirty())
		return root.CloseTransactionIfClean(false)
	}

	// Loading a component for update without changing it.
	clean, err := update(func(MutableContext, *TestComponent) {})
	s.NoError(err)
	s.True(clean)
	s.False(root.IsDirty())

	// Adding and updating an ephemeral component.
	clean, err = update(func(ctx MutableContext, tc *TestComponent) {
		tc.SubComponents = Map[string, *TestSubComponent1]{
			"ephemeral": NewComponentField(ctx, &TestSubComponent1{
				SubComponent1Data: &protoMessageType{RunId: "ephemeral"},
			}, ComponentFieldEphemeral()),
		}
	})
	s.NoError(err)
	s.True(clean)
	s.False(root.IsDirty())
	clean, err = update(func(ctx MutableContext, tc *TestComponent) {
		tc.SubComponents["ephemeral"].Get(ctx).SubComponent1Data.RunId = "ephemeral-updated"
	})
	s.NoError(err)
	s.True(clean)
	readCtx := NewContext(context.Background(), root)
	c, err := root.Component(readCtx, ComponentRef{})
	s.NoError(err)
	s.Equal("ephemeral-updated", c.(*TestComponent).SubComponents["ephemeral"].Get(readCtx).SubComponent1Data.GetRunId())

	// Durable changes and tasks leave the transaction open for CloseTransaction.
	clean, err = update(func(_ MutableContext, tc *TestComponent) {
		tc.ComponentData.RunId = "durable-change"
	})
	s.NoError(err)
	s.False(clean)
	s.True(root.IsDirty())
	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Equal([]string{""}, slices.Collect(maps.Keys(mutation.UpdatedNodes)))

	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 3 }
	s.testLibrary.mockSideEffectTaskHandler.EXPECT().Validate(
		gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
	).Return(true, nil).AnyTimes()
	clean, err = update(func(ctx MutableContext, tc *TestComponent) {
		ctx.AddTask(tc, TaskAttributes{}, &TestSideEffectTask{Data: []byte("task")})
	})
	s.NoError(err)
	s.False(clean)
	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	// Removing the ephemeral component.
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 4 }
	clean, err = update(func(_ MutableContext, tc *TestComponent) {
		tc.SubComponents = nil
	})
	s.NoError(err)
	s.True(clean)
	_, ok := root.findNode([]string{"SubComponents"})
	s.False(ok)
}

func (s *nodeSuite) TestCloseTransactionIfClean_NotClean() {
	testCases := []struct {
		name   string
		update func(MutableContext, *TestComponent)
		verify func(root *Node, encodedRoot *commonpb.DataBlob, mutation NodesMutation)
	}{
		{
			name: "durable change",
			update: func(_ MutableContext, tc *TestComponent) {
				tc.ComponentData.RunId = "durable-change"
			},
			verify: func(_ *Node, encodedRoot *commonpb.DataBlob, mutation NodesMutation) {
				// CloseTransaction persists the value encoded by CloseTransactionIfClean.
				s.NotNil(encodedRoot)
				s.Same(encodedRoot, mutation.UpdatedNodes[""].GetData())
			},
		},
		{
			name: "durable component added",
			update: func(ctx MutableContext, tc *TestComponent) {
				tc.SubComponents = Map[string, *TestSubComponent1]{
					"durable": NewComponentField(ctx, &TestSubComponent1{
						SubComponent1Data: &protoMessageType{RunId: "durable"},
					}),
				}
			},
			verify: func(root *Node, _ *commonpb.DataBlob, mutation NodesMutation) {
				node, ok := root.findNode([]string{"SubComponents", "durable"})
				s.True(ok)
				encodedPath, err := node.getEncodedPath()
				s.NoError(err)
				s.Contains(mutation.UpdatedNodes, encodedPath)
			},
		},
		{
			name: "durable component removed",
			update: func(_ MutableContext, tc *TestComponent) {
				tc.SubComponent1 = NewEmptyField[*TestSubComponent1]()
			},
			verify: func(_ *Node, _ *commonpb.DataBlob, mutation NodesMutation) {
				s.NotEmpty(mutation.DeletedNodes)
			},
		},
		{
			// CloseTransaction runs the task after the update, so it must persist the task's change rather than any
			// value encoded before it.
			name: "immediate pure task changes the component",
			update: func(ctx MutableContext, tc *TestComponent) {
				tc.ComponentData.RunId = "update"
				ctx.AddTask(tc, TaskAttributes{ScheduledTime: TaskScheduledTimeImmediate}, &TestPureTask{})
				s.testLibrary.mockPureTaskHandler.EXPECT().
					Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
					Return(true, nil).AnyTimes()
				s.testLibrary.mockPureTaskHandler.EXPECT().
					Execute(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
					DoAndReturn(func(_ MutableContext, component any, _ TaskAttributes, _ *TestPureTask) error {
						component.(*TestComponent).ComponentData.RunId = "task"
						return nil
					}).Times(1)
			},
			verify: func(_ *Node, _ *commonpb.DataBlob, mutation NodesMutation) {
				s.Contains(mutation.UpdatedNodes, "")
				var persisted protoMessageType
				s.NoError(proto.Unmarshal(mutation.UpdatedNodes[""].GetData().GetData(), &persisted))
				s.Equal("task", persisted.GetRunId())
			},
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			root := s.testComponentTree()
			_, err := root.CloseTransaction(context.Background(), true)
			s.NoError(err)
			s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }

			ctx := NewMutableContext(context.Background(), root)
			c, err := root.Component(ctx, ComponentRef{})
			s.NoError(err)
			tc.update(ctx, c.(*TestComponent))

			clean, err := root.CloseTransactionIfClean(false)
			s.NoError(err)
			s.False(clean)
			s.True(root.IsDirty())

			encodedRoot := root.encodedNodeValue
			mutation, err := root.CloseTransaction(context.Background(), true)
			s.NoError(err)
			if tc.verify != nil {
				tc.verify(root, encodedRoot, mutation)
			}
			s.False(root.IsDirty())
		})
	}
}

func (s *nodeSuite) TestCloseTransactionIfClean_VerifyOnly() {
	update := func(root *Node) {
		ctx := NewMutableContext(context.Background(), root)
		_, err := root.Component(ctx, ComponentRef{})
		s.NoError(err)
	}

	s.Run("clean transaction writes nothing", func() {
		root := s.testComponentTree()
		_, err := root.CloseTransaction(context.Background(), true)
		s.NoError(err)
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }

		update(root)
		clean, err := root.CloseTransactionIfClean(true)
		s.NoError(err)
		s.True(clean)
		s.True(root.IsDirty())

		// Verified nodes aren't written even without skip-persistence, just as skipping the transaction wouldn't.
		s.nodeBackend.HandleChasmSkipPersistenceEnabled = func() bool { return false }
		mutation, err := root.CloseTransaction(context.Background(), true)
		s.NoError(err)
		s.Empty(mutation.UpdatedNodes)
		s.Empty(mutation.DeletedNodes)
		s.False(root.IsDirty())
	})

	s.Run("change after the check is written", func() {
		root := s.testComponentTree()
		_, err := root.CloseTransaction(context.Background(), true)
		s.NoError(err)
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }

		update(root)
		clean, err := root.CloseTransactionIfClean(true)
		s.NoError(err)
		s.True(clean)

		// A change made after the check, e.g. by a step of CloseTransaction, shows up in the mutation.
		ctx := NewMutableContext(context.Background(), root)
		c, err := root.Component(ctx, ComponentRef{})
		s.NoError(err)
		c.(*TestComponent).ComponentData.RunId = "changed-after-check"
		mutation, err := root.CloseTransaction(context.Background(), true)
		s.NoError(err)
		s.Contains(mutation.UpdatedNodes, "")
	})
}

func (s *nodeSuite) assertNoSubComponentsPaths(nodes any) {
	var paths []string
	switch nodes := nodes.(type) {
	case map[string]*persistencespb.ChasmNode:
		paths = slices.Collect(maps.Keys(nodes))
	case map[string]struct{}:
		paths = slices.Collect(maps.Keys(nodes))
	default:
		s.FailNow("unexpected type", "%T", nodes)
	}
	for _, path := range paths {
		s.False(strings.HasPrefix(path, "SubComponents"), "unexpected path %q", path)
	}
}

// TestSetUserMetadata_NilClearsPersistedValue verifies that SetUserMetadata
// called with nil clears any previously-persisted user metadata on the
// component (rather than being treated as a no-op).
func (s *nodeSuite) TestSetUserMetadata_NilClearsPersistedValue() {
	root := s.testComponentTree()
	_, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	// Persist user metadata.
	nextTC := int64(2)
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return nextTC }
	ctx := NewMutableContext(context.Background(), root)
	c, err := root.Component(ctx, ComponentRef{})
	s.NoError(err)
	s.NoError(ctx.SetUserMetadata(c, &sdkpb.UserMetadata{
		Summary: &commonpb.Payload{Data: []byte("first")},
	}))
	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	// Clear with nil.
	nextTC = 3
	ctx = NewMutableContext(context.Background(), root)
	c, err = root.Component(ctx, ComponentRef{})
	s.NoError(err)
	s.NoError(ctx.SetUserMetadata(c, nil))
	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	s.Nil(mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes().GetUserMetadata())
}

func (s *nodeSuite) TestCloseTransaction_LogicalTaskCountMetrics() {
	const taskCount = 3

	testCases := []struct {
		name                   string
		dynamicConfigThreshold int
		registeredThreshold    int
		expectEmitted          bool
	}{
		{name: "registered over threshold", registeredThreshold: taskCount - 1, expectEmitted: true},
		{name: "registered at threshold", registeredThreshold: taskCount, expectEmitted: false},
		{name: "dynamic config lowers threshold", dynamicConfigThreshold: taskCount - 1, registeredThreshold: taskCount, expectEmitted: true},
		{name: "dynamic config raises threshold", dynamicConfigThreshold: taskCount, registeredThreshold: taskCount - 1, expectEmitted: false},
		{name: "dynamic config disables", dynamicConfigThreshold: -1, registeredThreshold: taskCount - 1, expectEmitted: false},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(capture)
			s.metricsHandler = metricsHandler

			s.nodeBackend.HandleChasmLogicalTaskCountAlertThreshold = func(chasmTaskType string) int {
				s.Equal(testSideEffectTaskFQN, chasmTaskType)
				return tc.dynamicConfigThreshold
			}
			taskTypeID, ok := s.registry.TaskIDFor(&TestSideEffectTask{})
			s.True(ok)
			registrableTask, ok := s.registry.TaskByID(taskTypeID)
			s.True(ok)
			originalThreshold := registrableTask.taskCountMetricThreshold
			registrableTask.taskCountMetricThreshold = &tc.registeredThreshold
			defer func() { registrableTask.taskCountMetricThreshold = originalThreshold }()

			root := s.testComponentTree()
			mutableContext := NewMutableContext(context.Background(), root)
			c, err := root.Component(mutableContext, ComponentRef{})
			s.NoError(err)
			testComponent := c.(*TestComponent)

			s.testLibrary.mockSideEffectTaskHandler.EXPECT().
				Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(true, nil).Times(taskCount)
			for i := range taskCount {
				mutableContext.AddTask(testComponent, TaskAttributes{}, &TestSideEffectTask{
					Data: []byte(fmt.Sprintf("task-%d", i)),
				})
			}

			_, err = root.CloseTransaction(context.Background(), true)
			s.NoError(err)

			snapshot := capture.Snapshot()
			counts := snapshot[metrics.ChasmLogicalTaskCount.Name()]
			exceeded := snapshot[metrics.ChasmLogicalTaskCountExceeded.Name()]

			if !tc.expectEmitted {
				s.Empty(counts)
				s.Empty(exceeded)
				return
			}

			s.Len(counts, 1)
			s.Equal(int64(taskCount), counts[0].Value)
			s.Equal(testComponentName, counts[0].Tags[metrics.ArchetypeTagName])
			s.Equal(testSideEffectTaskFQN, counts[0].Tags[metrics.ChasmTaskTypeTagName])

			s.Len(exceeded, 1)
			s.Equal(int64(1), exceeded[0].Value)
			s.Equal(testSideEffectTaskFQN, exceeded[0].Tags[metrics.ChasmTaskTypeTagName])
		})
	}
}

func (s *nodeSuite) TestCloseTransaction_LogicalTaskCountMetrics_ExcludesInvalidatedTasks() {
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.metricsHandler = metricsHandler

	s.nodeBackend.HandleChasmLogicalTaskCountAlertThreshold = func(string) int { return 1 }

	root := s.testComponentTree()
	mutableContext := NewMutableContext(context.Background(), root)
	c, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := c.(*TestComponent)

	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(true, nil).Times(2)
	for i := range 2 {
		mutableContext.AddTask(testComponent, TaskAttributes{}, &TestSideEffectTask{
			Data: []byte(fmt.Sprintf("valid-%d", i)),
		})
	}

	// Dropped by validation, so it must not be counted.
	s.testLibrary.mockPureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(false, nil).Times(1)
	mutableContext.AddTask(
		testComponent,
		TaskAttributes{ScheduledTime: s.timeSource.Now()},
		&TestPureTask{Data: []byte("invalid")},
	)

	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	snapshot := capture.Snapshot()
	counts := snapshot[metrics.ChasmLogicalTaskCount.Name()]
	s.Len(counts, 1)
	s.Equal(int64(2), counts[0].Value)
	s.Equal(testSideEffectTaskFQN, counts[0].Tags[metrics.ChasmTaskTypeTagName])
}

func (s *nodeSuite) TestCloseTransaction_LogicalTaskCountMetrics_AggregatesAcrossComponents() {
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.metricsHandler = metricsHandler

	s.nodeBackend.HandleChasmLogicalTaskCountAlertThreshold = func(string) int { return 2 }

	root := s.testComponentTree()
	mutableContext := NewMutableContext(context.Background(), root)
	c, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := c.(*TestComponent)
	subComponent1 := testComponent.SubComponent1.Get(mutableContext)

	// Neither component alone exceeds the threshold, but the execution as a whole does.
	s.testLibrary.mockSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(true, nil).Times(3)
	mutableContext.AddTask(testComponent, TaskAttributes{}, &TestSideEffectTask{Data: []byte("root")})
	for i := range 2 {
		mutableContext.AddTask(subComponent1, TaskAttributes{}, &TestSideEffectTask{
			Data: []byte(fmt.Sprintf("sub-%d", i)),
		})
	}

	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	counts := capture.Snapshot()[metrics.ChasmLogicalTaskCount.Name()]
	s.Len(counts, 1)
	s.Equal(int64(3), counts[0].Value)
	s.Equal(testSideEffectTaskFQN, counts[0].Tags[metrics.ChasmTaskTypeTagName])
}

func (s *nodeSuite) TestCloseTransaction_LogicalTaskCountMetrics_NotEmittedForTaskTypeNotOptedIn() {
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.metricsHandler = metricsHandler

	s.nodeBackend.HandleChasmLogicalTaskCountAlertThreshold = func(string) int { return 1 }

	root := s.testComponentTree()
	mutableContext := NewMutableContext(context.Background(), root)
	c, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := c.(*TestComponent)

	// TestDiscardableSideEffectTask is not registered with WithTaskCountMetric.
	s.testLibrary.mockDiscardableSideEffectHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(true, nil).Times(2)
	for range 2 {
		mutableContext.AddTask(testComponent, TaskAttributes{}, &TestDiscardableSideEffectTask{})
	}

	_, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)

	snapshot := capture.Snapshot()
	s.Empty(snapshot[metrics.ChasmLogicalTaskCount.Name()])
	s.Empty(snapshot[metrics.ChasmLogicalTaskCountExceeded.Name()])
}

func (s *nodeSuite) TestCloseTransaction_SingletonTask_Replace_SideEffect() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
	}

	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }
	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	// First transaction: add an initial singleton side-effect task.
	mutableContext := NewMutableContext(context.Background(), root)
	c, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := c.(*TestComponent)

	s.testLibrary.mockSingletonReplaceSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	mutableContext.AddTask(testComponent, TaskAttributes{}, &TestSingletonReplaceSideEffectTask{Data: []byte("first")})

	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	rootAttr := mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Len(rootAttr.SideEffectTasks, 1)
	s.Equal(testSingletonReplaceSideEffectTaskTypeID, rootAttr.SideEffectTasks[0].TypeId)

	// Second transaction: add a second singleton task — it should replace the first.
	// closeTransactionCleanupInvalidTasks re-validates the existing task (returns true to keep it),
	// then closeTransactionHandleNewTasks validates the new task.
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 3 }
	mutableContext = NewMutableContext(context.Background(), root)
	c, err = root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent = c.(*TestComponent)

	s.testLibrary.mockSingletonReplaceSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(2)
	mutableContext.AddTask(testComponent, TaskAttributes{}, &TestSingletonReplaceSideEffectTask{Data: []byte("second")})

	mutation, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	rootAttr = mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Len(rootAttr.SideEffectTasks, 1, "replace mode must keep exactly one task")
	s.Equal(testSingletonReplaceSideEffectTaskTypeID, rootAttr.SideEffectTasks[0].TypeId)
}

func (s *nodeSuite) TestCloseTransaction_SingletonTask_Ignore_SideEffect() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
	}

	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }
	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	// First transaction: add the initial singleton side-effect task.
	mutableContext := NewMutableContext(context.Background(), root)
	c, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := c.(*TestComponent)

	s.testLibrary.mockSingletonIgnoreSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	mutableContext.AddTask(testComponent, TaskAttributes{}, &TestSingletonIgnoreSideEffectTask{Data: []byte("first")})

	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	rootAttr := mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Len(rootAttr.SideEffectTasks, 1)
	firstTask := rootAttr.SideEffectTasks[0]

	// Second transaction: add a second singleton task — it should be discarded.
	// closeTransactionCleanupInvalidTasks re-validates the existing task (1 call),
	// then closeTransactionHandleNewTasks validates the new task (1 call).
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 3 }
	mutableContext = NewMutableContext(context.Background(), root)
	c, err = root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent = c.(*TestComponent)

	s.testLibrary.mockSingletonIgnoreSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(2)
	mutableContext.AddTask(testComponent, TaskAttributes{}, &TestSingletonIgnoreSideEffectTask{Data: []byte("second")})

	mutation, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	rootAttr = mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Len(rootAttr.SideEffectTasks, 1, "ignore mode must keep exactly one task")
	s.Equal(firstTask.VersionedTransition, rootAttr.SideEffectTasks[0].VersionedTransition,
		"ignore mode must keep the original task, not replace it")
}

func (s *nodeSuite) TestCloseTransaction_SingletonTask_Replace_Pure() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
	}

	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }
	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	t1 := s.timeSource.Now()
	t2 := t1.Add(time.Minute)

	// First transaction: add an initial singleton pure task.
	mutableContext := NewMutableContext(context.Background(), root)
	c, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := c.(*TestComponent)

	s.testLibrary.mockSingletonReplacePureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	mutableContext.AddTask(testComponent, TaskAttributes{ScheduledTime: t1}, &TestSingletonReplacePureTask{Data: []byte("first")})

	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	rootAttr := mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Len(rootAttr.PureTasks, 1)
	s.Equal(testSingletonReplacePureTaskTypeID, rootAttr.PureTasks[0].TypeId)

	// Second transaction: add a second singleton pure task with a different scheduled time.
	// closeTransactionCleanupInvalidTasks re-validates the existing task (1 call),
	// then closeTransactionHandleNewTasks validates the new task (1 call).
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 3 }
	mutableContext = NewMutableContext(context.Background(), root)
	c, err = root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent = c.(*TestComponent)

	s.testLibrary.mockSingletonReplacePureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(2)
	mutableContext.AddTask(testComponent, TaskAttributes{ScheduledTime: t2}, &TestSingletonReplacePureTask{Data: []byte("second")})

	mutation, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	rootAttr = mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Len(rootAttr.PureTasks, 1, "replace mode must keep exactly one task")
	s.Equal(testSingletonReplacePureTaskTypeID, rootAttr.PureTasks[0].TypeId)
	s.Equal(t2.UTC(), rootAttr.PureTasks[0].ScheduledTime.AsTime(), "replace mode must use the new task's scheduled time")
}

func (s *nodeSuite) TestCloseTransaction_SingletonTask_Ignore_Pure() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
	}

	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }
	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	t1 := s.timeSource.Now()
	t2 := t1.Add(time.Minute)

	// First transaction: add the initial singleton pure task.
	mutableContext := NewMutableContext(context.Background(), root)
	c, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := c.(*TestComponent)

	s.testLibrary.mockSingletonIgnorePureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	mutableContext.AddTask(testComponent, TaskAttributes{ScheduledTime: t1}, &TestSingletonIgnorePureTask{Data: []byte("first")})

	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	rootAttr := mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Len(rootAttr.PureTasks, 1)
	firstTask := rootAttr.PureTasks[0]

	// Second transaction: add a second singleton pure task — it should be discarded.
	// closeTransactionCleanupInvalidTasks re-validates the existing task (1 call),
	// then closeTransactionHandleNewTasks validates the new task (1 call).
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 3 }
	mutableContext = NewMutableContext(context.Background(), root)
	c, err = root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent = c.(*TestComponent)

	s.testLibrary.mockSingletonIgnorePureTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(2)
	mutableContext.AddTask(testComponent, TaskAttributes{ScheduledTime: t2}, &TestSingletonIgnorePureTask{Data: []byte("second")})

	mutation, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	rootAttr = mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Len(rootAttr.PureTasks, 1, "ignore mode must keep exactly one task")
	s.Equal(firstTask.ScheduledTime.AsTime(), rootAttr.PureTasks[0].ScheduledTime.AsTime(),
		"ignore mode must keep the original task's scheduled time")
}

func (s *nodeSuite) TestCloseTransaction_SingletonTask_InvalidNewTask_DoesNotDisplaceExisting() {
	persistenceNodes := map[string]*persistencespb.ChasmNode{
		"": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{
						TypeId: testComponentTypeID,
					},
				},
			},
		},
	}

	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 2 }
	root, err := s.newTestTree(persistenceNodes)
	s.NoError(err)

	// First transaction: add a valid singleton replace side-effect task.
	mutableContext := NewMutableContext(context.Background(), root)
	c, err := root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent := c.(*TestComponent)

	s.testLibrary.mockSingletonReplaceSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	mutableContext.AddTask(testComponent, TaskAttributes{}, &TestSingletonReplaceSideEffectTask{Data: []byte("first")})

	mutation, err := root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	rootAttr := mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Len(rootAttr.SideEffectTasks, 1)
	firstTask := rootAttr.SideEffectTasks[0]

	// Second transaction: add an invalid singleton task — validation drops it before singleton logic runs,
	// so the existing task must be unaffected.
	// closeTransactionCleanupInvalidTasks re-validates the existing task first (returns true to keep it),
	// then closeTransactionHandleNewTasks validates the new task (returns false to drop it).
	s.nodeBackend.HandleNextTransitionCount = func() int64 { return 3 }
	mutableContext = NewMutableContext(context.Background(), root)
	c, err = root.Component(mutableContext, ComponentRef{})
	s.NoError(err)
	testComponent = c.(*TestComponent)

	s.testLibrary.mockSingletonReplaceSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
	s.testLibrary.mockSingletonReplaceSideEffectTaskHandler.EXPECT().
		Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(false, nil).Times(1)
	mutableContext.AddTask(testComponent, TaskAttributes{}, &TestSingletonReplaceSideEffectTask{Data: []byte("invalid-second")})

	mutation, err = root.CloseTransaction(context.Background(), true)
	s.NoError(err)
	rootAttr = mutation.UpdatedNodes[""].GetMetadata().GetComponentAttributes()
	s.Len(rootAttr.SideEffectTasks, 1, "invalid new task must not displace existing singleton")
	s.Equal(firstTask.VersionedTransition, rootAttr.SideEffectTasks[0].VersionedTransition,
		"existing task must be unchanged")
}

// TestCloseTransactionHandleTimeSkipping covers the framework-level guard rails of the root-only
// close-transaction hook: it must be panic-safe and non-erroring for executions without time
// skipping, a no-op on non-root nodes, and it must surface an internal error only when the config
// says time skipping is on but the root component does not implement TimeSkippingRuntimeGate.
func (s *nodeSuite) TestCloseTransactionHandleTimeSkipping() {
	baseTime := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

	// executionInfo installs a GetExecutionInfo stub returning the given time-skipping info.
	executionInfo := func(tsi *persistencespb.TimeSkippingInfo) {
		s.nodeBackend.HandleGetExecutionInfo = func() *persistencespb.WorkflowExecutionInfo {
			return &persistencespb.WorkflowExecutionInfo{TimeSkippingInfo: tsi}
		}
	}

	// timerTask builds a future timer-category task scheduled at baseTime+offset.
	timerTask := func(offset time.Duration, typeID uint32, tvOffset int64) *persistencespb.ChasmComponentAttributes_Task {
		return &persistencespb.ChasmComponentAttributes_Task{
			TypeId:                    typeID,
			ScheduledTime:             timestamppb.New(baseTime.Add(offset)),
			VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
			VersionedTransitionOffset: tvOffset,
			PhysicalTaskStatus:        physicalTaskStatusNone,
		}
	}

	// gateRoot builds a root whose component implements TimeSkippingRuntimeGate (returning the
	// given skippable value), carries two side-effect and three pure future timer tasks as skip
	// targets, and has time skipping enabled in its config. The in-memory SetRootComponent path
	// preserves the unmanaged skippable flag so IsExecutionSkippable is deterministic.
	gateRoot := func(skippable bool) *Node {
		s.nodeBackend = &MockNodeBackend{}
		s.nodeBackend.HandleIsTimeSkippingFeatureEnabled = func(ArchetypeID) bool { return true }
		s.nodeBackend.HandleNow = s.timeSource.Now
		s.nodeBackend.HandleNextTransitionCount = func() int64 { return 1 }
		s.nodeBackend.HandleGetCurrentVersion = func() int64 { return 1 }
		s.timeSource.Update(baseTime)

		var nilSerializedNodes map[string]*persistencespb.ChasmNode
		root, err := s.newTestTree(nilSerializedNodes)
		s.NoError(err)
		s.NoError(root.SetRootComponent(&TestTimeSkippingImplComponent{
			ComponentData:        &protoMessageType{CreateRequestId: "gate"},
			isExecutionSkippable: skippable,
		}))

		attrs := root.serializedNode.Metadata.GetComponentAttributes()
		attrs.SideEffectTasks = []*persistencespb.ChasmComponentAttributes_Task{
			timerTask(2*time.Hour, testSideEffectTaskTypeID, 1),
			timerTask(4*time.Hour, testSideEffectTaskTypeID, 2),
		}
		attrs.PureTasks = []*persistencespb.ChasmComponentAttributes_Task{
			timerTask(time.Hour, testPureTaskTypeID, 3), // earliest overall
			timerTask(3*time.Hour, testPureTaskTypeID, 4),
			timerTask(5*time.Hour, testPureTaskTypeID, 5),
		}
		executionInfo(&persistencespb.TimeSkippingInfo{Config: &commonpb.TimeSkippingConfig{Enabled: true}})
		return root
	}

	// TestComponent (the root of testComponentTree) does not implement TimeSkippingRuntimeGate,
	// which is exactly what the "gate not implemented" cases below rely on.
	s.Run("WorkflowWithoutTaskRegenMarkerIsNoOp", func() {
		s.nodeBackend = &MockNodeBackend{}
		featureFlagChecked := false
		s.nodeBackend.HandleIsTimeSkippingFeatureEnabled = func(ArchetypeID) bool {
			featureFlagChecked = true
			return true
		}
		executionInfo(&persistencespb.TimeSkippingInfo{
			Config: &commonpb.TimeSkippingConfig{Enabled: true},
		})
		root, err := s.newTestTree(nil)
		s.Require().NoError(err)
		s.Require().Equal(WorkflowArchetypeID, root.ArchetypeID())

		err = root.closeTransactionHandleTimeSkipping(NewContext(context.Background(), root), true)
		s.NoError(err)
		s.False(featureFlagChecked)
		s.Zero(s.nodeBackend.NumTasksAdded())
	})

	s.Run("NilTimeSkippingInfoIsSafeNoOp", func() {
		s.nodeBackend = &MockNodeBackend{}
		// default GetExecutionInfo returns an empty WorkflowExecutionInfo => nil TimeSkippingInfo
		root := s.testComponentTree()

		var err error
		s.NotPanics(func() {
			err = root.closeTransactionHandleTimeSkipping(NewContext(context.Background(), root), true)
		})
		s.NoError(err, "an execution without time-skipping info must be a safe no-op")
	})

	s.Run("NonRootNodeIsNoOp", func() {
		s.nodeBackend = &MockNodeBackend{}
		s.nodeBackend.HandleNow = s.timeSource.Now
		s.timeSource.Update(time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC))
		root, err := s.newTestTree(map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{TypeId: testComponentTypeID},
					},
				},
			},
			"SubComponent1": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{TypeId: testSubComponent1TypeID},
					},
				},
			},
		})
		s.Require().NoError(err)
		child := root.children["SubComponent1"]
		s.Require().NotNil(child)
		s.Require().NotNil(child.parent, "must exercise a genuinely non-root node")

		// A non-root node is a benign no-op: it logs a warning (not an error) and returns nil.
		// The FailOnAnyUnexpectedError logger also asserts that no error-level log is emitted.
		var closeErr error
		s.NotPanics(func() {
			closeErr = child.closeTransactionHandleTimeSkipping(NewContext(context.Background(), child), true)
		})
		s.NoError(closeErr)
	})

	s.Run("ConfigDisabledAndGateNotImplemented_NoError", func() {
		s.nodeBackend = &MockNodeBackend{}
		executionInfo(&persistencespb.TimeSkippingInfo{
			Config: &commonpb.TimeSkippingConfig{Enabled: false},
		})
		root := s.testComponentTree()

		// Config disabled short-circuits before the gate check, so the missing
		// TimeSkippingRuntimeGate on TestComponent must not surface as an error.
		err := root.closeTransactionHandleTimeSkipping(NewContext(context.Background(), root), true)
		s.NoError(err)
	})

	s.Run("ConfigEnabledAndGateNotImplemented_InternalError", func() {
		s.nodeBackend = &MockNodeBackend{}
		s.nodeBackend.HandleIsTimeSkippingFeatureEnabled = func(ArchetypeID) bool { return true }
		executionInfo(&persistencespb.TimeSkippingInfo{
			Config: &commonpb.TimeSkippingConfig{Enabled: true},
		})
		metricsHandler := metricstest.NewCaptureHandler()
		capture := metricsHandler.StartCapture()
		defer metricsHandler.StopCapture(capture)
		s.metricsHandler = metricsHandler
		root := s.testComponentTree()

		tl, ok := s.logger.(*testlogger.TestLogger)
		s.Require().True(ok)
		tl.Expect(testlogger.Error, "does not implement TimeSkippingRuntimeGate")

		err := root.closeTransactionHandleTimeSkipping(NewContext(context.Background(), root), true)
		s.Require().Error(err, "enabled config with no gate implementation is a misconfiguration")
		var internalErr *serviceerror.Internal
		s.ErrorAs(err, &internalErr, "the error must be an internal service error")
		recordings := capture.Snapshot()[metrics.ExecutionTimeSkippingTransitionedErrorCounter.Name()]
		s.Require().Len(recordings, 1)
		s.Equal(testComponentName, recordings[0].Tags[metrics.ArchetypeTagName])
	})

	s.Run("FeatureFlagDisabled_LeavesStateUnchanged", func() {
		root := gateRoot(true)
		s.nodeBackend.HandleIsTimeSkippingFeatureEnabled = func(ArchetypeID) bool { return false }
		var recorded *TimeSkippingTransition
		s.nodeBackend.HandleRecordTimeSkippingTransition = func(tr *TimeSkippingTransition) { recorded = tr }

		err := root.closeTransactionHandleTimeSkipping(NewContext(context.Background(), root), true)
		s.NoError(err)
		s.Nil(recorded)
		s.True(s.nodeBackend.GetExecutionInfo().GetTimeSkippingInfo().GetConfig().GetEnabled())
		s.Zero(s.nodeBackend.NumTasksAdded())
	})

	s.Run("GateNotSkippable_NoStateChange", func() {
		root := gateRoot(false)
		var recorded *TimeSkippingTransition
		s.nodeBackend.HandleRecordTimeSkippingTransition = func(tr *TimeSkippingTransition) { recorded = tr }
		tl, ok := s.logger.(*testlogger.TestLogger)
		s.Require().True(ok)
		expectedLog := tl.Expect(
			testlogger.Debug,
			"chasm time skipping skipped because the execution is not skippable",
			tag.Archetype(testTimeSkippingComponentName),
		)

		err := root.closeTransactionHandleTimeSkipping(NewContext(context.Background(), root), true)
		s.NoError(err)
		s.True(expectedLog.Matched())
		s.Nil(recorded, "a gate that reports not-skippable must not record a transition")
		s.Equal(0, s.nodeBackend.NumTasksAdded(), "no timer tasks are regenerated when skipping is gated out")
	})

	s.Run("GateSkippableButTimerDue_NoStateChange", func() {
		root := gateRoot(true)
		root.serializedNode.GetMetadata().GetComponentAttributes().GetPureTasks()[0].ScheduledTime =
			timestamppb.New(baseTime)
		var recorded *TimeSkippingTransition
		s.nodeBackend.HandleRecordTimeSkippingTransition = func(tr *TimeSkippingTransition) { recorded = tr }
		tl, ok := s.logger.(*testlogger.TestLogger)
		s.Require().True(ok)
		expectedLog := tl.Expect(
			testlogger.Debug,
			"a pending task blocks chasm time skipping",
			tag.Archetype(testTimeSkippingComponentName),
			tag.String("chasm-task-type", testPureTaskFQN),
		)

		err := root.closeTransactionHandleTimeSkipping(NewContext(context.Background(), root), true)
		s.NoError(err)
		s.True(expectedLog.Matched())
		s.Nil(recorded, "a nil transition must be handled as no time skip")
		s.Equal(0, s.nodeBackend.NumTasksAdded(), "timer tasks are not regenerated when a timer is already due")
	})

	s.Run("ActiveCleanSubtree_NoStateChange", func() {
		root := gateRoot(true)
		root.subtreeIsDirty = false
		var recorded *TimeSkippingTransition
		s.nodeBackend.HandleRecordTimeSkippingTransition = func(tr *TimeSkippingTransition) { recorded = tr }

		err := root.closeTransactionHandleTimeSkipping(NewContext(context.Background(), root), true)
		s.NoError(err)
		s.Nil(recorded)
		s.Zero(s.nodeBackend.NumTasksAdded())
	})

	s.Run("TimerDueAfterContextCreated_NoStateChange", func() {
		root := gateRoot(true)
		root.subtreeIsDirty = true
		staleCtx := NewContext(context.Background(), root)
		s.timeSource.Update(baseTime.Add(time.Hour))
		var recorded *TimeSkippingTransition
		s.nodeBackend.HandleRecordTimeSkippingTransition = func(tr *TimeSkippingTransition) { recorded = tr }

		err := root.closeTransactionHandleTimeSkipping(staleCtx, true)
		s.NoError(err)
		s.Nil(recorded)
		s.Zero(s.nodeBackend.NumTasksAdded())
	})

	s.Run("ActiveDirtySubtree_SkipsToEarliestTimer", func() {
		root := gateRoot(true)
		root.subtreeIsDirty = true
		var recorded *TimeSkippingTransition
		s.nodeBackend.HandleRecordTimeSkippingTransition = func(tr *TimeSkippingTransition) { recorded = tr }
		tl, ok := s.logger.(*testlogger.TestLogger)
		s.Require().True(ok)
		expectedLog := tl.Expect(
			testlogger.Debug,
			"chasm time skipping transition recorded",
			tag.Archetype(testTimeSkippingComponentName),
		)

		err := root.closeTransactionHandleTimeSkipping(NewContext(context.Background(), root), true)
		s.NoError(err)
		s.True(expectedLog.Matched())
		s.Require().NotNil(recorded, "a skippable execution with a future timer must record a transition")
		s.True(recorded.IsValid())
		s.True(baseTime.Add(time.Hour).Equal(recorded.GetTargetTime()), "skips to the earliest future timer task")
		// Two side-effect timer tasks are each regenerated, plus the single earliest pure task
		// (only one physical pure task is generated regardless of pure-task count) => 3 total.
		s.Equal(3, s.nodeBackend.NumTasksAdded(), "two side-effect tasks and the earliest pure task are regenerated")
		s.Equal(baseTime.Add(time.Hour).UTC(), s.nodeBackend.LastDeletePureTaskCall(),
			"pure-task deletion is anchored at the earliest pure scheduled time")
	})

	for _, tc := range []struct {
		name           string
		subtreeIsDirty bool
		replicatedSkip bool
		expectedTasks  int
	}{
		{name: "PassiveCleanWithoutReplicatedSkip"},
		{name: "PassiveDirtyWithoutReplicatedSkip", subtreeIsDirty: true},
		{name: "PassiveCleanWithReplicatedSkip", replicatedSkip: true, expectedTasks: 3},
		{name: "PassiveDirtyWithReplicatedSkip", subtreeIsDirty: true, replicatedSkip: true, expectedTasks: 3},
	} {
		s.Run(tc.name, func() {
			root := gateRoot(true)
			root.subtreeIsDirty = tc.subtreeIsDirty
			if tc.replicatedSkip {
				root.MarkTotalTimeSkippedUpdatedInPassive()
			}
			var recorded *TimeSkippingTransition
			s.nodeBackend.HandleRecordTimeSkippingTransition = func(tr *TimeSkippingTransition) { recorded = tr }

			err := root.closeTransactionHandleTimeSkipping(NewContext(context.Background(), root), false)
			s.NoError(err)
			s.Nil(recorded, "passive transactions must not initiate a time skip even when the execution is skippable")
			s.Equal(tc.expectedTasks, s.nodeBackend.NumTasksAdded())
		})
	}

	s.Run("AccumulatedDurationCap_RejectsTransition", func() {
		root := gateRoot(true)
		executionInfo(&persistencespb.TimeSkippingInfo{
			Config:                     &commonpb.TimeSkippingConfig{Enabled: true},
			AccumulatedSkippedDuration: durationpb.New(time.Hour),
		})
		s.nodeBackend.HandleTimeSkippingMaxAccumulatedDuration = func() time.Duration { return 90 * time.Minute }
		var recorded *TimeSkippingTransition
		s.nodeBackend.HandleRecordTimeSkippingTransition = func(tr *TimeSkippingTransition) { recorded = tr }
		metricsHandler := metricstest.NewCaptureHandler()
		capture := metricsHandler.StartCapture()
		defer metricsHandler.StopCapture(capture)
		root.metricsHandler = metricsHandler

		err := root.closeTransactionHandleTimeSkipping(NewContext(context.Background(), root), true)
		s.NoError(err)
		s.Nil(recorded)
		s.Zero(s.nodeBackend.NumTasksAdded())
		s.Require().Len(capture.Snapshot()[metrics.ExecutionTimeSkippingTransitionedErrorCounter.Name()], 1)
	})

	s.Run("FastForwardReached_RecordsTransitionWithoutRegeneratingTasks", func() {
		root := gateRoot(true)
		executionInfo(&persistencespb.TimeSkippingInfo{
			Config: &commonpb.TimeSkippingConfig{Enabled: true},
			FastForwardInfo: &persistencespb.FastForwardInfo{
				TargetTime: timestamppb.New(baseTime),
			},
		})
		var recorded *TimeSkippingTransition
		s.nodeBackend.HandleRecordTimeSkippingTransition = func(tr *TimeSkippingTransition) { recorded = tr }

		err := root.closeTransactionHandleTimeSkipping(NewContext(context.Background(), root), true)
		s.NoError(err)
		s.Require().NotNil(recorded)
		s.True(recorded.IsValid())
		s.True(recorded.DisabledAfterFastForward)
		s.Zero(recorded.GetSkippedDuration())
		s.Zero(s.nodeBackend.NumTasksAdded(), "a zero-duration transition must not regenerate timer tasks")
	})
}

// TestFindTimeSkippingTarget covers timer selection across the whole tree: the earliest future
// timer wins, and an active fast-forward caps (and disables) the skip when it is the earliest target.
func (s *nodeSuite) TestFindTimeSkippingTarget() {
	baseTime := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

	// timerTask builds a timer-category task (non-visibility type, no destination).
	// transferTask builds an immediate/transfer task (no scheduled time) that
	// must never be treated as a skip target.
	timerTask := func(offset time.Duration) *persistencespb.ChasmComponentAttributes_Task {
		return &persistencespb.ChasmComponentAttributes_Task{
			TypeId:              testSideEffectTaskTypeID,
			ScheduledTime:       timestamppb.New(baseTime.Add(offset)),
			VersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
		}
	}
	transferTask := func() *persistencespb.ChasmComponentAttributes_Task {
		return &persistencespb.ChasmComponentAttributes_Task{
			TypeId:              testSideEffectTaskTypeID,
			VersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
		}
	}

	// buildRoot builds a single-root tree carrying the given side-effect and pure tasks, on a
	// fresh backend with the clock pinned to baseTime.
	buildRoot := func(sideEffect, pure []*persistencespb.ChasmComponentAttributes_Task) *Node {
		s.nodeBackend = &MockNodeBackend{}
		s.nodeBackend.HandleNow = s.timeSource.Now
		s.timeSource.Update(baseTime)
		root, err := s.newTestTree(map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId:          testComponentTypeID,
							SideEffectTasks: sideEffect,
							PureTasks:       pure,
						},
					},
				},
			},
		})
		s.NoError(err)
		return root
	}

	s.Run("NoTasksInvalidTransition", func() {
		root := buildRoot(nil, nil)
		tr := root.FindTimeSkippingTarget(NewContext(context.Background(), root))
		s.Require().NotNil(tr)
		s.Equal(baseTime, tr.CurrentTime)
		s.True(tr.GetTargetTime().IsZero())
		s.False(tr.IsValid())
	})

	s.Run("EarliestFutureTaskWins", func() {
		root := buildRoot(
			[]*persistencespb.ChasmComponentAttributes_Task{timerTask(2 * time.Hour)},
			[]*persistencespb.ChasmComponentAttributes_Task{timerTask(time.Hour), transferTask()},
		)
		tr := root.FindTimeSkippingTarget(NewContext(context.Background(), root))
		s.Require().NotNil(tr)
		s.True(tr.IsValid())
		s.Equal(baseTime.Add(time.Hour), tr.GetTargetTime(), "the earliest future timer across all task lists wins")
		s.False(tr.DisabledAfterFastForward)
	})

	s.Run("EarlierFastForwardCapsAndDisables", func() {
		root := buildRoot(nil, []*persistencespb.ChasmComponentAttributes_Task{timerTask(3 * time.Hour), transferTask()})
		s.nodeBackend.HandleGetExecutionInfo = func() *persistencespb.WorkflowExecutionInfo {
			return &persistencespb.WorkflowExecutionInfo{
				TimeSkippingInfo: &persistencespb.TimeSkippingInfo{
					FastForwardInfo: &persistencespb.FastForwardInfo{
						TargetTime: timestamppb.New(baseTime.Add(time.Hour)),
						HasReached: false,
					},
				},
			}
		}
		tr := root.FindTimeSkippingTarget(NewContext(context.Background(), root))
		s.Require().NotNil(tr)
		s.True(baseTime.Add(time.Hour).Equal(tr.GetTargetTime()),
			"an earlier fast-forward caps the skip below the later timer")
		s.True(tr.DisabledAfterFastForward, "reaching the fast-forward target disables time skipping")
	})
}

func (s *nodeSuite) TestPrepareCloseTransactionValidatesTimeSkippingTasks() {
	baseTime := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	s.timeSource.Update(baseTime)
	for _, tc := range []struct {
		name          string
		pure          bool
		valid         bool
		offset        time.Duration
		paused        bool
		validationErr error
	}{
		{name: "ValidPureTimer", pure: true, valid: true, offset: time.Hour},
		{name: "InvalidPureTimer", pure: true, offset: time.Hour},
		{name: "InvalidDuePureTimer", pure: true},
		{name: "ValidSideEffectTimer", valid: true, offset: time.Hour},
		{name: "InvalidSideEffectTimer", offset: time.Hour},
		{name: "InvalidDueSideEffectTimer"},
		{name: "PureValidationError", pure: true, validationErr: errors.New("validation failed")},
		{name: "SideEffectValidationError", validationErr: errors.New("validation failed")},
		{name: "PausedComponentTimer", pure: true, paused: true},
	} {
		s.Run(tc.name, func() {
			attrs := &persistencespb.ChasmComponentAttributes{TypeId: testComponentTypeID}
			task := &persistencespb.ChasmComponentAttributes_Task{
				TypeId: testSideEffectTaskTypeID, ScheduledTime: timestamppb.New(baseTime.Add(tc.offset)),
			}
			if tc.pure {
				task.TypeId = testPureTaskTypeID
				attrs.PureTasks = []*persistencespb.ChasmComponentAttributes_Task{task}
				if !tc.paused {
					s.testLibrary.mockPureTaskHandler.EXPECT().
						Validate(gomock.Any(), gomock.Any(), TaskInvocation{TaskAttributes: TaskAttributes{
							ScheduledTime: baseTime.Add(tc.offset),
						}}, gomock.Any()).Return(tc.valid, tc.validationErr)
				}
			} else {
				attrs.SideEffectTasks = []*persistencespb.ChasmComponentAttributes_Task{task}
				s.testLibrary.mockSideEffectTaskHandler.EXPECT().
					Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(tc.valid, tc.validationErr)
			}
			state := &protoMessageType{}
			if tc.paused {
				state.Status = enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT
			}
			data, err := encodeChasmBlob(state)
			s.NoError(err)
			serialized := &persistencespb.ChasmNode{
				Data: data,
				Metadata: &persistencespb.ChasmNodeMetadata{
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{ComponentAttributes: attrs},
				},
			}
			root, err := s.newTestTree(map[string]*persistencespb.ChasmNode{"": serialized})
			s.NoError(err)

			_, err = root.Component(NewMutableContext(s.T().Context(), root), ComponentRef{})
			s.NoError(err)
			err = root.PrepareCloseTransaction(s.T().Context(), true)
			if tc.validationErr != nil {
				s.ErrorIs(err, tc.validationErr)
				s.Nil(root.preparedCloseTransaction)
			} else {
				s.NoError(err)
				expectedNode := common.CloneProto(root.serializedNode)
				transition := root.FindTimeSkippingTarget(NewContext(s.T().Context(), root))
				s.ProtoEqual(expectedNode, root.serializedNode)
				expected := NewTimeSkippingTransition(baseTime)
				if tc.valid {
					expected.TrackEarliestFutureTime(baseTime.Add(tc.offset))
				}
				s.Equal(expected, transition)
				_, err = root.FinishCloseTransaction(s.T().Context(), true)
				s.NoError(err)
				s.False(root.IsDirty())
			}
		})
	}
}

// TestRegenerateTimerTasksForTimeSkipping verifies task regeneration: every timer side-effect task
// is re-created (non-timer ones are skipped), only the single earliest pure task across the tree
// gets a physical pure task, and pure-task deletion is anchored at the earliest scheduled time (or
// the maximum key when there are no pure tasks).
func (s *nodeSuite) TestRegenerateTimerTasksForTimeSkipping() {
	baseTime := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

	s.Run("RegeneratesSideEffectTimersAndEarliestPureTask", func() {
		s.nodeBackend = &MockNodeBackend{}
		s.nodeBackend.HandleNow = s.timeSource.Now
		s.timeSource.Update(baseTime)

		root, err := s.newTestTree(map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
							SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{
								{ // timer side-effect task, already-created status must be reset & regenerated
									TypeId:                    testSideEffectTaskTypeID,
									ScheduledTime:             timestamppb.New(baseTime.Add(2 * time.Hour)),
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
									VersionedTransitionOffset: 1,
									PhysicalTaskStatus:        physicalTaskStatusCreated,
								},
								{ // transfer (no scheduled time) task: not a timer, must be skipped
									TypeId:                    testSideEffectTaskTypeID,
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
									VersionedTransitionOffset: 2,
									PhysicalTaskStatus:        physicalTaskStatusCreated,
								},
							},
							PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
								{ // later pure task on the root
									TypeId:                    testPureTaskTypeID,
									ScheduledTime:             timestamppb.New(baseTime.Add(2 * time.Hour)),
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
									VersionedTransitionOffset: 3,
									PhysicalTaskStatus:        physicalTaskStatusCreated,
								},
							},
						},
					},
				},
			},
			"SubComponent1": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testSubComponent1TypeID,
							PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
								{ // earliest pure task across the tree
									TypeId:                    testPureTaskTypeID,
									ScheduledTime:             timestamppb.New(baseTime.Add(time.Hour)),
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
									VersionedTransitionOffset: 1,
									PhysicalTaskStatus:        physicalTaskStatusNone,
								},
							},
						},
					},
				},
			},
		})
		s.NoError(err)

		s.NoError(root.regenerateTimerTasksForTimeSkipping())

		// One physical task for the timer side-effect task + one for the single earliest pure task.
		s.Equal(2, s.nodeBackend.NumTasksAdded())
		s.Equal(baseTime.Add(time.Hour).UTC(), s.nodeBackend.LastDeletePureTaskCall(),
			"pure-task deletion is anchored at the earliest pure scheduled time")

		rootAttrs := root.serializedNode.Metadata.GetComponentAttributes()
		s.Equal(physicalTaskStatusCreated, rootAttrs.SideEffectTasks[0].PhysicalTaskStatus,
			"the timer side-effect task must be regenerated")
		s.Equal(physicalTaskStatusCreated, rootAttrs.SideEffectTasks[1].PhysicalTaskStatus,
			"the non-timer side-effect task is untouched and keeps its created status")
		s.Equal(physicalTaskStatusCreated, rootAttrs.PureTasks[0].PhysicalTaskStatus,
			"a non-earliest pure task is left untouched and not regenerated")

		childAttrs := root.children["SubComponent1"].serializedNode.Metadata.GetComponentAttributes()
		s.Equal(physicalTaskStatusCreated, childAttrs.PureTasks[0].PhysicalTaskStatus,
			"the earliest pure task gets a physical task")
	})

	s.Run("NoPureTasksDeletesWithMaximumKey", func() {
		s.nodeBackend = &MockNodeBackend{}
		s.nodeBackend.HandleNow = s.timeSource.Now
		s.timeSource.Update(baseTime)

		root, err := s.newTestTree(map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
							SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{
								{
									TypeId:                    testSideEffectTaskTypeID,
									ScheduledTime:             timestamppb.New(baseTime.Add(time.Hour)),
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
									VersionedTransitionOffset: 1,
									PhysicalTaskStatus:        physicalTaskStatusNone,
								},
							},
						},
					},
				},
			},
		})
		s.NoError(err)

		s.NoError(root.regenerateTimerTasksForTimeSkipping())

		s.Equal(1, s.nodeBackend.NumTasksAdded(), "only the side-effect timer task is regenerated")
		s.Equal(tasks.MaximumKey.FireTime, s.nodeBackend.LastDeletePureTaskCall(),
			"with no pure tasks, deletion sweeps up to the maximum key")
	})

	s.Run("RegeneratesAlreadyCreatedEarliestPureTask", func() {
		// The earliest pure task already carries physicalTaskStatusCreated from a prior
		// transaction. Regeneration must reset it so closeTransactionGeneratePhysicalPureTask
		// does not short-circuit and instead re-adds the physical task at the skipped time.
		s.nodeBackend = &MockNodeBackend{}
		s.nodeBackend.HandleNow = s.timeSource.Now
		s.timeSource.Update(baseTime)

		root, err := s.newTestTree(map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
							PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
								{
									TypeId:                    testPureTaskTypeID,
									ScheduledTime:             timestamppb.New(baseTime.Add(time.Hour)),
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
									VersionedTransitionOffset: 1,
									PhysicalTaskStatus:        physicalTaskStatusCreated,
								},
							},
						},
					},
				},
			},
		})
		s.NoError(err)

		s.NoError(root.regenerateTimerTasksForTimeSkipping())

		s.Equal(1, s.nodeBackend.NumTasksAdded(),
			"the already-created earliest pure task is reset and regenerated, not short-circuited")
		s.Equal(baseTime.Add(time.Hour).UTC(), s.nodeBackend.LastDeletePureTaskCall(),
			"pure-task deletion is anchored at the earliest pure scheduled time")

		rootAttrs := root.serializedNode.Metadata.GetComponentAttributes()
		s.Equal(physicalTaskStatusCreated, rootAttrs.PureTasks[0].PhysicalTaskStatus,
			"the regenerated earliest pure task ends up created again")
	})
}

// TestCloseTransaction_MarkTotalTimeSkippedUpdatedInPassive verifies the passive path: after a
// skip transition is applied via replication, MutableState calls MarkTotalTimeSkippedUpdatedInPassive
// so the next CloseTransaction re-stamps pending timer/pure physical tasks against the replicated
// accumulated skip. Without the flag those already-created tasks are left untouched (nothing to do);
// with the flag they are regenerated, and the flag is cleared afterwards.
func (s *nodeSuite) TestCloseTransaction_MarkTotalTimeSkippedUpdatedInPassive() {
	baseTime := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

	// newTree builds a root component holding one timer side-effect task and one pure task, both
	// already physicalTaskStatusCreated (as if generated under the old skip in a prior transaction).
	newTree := func() *Node {
		s.nodeBackend = &MockNodeBackend{}
		s.nodeBackend.HandleNow = s.timeSource.Now
		s.timeSource.Update(baseTime)

		sideEffectTaskData, err := encodeChasmBlob(&commonpb.Payload{})
		s.NoError(err)
		pureTaskData, err := encodeChasmBlob(&TestPureTask{})
		s.NoError(err)

		root, err := s.newTestTree(map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition:    &persistencespb.VersionedTransition{TransitionCount: 1},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
							SideEffectTasks: []*persistencespb.ChasmComponentAttributes_Task{
								{
									TypeId:                    testSideEffectTaskTypeID,
									Data:                      sideEffectTaskData,
									ScheduledTime:             timestamppb.New(baseTime.Add(time.Hour)),
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
									VersionedTransitionOffset: 1,
									PhysicalTaskStatus:        physicalTaskStatusCreated,
								},
							},
							PureTasks: []*persistencespb.ChasmComponentAttributes_Task{
								{
									TypeId:                    testPureTaskTypeID,
									Data:                      pureTaskData,
									ScheduledTime:             timestamppb.New(baseTime.Add(time.Hour)),
									VersionedTransition:       &persistencespb.VersionedTransition{TransitionCount: 1},
									VersionedTransitionOffset: 2,
									PhysicalTaskStatus:        physicalTaskStatusCreated,
								},
							},
						},
					},
				},
			},
		})
		s.NoError(err)
		return root
	}

	for _, tc := range []struct {
		name           string
		isActive       bool
		subtreeIsDirty bool
		replicatedSkip bool
		expectedTasks  int
	}{
		{name: "PassiveCleanWithoutReplicatedSkip"},
		{name: "PassiveDirtyWithoutReplicatedSkip", subtreeIsDirty: true},
		{name: "PassiveCleanWithReplicatedSkip", replicatedSkip: true, expectedTasks: 2},
		{name: "PassiveDirtyWithReplicatedSkip", subtreeIsDirty: true, replicatedSkip: true, expectedTasks: 2},
		{name: "ActiveCleanIgnoresPassiveMarker", isActive: true, replicatedSkip: true},
		{name: "ActiveDirtyIgnoresPassiveMarker", isActive: true, subtreeIsDirty: true, replicatedSkip: true},
	} {
		s.Run(tc.name, func() {
			root := newTree()
			root.subtreeIsDirty = tc.subtreeIsDirty
			if tc.subtreeIsDirty {
				s.testLibrary.mockSideEffectTaskHandler.EXPECT().
					Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil)
				s.testLibrary.mockPureTaskHandler.EXPECT().
					Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil)
			}
			if tc.replicatedSkip {
				root.MarkTotalTimeSkippedUpdatedInPassive()
			}

			_, err := root.CloseTransaction(context.Background(), tc.isActive)
			s.NoError(err)
			s.False(root.totalTimeSkippedUpdatedInPassive,
				"the flag is reset after the transaction closes")
			s.Equal(tc.expectedTasks, s.nodeBackend.NumTasksAdded())
			if tc.expectedTasks == 0 {
				return
			}

			var sideEffectTimers, pureTimers int
			for _, task := range s.nodeBackend.TasksByCategory[tasks.CategoryTimer] {
				switch task.(type) {
				case *tasks.ChasmTask:
					sideEffectTimers++
				case *tasks.ChasmTaskPure:
					pureTimers++
				default:
				}
			}
			s.Equal(1, sideEffectTimers, "the side-effect timer physical task is regenerated")
			s.Equal(1, pureTimers, "the single earliest pure physical task is regenerated")

			rootAttrs := root.serializedNode.Metadata.GetComponentAttributes()
			s.Equal(physicalTaskStatusCreated, rootAttrs.SideEffectTasks[0].PhysicalTaskStatus)
			s.Equal(physicalTaskStatusCreated, rootAttrs.PureTasks[0].PhysicalTaskStatus)
		})
	}
}

func TestTransactionState_EveryFieldCovered(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name   string
		field  string
		change func(*transactionState)
		// ignored is set for fields that hasPendingWrites intentionally ignores.
		ignored bool
	}{
		{name: "mutation updated", field: "mutation", change: func(s *transactionState) {
			s.mutation.UpdatedNodes["path"] = &persistencespb.ChasmNode{}
		}},
		{name: "mutation deleted", field: "mutation", change: func(s *transactionState) {
			s.mutation.DeletedNodes["path"] = struct{}{}
		}},
		{name: "system mutation updated", field: "systemMutation", change: func(s *transactionState) {
			s.systemMutation.UpdatedNodes["path"] = &persistencespb.ChasmNode{}
		}},
		{name: "system mutation deleted", field: "systemMutation", change: func(s *transactionState) {
			s.systemMutation.DeletedNodes["path"] = struct{}{}
		}},
		{name: "new tasks", field: "newTasks", change: func(s *transactionState) {
			s.newTasks["component"] = []taskWithAttributes{{}}
		}},
		{name: "speculative task removals", field: "speculativeTaskRemovals", change: func(s *transactionState) {
			s.speculativeTaskRemovals = map[*Node]bool{&Node{}: true}
		}},
		{name: "immediate pure tasks", field: "immediatePureTasks", change: func(s *transactionState) {
			s.immediatePureTasks["component"] = []taskWithAttributes{{}}
		}},
		{name: "pending request links", field: "pendingRequestLinks", change: func(s *transactionState) {
			s.pendingRequestLinks["component"] = map[string][]*commonpb.Link{"request-id": nil}
		}},
		{name: "pending user metadata", field: "pendingUserMetadata", change: func(s *transactionState) {
			s.pendingUserMetadata["component"] = &sdkpb.UserMetadata{}
		}},
		{name: "needs pointer resolution", field: "needsPointerResolution", change: func(s *transactionState) {
			s.needsPointerResolution = true
		}},
		{name: "total time skipped updated in passive", field: "totalTimeSkippedUpdatedInPassive", change: func(s *transactionState) {
			s.totalTimeSkippedUpdatedInPassive = true
		}},
		{name: "workflow time-skipping task regeneration", field: "needsTimeSkippingTaskRegenForWorkflows", change: func(s *transactionState) {
			s.needsTimeSkippingTaskRegenForWorkflows = true
		}},
		{name: "prepared close transaction", field: "preparedCloseTransaction", change: func(s *transactionState) {
			s.preparedCloseTransaction = &preparedCloseTransaction{}
		}},
		{name: "speculative transition pending", field: "speculativeTransitionPending", change: func(s *transactionState) {
			s.speculativeTransitionPending = true
		}},
		{name: "speculative transition failover version", field: "speculativeTransitionFailoverVersion", change: func(s *transactionState) {
			// Only read while speculativeTransitionPending is set, which hasPendingWrites checks.
			s.speculativeTransitionFailoverVersion = 7
		}, ignored: true},
		{name: "auto persist deadline", field: "autoPersistDeadline", change: func(s *transactionState) {
			// Only read while speculativeTransitionPending is set, which hasPendingWrites checks.
			s.autoPersistDeadline = time.Unix(1, 0)
		}, ignored: true},
	}

	covered := make(map[string]bool)
	for _, tc := range testCases {
		covered[tc.field] = true
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newTransactionState()
			require.False(t, s.hasPendingWrites())

			tc.change(&s)
			require.Equal(t, !tc.ignored, s.hasPendingWrites())

			s.clearTransactionState()
			require.Equal(t, newTransactionState(), s)
		})
	}

	stateType := reflect.TypeFor[transactionState]()
	for field := range stateType.Fields() {
		name := field.Name
		require.True(t, covered[name], "transactionState.%s has no test case; handle it in clearTransactionState and hasPendingWrites, then add one", name)
	}
}
