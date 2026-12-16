package chasm

import (
	"fmt"
	"maps"
	"reflect"
	"time"

	"github.com/dgryski/go-farm"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/searchattribute/sadefs"
)

type (
	RegistrableComponent struct {
		componentType string
		goType        reflect.Type

		// Following three fields are initialized when the component is registered to a library.
		library     namer
		componentID uint32
		fqn         string

		ephemeral        bool
		singleCluster    bool
		detached         bool
		recordPrincipals func(*namespace.Namespace) bool
		executionType    enumspb.ExecutionType // May be unset, defaulting to UNSPECIFIED.
		retention        func(*namespace.Namespace) time.Duration

		searchAttributesMapper *VisibilitySearchAttributesMapper

		contextValues map[any]any

		speculativeOptions func(*namespace.Namespace) SpeculativeOptions
	}

	// SpeculativeOptions configures how executions of an archetype handle [WithSpeculative]
	// transitions.
	SpeculativeOptions struct {
		// EnableTasks runs the tasks a speculative transition adds from memory while the execution stays
		// cached: scheduled pure tasks from a memory wake-up, and side-effect tasks from the shard's in-memory
		// queue. The options callback must return the same value for the lifetime of an execution.
		//
		// The tasks are logical tasks of their components either way, and the transition that persists the
		// speculative changes creates their durable physical tasks. Running them from memory is best effort:
		//   - A side-effect task is lost with the cached execution, and runs again from its durable task.
		//   - A failed side-effect task is retried once.
		//   - A task may run more than once.
		EnableTasks bool

		// AutoPersist persists a pending speculative transition after a while. It is read when a
		// speculative transition starts a new unpersisted window.
		AutoPersist AutoPersistOptions
	}

	// AutoPersistOptions configures [SpeculativeOptions.AutoPersist].
	AutoPersistOptions struct {
		// MaxUnpersistedDuration is how long a speculative transition may stay unpersisted before it is
		// persisted. It is a soft max: persisting can take slightly longer. Zero or less turns auto
		// persist off, leaving the transition pending until the next normal transition.
		MaxUnpersistedDuration time.Duration
	}

	RegistrableComponentOption func(*RegistrableComponent)
)

func NewRegistrableComponent[C Component](
	componentType string,
	opts ...RegistrableComponentOption,
) *RegistrableComponent {
	rc := &RegistrableComponent{
		componentType: componentType,
		goType:        reflect.TypeFor[C](),
	}
	for _, opt := range opts {
		opt(rc)
	}
	return rc
}

func WithEphemeral() RegistrableComponentOption {
	return func(rc *RegistrableComponent) {
		rc.ephemeral = true
	}
}

// Is there any use case where we don't want to replicate certain instances of a archetype?
func WithSingleCluster() RegistrableComponentOption {
	return func(rc *RegistrableComponent) {
		rc.singleCluster = true
	}
}

// WithDetached marks the registrable component as detached. Detached components ignore
// parent lifecycle validation, allowing them to continue operating when their
// parent is closed/terminated.
// If a registrable component is not detached by default, a component definition
// can specify its child as detached via ComponentFieldDetached() option.
func WithDetached() RegistrableComponentOption {
	return func(rc *RegistrableComponent) {
		rc.detached = true
	}
}

// IsDetached returns true if the component type is registered as detached.
func (rc *RegistrableComponent) IsDetached() bool {
	return rc.detached
}

// WithRecordPrincipals records, on the root component, the principal of the caller that
// creates an execution and of the caller that closes it. It only has an effect on a component
// registered as the root of an execution. Archetypes opt in because the principals are stored
// on every execution; workflows record principals on their history events instead.
func WithRecordPrincipals(
	enabled func(*namespace.Namespace) bool,
) RegistrableComponentOption {
	return func(rc *RegistrableComponent) {
		rc.recordPrincipals = enabled
	}
}

// WithSpeculativeOptions sets how executions of this archetype handle [WithSpeculative] transitions.
// Each field documents when it is read. It only has an effect on a component registered as the root
// of an execution.
func WithSpeculativeOptions(
	speculativeOptions func(*namespace.Namespace) SpeculativeOptions,
) RegistrableComponentOption {
	return func(rc *RegistrableComponent) {
		rc.speculativeOptions = speculativeOptions
	}
}

// WithExecutionType declares how executions of this archetype are named outside of CHASM, e.g. in
// the links that address them. It only has an effect on a component registered as the root of an
// execution; components nested inside an execution are named by their path within it.
//
// An archetype registered without this option has no external representation, and reports
// [enumspb.EXECUTION_TYPE_UNSPECIFIED].
func WithExecutionType(
	executionType enumspb.ExecutionType,
) RegistrableComponentOption {
	return func(rc *RegistrableComponent) {
		rc.executionType = executionType
	}
}

// WithRetention overrides how long closed executions of this archetype are kept before deletion.
// The function is evaluated when an execution closes. It only has an effect on a component registered
// as the root of an execution.
//
// The returned value replaces the namespace retention and may be shorter or longer than it, but is
// floored at the namespace min retention. A non-positive value falls back to the namespace retention.
func WithRetention(
	retention func(*namespace.Namespace) time.Duration,
) RegistrableComponentOption {
	return func(rc *RegistrableComponent) {
		rc.retention = retention
	}
}

// SpeculativeOptions returns the speculative options registered via WithSpeculativeOptions for the
// given namespace. It returns the zero value when none are registered.
func (rc *RegistrableComponent) SpeculativeOptions(ns *namespace.Namespace) SpeculativeOptions {
	if rc.speculativeOptions == nil {
		return SpeculativeOptions{}
	}
	return rc.speculativeOptions(ns)
}

// Retention returns the retention registered via WithRetention for the given namespace, and
// whether one is registered and positive.
func (rc *RegistrableComponent) Retention(ns *namespace.Namespace) (time.Duration, bool) {
	if rc.retention == nil {
		return 0, false
	}
	retention := rc.retention(ns)
	if retention <= 0 {
		return 0, false
	}
	return retention, true
}

// WithBusinessIDAlias allows specifying the business ID alias of the component.
// This option must be specified if the archetype uses the Visibility component.
func WithBusinessIDAlias(
	alias string,
) RegistrableComponentOption {
	return func(rc *RegistrableComponent) {
		if rc.searchAttributesMapper == nil {
			rc.searchAttributesMapper = newVisibilitySearchAttributesMapper()
		}
		if _, ok := rc.searchAttributesMapper.aliasToField[alias]; ok {
			//nolint:forbidigo
			panic(fmt.Sprintf("registrable component validation error: business ID alias %q is already defined as a search attribute", alias))
		}
		if _, ok := rc.searchAttributesMapper.systemAliasToField[alias]; ok {
			//nolint:forbidigo
			panic(fmt.Sprintf("registrable component validation error: business ID alias %q is already defined as a system search attribute", alias))
		}
		rc.searchAttributesMapper.systemAliasToField[alias] = sadefs.WorkflowID
		rc.searchAttributesMapper.fieldToAlias[sadefs.WorkflowID] = alias
		rc.searchAttributesMapper.saTypeMap[sadefs.WorkflowID] = enumspb.INDEXED_VALUE_TYPE_KEYWORD
	}
}

func WithSearchAttributes(
	searchAttributes ...SearchAttribute,
) RegistrableComponentOption {
	return func(rc *RegistrableComponent) {
		if len(searchAttributes) == 0 {
			return
		}

		if rc.searchAttributesMapper == nil {
			rc.searchAttributesMapper = newVisibilitySearchAttributesMapper()
		}

		for _, sa := range searchAttributes {
			alias := sa.definition().alias
			field := sa.definition().field
			valueType := sa.definition().valueType

			// An identity-mapped system search attribute (alias == field, e.g. TaskQueue,
			// ExecutionTime) overrides that system column directly, so it is recorded only in
			// overriddenSystemFields; queries resolve via the system column.
			if field == alias && sadefs.IsSystem(field) {
				if !sadefs.IsChasmOverridableSystem(field) {
					//nolint:forbidigo
					panic(fmt.Sprintf("registrable component validation error: system search attribute %q cannot be overridden by a CHASM component", field))
				}
				if _, ok := rc.searchAttributesMapper.overriddenSystemFields[field]; ok {
					//nolint:forbidigo
					panic(fmt.Sprintf("registrable component validation error: system search attribute override %q is already defined", field))
				}
				rc.searchAttributesMapper.overriddenSystemFields[field] = valueType
				continue
			}

			if sadefs.IsChasmSystem(alias) {
				//nolint:forbidigo
				panic(fmt.Sprintf("registrable component validation error: CHASM search attribute alias %q is a CHASM system search attribute", alias))
			}
			if !sadefs.IsSystem(alias) && sadefs.IsReserved(alias) {
				//nolint:forbidigo
				panic(fmt.Sprintf("registrable component validation error: CHASM search attribute alias %q is a reserved search attribute", alias))
			}

			if _, ok := rc.searchAttributesMapper.systemAliasToField[alias]; ok {
				//nolint:forbidigo
				panic(fmt.Sprintf("registrable component validation error: CHASM search attribute alias %q is already defined as a system search attribute alias", alias))
			}
			if _, ok := rc.searchAttributesMapper.aliasToField[alias]; ok {
				//nolint:forbidigo
				panic(fmt.Sprintf("registrable component validation error: search attribute alias %q is already defined", alias))
			}
			if _, ok := rc.searchAttributesMapper.fieldToAlias[field]; ok {
				//nolint:forbidigo
				panic(fmt.Sprintf("registrable component validation error: search attribute field %q is already defined", field))
			}

			rc.searchAttributesMapper.aliasToField[alias] = field
			rc.searchAttributesMapper.fieldToAlias[field] = alias
			rc.searchAttributesMapper.saTypeMap[field] = valueType
		}
	}
}

// WithContextValues allows specifying key-value pairs that will be available in the Context
// via the Value() method whenever the chasm framework starts, updates, reads, polls, executes or
// validates tasks on a component.
//
// This is useful for propagating values needed for those processing logic but are not avaiable via the
// component's struct definition, such as configurations.
//
// Keys need to be globally unique across components. Conflicting keys across will cause component registration to fail.
//
// Manually added key-value pairs via ContextWithValue() will take precedence over registered context values.
func WithContextValues(
	keyVals map[any]any,
) RegistrableComponentOption {
	return func(rc *RegistrableComponent) {
		if rc.contextValues == nil {
			rc.contextValues = make(map[any]any, len(keyVals))
		}
		maps.Copy(rc.contextValues, keyVals)
	}
}

func (rc *RegistrableComponent) registerToLibrary(
	library namer,
) (string, uint32, error) {
	if rc.library != nil {
		return "", 0, fmt.Errorf("component %s is already registered in library %s", rc.componentType, rc.library.Name())
	}

	rc.library = library
	rc.fqn = FullyQualifiedName(rc.library.Name(), rc.componentType)
	rc.componentID = GenerateTypeID(rc.fqn)
	return rc.fqn, rc.componentID, nil
}

// SearchAttributesMapper returns the search attributes mapper for this component.
func (rc *RegistrableComponent) SearchAttributesMapper() *VisibilitySearchAttributesMapper {
	return rc.searchAttributesMapper
}

// GenerateTypeID generates a unique 32-bit identifier from a fully qualified name (FQN).
// The generated ID is used to uniquely identify components and tasks within the CHASM framework. The same FQN will
// always produce the same ID.
func GenerateTypeID(fqn string) uint32 {
	return farm.Fingerprint32([]byte(fqn))
}

// hasBusinessIDAlias returns true if the component has a businessID alias configured
// via WithBusinessIDAlias option.
func (rc *RegistrableComponent) hasBusinessIDAlias() bool {
	if rc.searchAttributesMapper == nil {
		return false
	}
	_, ok := rc.searchAttributesMapper.fieldToAlias[sadefs.WorkflowID]
	return ok
}

// GoType returns the reflect.Type of the component's Go struct.
func (rc *RegistrableComponent) GoType() reflect.Type {
	return rc.goType
}

// ID returns the component type ID. It is only meaningful once the component is registered to a library.
func (rc *RegistrableComponent) ID() uint32 {
	return rc.componentID
}

// FullyQualifiedName returns the fully qualified name of the component, which is a combination of
// the library name and the component type.
func (rc *RegistrableComponent) FullyQualifiedName() string {
	return rc.fqType()
}

// fqType returns the fully qualified name of the component, which is a combination of
// the library name and the component type. This is used to uniquely identify
// the component in the registry.
func (rc *RegistrableComponent) fqType() string {
	if rc.fqn == "" {
		// this should never happen because the component is only accessible from the library.
		panic("component is not registered to a library")
	}
	return rc.fqn
}
