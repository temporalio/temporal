package testonlyfailpoint

import (
	"context"

	"go.temporal.io/testx/failpoint"
)

type (
	Registry          = failpoint.Registry
	Failpoint[T any]  = failpoint.Failpoint[T]
	FaultFailpoint    = failpoint.FaultFailpoint
	SwitchFailpoint   = failpoint.SwitchFailpoint
	Handle            = failpoint.Handle
	KeyOf[F Handle]   = failpoint.KeyOf[F]
	Option            = failpoint.Option
	Recurrence        = failpoint.Recurrence
	Gate              = failpoint.Gate
	Dimension         = failpoint.Dimension
	ScopeValue        = failpoint.ScopeValue
	Scope             = failpoint.Scope
	Matcher           = failpoint.Matcher
	KeyOption         = failpoint.KeyOption
	Action            = failpoint.Action
	Event             = failpoint.Event
	Decision          = failpoint.Decision
	Fire              = failpoint.Fire
	Activation        = failpoint.Activation
	KeyClass          = failpoint.KeyClass
	KeyKind           = failpoint.KeyKind
	KeyInfo           = failpoint.KeyInfo
	KeyRegistrations  = failpoint.KeyRegistrations
	RegistrationState = failpoint.RegistrationState
	Args2[A, B any]   = failpoint.Args2[A, B]
	Result[T any]     = failpoint.Result[T]
	KeyPattern        = failpoint.KeyPattern
	Rule              = failpoint.Rule
	RuleSet           = failpoint.RuleSet
	Fault             = failpoint.Fault
	Delay             = failpoint.Delay
	RuleSpec          = failpoint.RuleSpec
	RuleSetSpec       = failpoint.RuleSetSpec
	FaultSpec         = failpoint.FaultSpec
	DelaySpec         = failpoint.DelaySpec
	ErrorNames        = failpoint.ErrorNames
	RuleSetApplier    = failpoint.RuleSetApplier
	ApplyResult       = failpoint.ApplyResult
)

const (
	Once              = failpoint.Once
	ActionNone        = failpoint.ActionNone
	ActionReturn      = failpoint.ActionReturn
	ActionCall        = failpoint.ActionCall
	ActionBlock       = failpoint.ActionBlock
	ActionPause       = failpoint.ActionPause
	ActionPanic       = failpoint.ActionPanic
	KeyClassWildcard  = failpoint.KeyClassWildcard
	KeyClassExactOnly = failpoint.KeyClassExactOnly
	KeyKindSwitch     = failpoint.KeyKindSwitch
	KeyKindFault      = failpoint.KeyKindFault
)

var (
	NewRegistry       = failpoint.NewRegistry
	FromCtx           = failpoint.FromCtx
	Registries        = failpoint.Registries
	Times             = failpoint.Times
	OnLastFire        = failpoint.OnLastFire
	ErrNotBlocked     = failpoint.ErrNotBlocked
	NewDimension      = failpoint.NewDimension
	AnyScope          = failpoint.AnyScope
	WithScope         = failpoint.WithScope
	ScopeFrom         = failpoint.ScopeFrom
	MatchScope        = failpoint.MatchScope
	ExactOnly         = failpoint.ExactOnly
	Keys              = failpoint.Keys
	LookupKey         = failpoint.LookupKey
	DecodeRules       = failpoint.DecodeRules
	ErrorName         = failpoint.ErrorName
	ResolveError      = failpoint.ResolveError
	NewRuleSetApplier = failpoint.NewRuleSetApplier
)

// WithRegistry appends a registry to the context when enabled. A nil registry is ignored.
func WithRegistry(ctx context.Context, registry *Registry) context.Context {
	if !Enabled {
		return ctx
	}
	return failpoint.WithRegistry(ctx, registry)
}

// DeclareError makes err nameable by rules and returns it unchanged. Call it at package level.
func DeclareError(name string, err error) error {
	//nolint:failpointlint // The error is declared at the caller's package level.
	return failpoint.DeclareError(name, err)
}

// New creates a disabled failpoint for key. Register it with [Registry.Set].
func New[F Handle](key KeyOf[F]) F {
	return failpoint.New(key)
}

// When fires an action only when pred accepts the execution argument.
func When[A any](pred func(A) bool) Option {
	return failpoint.When(pred)
}
