package failpoint

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// RuleSetSpec is a RuleSet as data, for a configuration file.
type RuleSetSpec struct {
	// Seed makes the decisions repeatable. Nil: Resolve uses its fallback seed.
	Seed  *uint64    `json:"seed"`
	Rules []RuleSpec `json:"rules"`
}

// Resolve turns the spec into a RuleSet. dimensions maps the names a Scope may use to their
// dimensions. The set has the spec's seed, or fallbackSeed if the spec has none. Resolve returns an
// error if a scope is not valid for the dimensions or the rules are not valid for
// Registry.SetRules, and the error says which rule it is. The errors that a rule names must be
// declared with DeclareError.
func (s RuleSetSpec) Resolve(dimensions map[string]Dimension, fallbackSeed uint64) (RuleSet, error) {
	rules := make([]Rule, len(s.Rules))
	for i, rs := range s.Rules {
		rule, err := rs.resolve(dimensions)
		if err != nil {
			return RuleSet{}, fmt.Errorf("invalid failpoint rule %d (%q): %w", i, rs.Key, err)
		}
		rules[i] = rule
	}
	// The rules are validated as Registry.SetRules will validate them.
	set := RuleSet{Seed: fallbackSeed, Rules: rules}
	if s.Seed != nil {
		set.Seed = *s.Seed
	}
	if err := set.validate(); err != nil {
		return RuleSet{}, fmt.Errorf("invalid failpoint rules: %w", err)
	}
	return set, nil
}

func (rs RuleSpec) resolve(dimensions map[string]Dimension) (Rule, error) {
	matcher, err := rs.matcher(dimensions)
	if err != nil {
		return Rule{}, err
	}
	activation, err := requiredProbability("activationProbability", rs.ActivationProbability)
	if err != nil {
		return Rule{}, err
	}
	fire, err := requiredProbability("fireProbability", rs.FireProbability)
	if err != nil {
		return Rule{}, err
	}
	rule := Rule{
		Key:                   KeyPattern(rs.Key),
		Scope:                 matcher,
		ActivationProbability: activation,
		FireProbability:       fire,
	}
	if rs.faultsIsNull {
		return Rule{}, errors.New("faults must not be null")
	}
	if rs.errorsIsNull {
		return Rule{}, errors.New("errors must not be null")
	}
	if rs.delayIsNull {
		return Rule{}, errors.New("delay must not be null")
	}
	if rs.Delay != nil && rs.Errors != nil {
		return Rule{}, errors.New("errors is not allowed with delay")
	}
	switch {
	case rs.Faults != nil:
		if len(rs.Faults) == 0 {
			return Rule{}, errors.New("faults must not be empty")
		}
		if rs.Errors != nil {
			return Rule{}, errors.New("errors is not allowed with faults")
		}
		if rs.Delay != nil {
			return Rule{}, errors.New("delay is not allowed with faults")
		}
		rule.Faults, err = rs.faults()
	case rs.Errors != nil:
		if len(rs.Errors) == 0 {
			return Rule{}, errors.New("errors must not be empty")
		}
		rule.Faults, err = rs.errorFaults()
	default:
		fault := Fault{}
		if rs.Delay != nil {
			fault.Delay, err = rs.Delay.resolve()
		}
		rule.Faults = []Fault{fault}
	}
	return rule, err
}

// RuleSpec is Rule as data. Both probabilities are required. An omitted field in a Rule
// is 0, which never fires, so Resolve returns an error for a rule that leaves one out.
type RuleSpec struct {
	// Key is a declared key name or a pattern in which "*" matches any text.
	Key string `json:"key"`
	// Scope limits the rule to executions that report these dimension values (dimension name ->
	// value). An empty scope matches every execution. Values must be nonempty.
	Scope                 map[string]string `json:"scope"`
	ActivationProbability *float64          `json:"activationProbability"`
	FireProbability       *float64          `json:"fireProbability"`
	// Errors maps declared error names to required weights, one fault per name.
	Errors map[string]*float64 `json:"errors,omitzero"`
	// Delay is shorthand for one fault that holds the call for a duration.
	Delay *DelaySpec `json:"delay,omitzero"`
	// Faults lists the faults of the rule in draw order. Set at most one of Faults, Errors and Delay.
	Faults []FaultSpec `json:"faults,omitzero"`

	errorsIsNull bool
	delayIsNull  bool
	faultsIsNull bool
}

// UnmarshalJSONFrom retains explicit null errors, delay and faults so Resolve can reject them.
func (rs *RuleSpec) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	type ruleSpecFields RuleSpec
	if dec.PeekKind() == 'n' {
		return json.UnmarshalDecode(dec, (*ruleSpecFields)(rs))
	}
	fields := struct {
		*ruleSpecFields
		Errors jsontext.Value `json:"errors"`
		Delay  delaySpecField `json:"delay"`
		Faults jsontext.Value `json:"faults"`
	}{ruleSpecFields: (*ruleSpecFields)(rs), Delay: delaySpecField{spec: rs.Delay}}
	if err := json.UnmarshalDecode(dec, &fields); err != nil {
		return err
	}
	if len(fields.Errors) != 0 {
		rs.errorsIsNull = fields.Errors.Kind() == 'n'
		if err := json.Unmarshal(fields.Errors, &rs.Errors, dec.Options()); err != nil {
			return fmt.Errorf("errors: %w", err)
		}
	}
	if len(fields.Faults) != 0 {
		rs.faultsIsNull = fields.Faults.Kind() == 'n'
		if err := json.Unmarshal(fields.Faults, &rs.Faults, dec.Options()); err != nil {
			return fmt.Errorf("faults: %w", err)
		}
	}
	if fields.Delay.present {
		rs.Delay = fields.Delay.spec
		rs.delayIsNull = rs.Delay == nil
	}
	return nil
}

func (rs RuleSpec) faults() ([]Fault, error) {
	faults := make([]Fault, len(rs.Faults))
	for i, spec := range rs.Faults {
		fault, err := spec.resolve()
		if err != nil {
			return nil, fmt.Errorf("fault %d: %w", i, err)
		}
		faults[i] = fault
	}
	return faults, nil
}

// errorFaults turns the errors of a rule spec into one fault each, in the order of their names.
func (rs RuleSpec) errorFaults() ([]Fault, error) {
	faults := make([]Fault, 0, len(rs.Errors))
	// Sorted names make the draws independent of map order.
	for _, name := range slices.Sorted(maps.Keys(rs.Errors)) {
		errValue, err := lookupError(name)
		if err != nil {
			return nil, err
		}
		weight := rs.Errors[name]
		if weight == nil {
			return nil, fmt.Errorf("error %q requires a numeric weight", name)
		}
		faults = append(faults, Fault{Weight: *weight, Errors: []error{errValue}})
	}
	return faults, nil
}

func (rs RuleSpec) matcher(dimensions map[string]Dimension) (Matcher, error) {
	var matcher Matcher
	// Sort the names so the first validation error is deterministic.
	for _, name := range slices.Sorted(maps.Keys(rs.Scope)) {
		dimension, ok := dimensions[name]
		if !ok {
			return Matcher{}, fmt.Errorf("unknown scope dimension %q; known dimensions: %s",
				name, strings.Join(slices.Sorted(maps.Keys(dimensions)), ", "))
		}
		if dimension == (Dimension{}) {
			return Matcher{}, fmt.Errorf("scope dimension %q maps to the zero dimension", name)
		}
		value := rs.Scope[name]
		if value == "" {
			return Matcher{}, fmt.Errorf("scope dimension %q has an empty value", name)
		}
		if !matcher.addCondition(dimension.Is(value)) {
			return Matcher{}, fmt.Errorf("scope dimension %q repeats the dimension of another entry", name)
		}
	}
	return matcher, nil
}

// FaultSpec is Fault as data. Weight defaults to 1. Error is the name of a declared error or a
// list of names, one of which the fault returns with equal odds. Omit Error and Delay to trip a switch.
type FaultSpec struct {
	Weight *float64   `json:"weight,omitzero"`
	Delay  *DelaySpec `json:"delay,omitzero"`
	Error  ErrorNames `json:"error,omitzero"`

	delayIsNull bool
}

// UnmarshalJSONFrom decodes a fault object and rejects null entries in a faults list.
// It retains an explicit null delay so Resolve can reject it.
func (fs *FaultSpec) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	if dec.PeekKind() == 'n' {
		return errors.New("fault must not be null")
	}
	type faultSpecFields FaultSpec
	fields := struct {
		*faultSpecFields
		Delay delaySpecField `json:"delay"`
	}{faultSpecFields: (*faultSpecFields)(fs), Delay: delaySpecField{spec: fs.Delay}}
	if err := json.UnmarshalDecode(dec, &fields); err != nil {
		return err
	}
	if fields.Delay.present {
		fs.Delay = fields.Delay.spec
		fs.delayIsNull = fs.Delay == nil
	}
	return nil
}

func (fs FaultSpec) resolve() (Fault, error) {
	fault := Fault{Weight: 1}
	if fs.Weight != nil {
		fault.Weight = *fs.Weight
	}
	if fs.delayIsNull {
		return Fault{}, errors.New("delay must not be null")
	}
	if fs.Delay != nil {
		delay, err := fs.Delay.resolve()
		if err != nil {
			return Fault{}, err
		}
		fault.Delay = delay
	}
	if fs.Error == nil {
		return fault, nil
	}
	if len(fs.Error) == 0 {
		return Fault{}, errors.New("error must not be an empty list")
	}
	fault.Errors = make([]error, 0, len(fs.Error))
	for i, name := range fs.Error {
		errValue, err := lookupError(name)
		if err != nil {
			return Fault{}, err
		}
		if slices.Contains(fs.Error[:i], name) {
			return Fault{}, fmt.Errorf("error %q is listed twice", name)
		}
		fault.Errors = append(fault.Errors, errValue)
	}
	return fault, nil
}

// DelaySpec is a Delay as data. Max is required and Min defaults to zero. A null Min is the same as
// an omitted one. Both are durations such as "250ms" or "2s". Max must be positive and at least Min.
type DelaySpec struct {
	Min *string `json:"min,omitzero"`
	Max *string `json:"max"`
}

func (d DelaySpec) resolve() (Delay, error) {
	if d.Max == nil {
		return Delay{}, errors.New("delay.max is required")
	}
	maxDelay, err := time.ParseDuration(*d.Max)
	if err != nil {
		return Delay{}, fmt.Errorf("delay.max: %w", err)
	}
	span := Delay{Max: maxDelay}
	if d.Min != nil {
		span.Min, err = time.ParseDuration(*d.Min)
		if err != nil {
			return Delay{}, fmt.Errorf("delay.min: %w", err)
		}
	}
	switch {
	case span.Min < 0:
		return Delay{}, errors.New("delay.min must not be negative")
	case span.Max <= 0:
		return Delay{}, errors.New("delay.max must be positive")
	case span.Max < span.Min:
		return Delay{}, errors.New("delay.max must be at least delay.min")
	}
	return span, nil
}

type delaySpecField struct {
	spec    *DelaySpec
	present bool
}

func (f *delaySpecField) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	f.present = true
	return json.UnmarshalDecode(dec, &f.spec)
}

// ErrorNames is one error name or a list of names in the data form.
type ErrorNames []string

// UnmarshalJSONFrom reads a name or a list of names, and rejects null.
func (n *ErrorNames) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	switch dec.PeekKind() {
	case '"':
		var name string
		if err := json.UnmarshalDecode(dec, &name); err != nil {
			return err
		}
		*n = ErrorNames{name}
		return nil
	case '[':
		var elements []*string
		if err := json.UnmarshalDecode(dec, &elements); err != nil {
			return err
		}
		names := make([]string, len(elements))
		for i, element := range elements {
			if element == nil {
				return fmt.Errorf("error %d must not be null", i)
			}
			names[i] = *element
		}
		*n = names
		return nil
	case 'n':
		return errors.New("error must not be null")
	default:
		return errors.New("error must be a name or a list of names")
	}
}

// DecodeRules decodes raw, such as a value read from YAML, to a RuleSetSpec. Names are
// case-insensitive. It returns an error for an unknown field or a field of the wrong type, such as
// a fractional or negative seed. A nil raw gives the zero RuleSetSpec; a RuleSetSpec or a
// *RuleSetSpec is returned as it is.
//
// encoding/json/v2 matches names case-sensitively and ignores unknown names by default, so
// DecodeRules asks for case-insensitive names and for an error on a name that no field has.
func DecodeRules(raw any) (_ RuleSetSpec, err error) {
	// Marshal may panic on a value that is not data, for example in a custom marshaler.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("invalid failpoint rules: %v", r)
		}
	}()
	switch v := raw.(type) {
	case nil:
		return RuleSetSpec{}, nil
	case RuleSetSpec:
		return v, nil
	case *RuleSetSpec:
		if v == nil {
			return RuleSetSpec{}, nil
		}
		return *v, nil
	default:
	}
	data, err := json.Marshal(raw, json.Deterministic(true))
	if err != nil {
		return RuleSetSpec{}, fmt.Errorf("invalid failpoint rules: %w", err)
	}
	// Unmarshal rejects trailing data and duplicate names. The options make an unknown name an error
	// and field names case-insensitive.
	var spec RuleSetSpec
	if err := json.Unmarshal(data, &spec, json.RejectUnknownMembers(true), json.MatchCaseInsensitiveNames(true)); err != nil {
		return RuleSetSpec{}, fmt.Errorf("invalid failpoint rules: %w", err)
	}
	return spec, nil
}

func requiredProbability(name string, p *float64) (float64, error) {
	if p == nil {
		return 0, fmt.Errorf("%s is required", name)
	}
	return *p, nil
}
