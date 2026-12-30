package options

import "fmt"

// Settings holds the options for a by-name operation.
type Settings struct {
	Scope     map[string]string // Treat as read-only.
	Once      bool
	RequestID string
	Set       Kind
}

// Option configures a by-name operation.
type Option func(*Settings)

// Resolve applies the options in order and returns the resulting settings.
func Resolve(opts ...Option) Settings {
	var settings Settings
	for _, opt := range opts {
		opt(&settings)
	}
	return settings
}

// Kind identifies the options supplied to an operation, including explicitly empty values.
type Kind uint8

const (
	Scope Kind = 1 << iota
	Once
	RequestID

	Injection      = Scope | Once | RequestID
	ScopedMutation = Scope | RequestID
)

// InvalidOptionError reports an option that an operation does not accept.
type InvalidOptionError struct {
	Operation string
	Option    string
}

func (e InvalidOptionError) Error() string {
	return fmt.Sprintf("option %s is not valid for %s", e.Option, e.Operation)
}

// Validate checks that every supplied option is meaningful for the operation.
func (s Settings) Validate(operation string, allowed Kind) error {
	for _, option := range [...]struct {
		kind Kind
		name string
	}{{Scope, "WithScope"}, {Once, "Once"}, {RequestID, "WithRequestID"}} {
		if (s.Set&^allowed)&option.kind != 0 {
			return InvalidOptionError{Operation: operation, Option: option.name}
		}
	}
	return nil
}
