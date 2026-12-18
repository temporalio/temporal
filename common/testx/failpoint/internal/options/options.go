package options

// Settings holds the options for a by-name operation.
type Settings struct {
	Scope     map[string]string // Treat as read-only.
	Once      bool
	RequestID string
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
