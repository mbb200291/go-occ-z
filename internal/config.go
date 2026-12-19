package internal

import "github.com/mbb200291/go-occ-z/internal/core"

// Config contains optional manager settings.
type Config struct {
	// Retry replaces all retry defaults when non-nil.
	Retry       *core.RetryOptions
	coordinator core.Coordinator
}

func WithCoordinator(config Config, coord core.Coordinator) Config {
	config.coordinator = coord
	return config
}

func Coordinator(config Config) core.Coordinator {
	return config.coordinator
}
