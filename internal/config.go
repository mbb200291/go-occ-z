package internal

import (
	"fmt"
	"time"

	"github.com/mbb200291/go-occ-z/internal/core"
)

type Config struct {
	// Retry replaces all retry defaults when non-nil.
	Retry *core.RetryOptions
	// History optionally archives the synced backup before any target changes. Use the same
	// durable store across restarts and services sharing a dataset.
	History core.HistoryStore
}

func resolveConfig(configs []Config) (core.RetryOptions, error) {
	options := core.RetryOptions{
		MaxRetries: 32, BaseDelay: time.Millisecond, MaxDelay: 100 * time.Millisecond}
	if len(configs) > 1 {
		return options, fmt.Errorf("%w: expected at most one Config", ErrIniManager)
	}
	var config Config
	if len(configs) == 1 {
		config = configs[0]
	}
	if config.Retry != nil {
		options = *config.Retry
	}
	if options.MaxRetries < 0 || options.BaseDelay <= 0 || options.MaxDelay < options.BaseDelay {
		return options, fmt.Errorf("%w: retry requires MaxRetries >= 0 and 0 < BaseDelay <= MaxDelay", ErrIniManager)
	}
	return options, nil
}
