package internal

import (
	"errors"
	"testing"

	"github.com/mbb200291/go-occ-z/internal/core"
)

func TestResolveConfig(t *testing.T) {
	for _, c := range []Config{{Retry: &core.RetryOptions{}}, {Retry: &core.RetryOptions{MaxRetries: -1, BaseDelay: 1, MaxDelay: 1}}, {Retry: &core.RetryOptions{BaseDelay: 2, MaxDelay: 1}}} {
		if _, e := resolveConfig([]Config{c}); !errors.Is(e, ErrIniManager) {
			t.Fatal(e)
		}
	}
	if _, e := resolveConfig([]Config{{}, {}}); !errors.Is(e, ErrIniManager) {
		t.Fatal(e)
	}
	o, e := resolveConfig(nil)
	if e != nil || o.MaxRetries != 32 || o.Jitter {
		t.Fatalf("%+v %v", o, e)
	}
}
