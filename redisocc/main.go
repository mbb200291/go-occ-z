package redisocc

import (
	"fmt"

	"github.com/redis/go-redis/v9"

	imp "github.com/mbb200291/go-occ-z/internal"
	"github.com/mbb200291/go-occ-z/occ"
)

// NewManager coordinates services sharing a Redis prefix and target namespace.
// The caller owns the client and must keep it open while the manager is in use.
// Each process needs its own working directory for local undo backups.
func NewManager(adapter occ.TargetAdapter, prefix string, client *redis.Client, configs ...occ.Config) (occ.Manager, error) {
	if prefix == "" || client == nil {
		return nil, fmt.Errorf("%w: expected a Redis prefix and client", occ.ErrIniManager)
	}
	coord := &coordinator{store: newContainer(prefix, client)}
	mgr, err := imp.NewManager(adapter, coord, configs...)
	if err != nil {
		return nil, err
	}
	return mgr, nil
}
