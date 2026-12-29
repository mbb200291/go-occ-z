package redisocc

import (
	"fmt"
	"strings"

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
	return newManager(adapter, newContainer(prefix, client), configs...)
}

// NewClusterManager coordinates one namespace in one Redis Cluster slot.
// Supply a nonempty, untagged namespace without braces. Every service accessing
// the same targets must use the same cluster and namespace. The caller owns the
// client. As with NewManager, automatic failover is not safe for live writers.
func NewClusterManager(adapter occ.TargetAdapter, namespace string, client *redis.ClusterClient, configs ...occ.Config) (occ.Manager, error) {
	if namespace == "" || strings.ContainsAny(namespace, "{}") || client == nil {
		return nil, fmt.Errorf("%w: expected a nonempty namespace without braces and a Redis Cluster client", occ.ErrIniManager)
	}
	return newManager(adapter, newClusterContainer(namespace, client), configs...)
}

func newManager(adapter occ.TargetAdapter, store *container, configs ...occ.Config) (occ.Manager, error) {
	coord := &coordinator{store: store}
	mgr, err := imp.NewManager(adapter, coord, configs...)
	if err != nil {
		return nil, err
	}
	return mgr, nil
}
