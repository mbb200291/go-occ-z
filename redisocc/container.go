// Package redisocc coordinates OCC transactions on standalone Redis or one Redis Cluster slot.
package redisocc

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mbb200291/go-occ-z/internal/core"
)

//go:embed container.lua
var script string

// A lost reply can mean Redis already changed the transaction state.
// NoRetry suppresses transport retries without suppressing MOVED/ASK redirects.
type evalCmd struct{ *redis.Cmd }

func (*evalCmd) NoRetry() bool { return true }

type redisClient interface {
	Process(context.Context, redis.Cmder) error
}

type container struct {
	prefix    string
	client    redisClient
	clustered bool
}

func newContainer(prefix string, client redisClient) *container {
	return &container{prefix: prefix, client: client}
}

func newClusterContainer(namespace string, client redisClient) *container {
	return &container{prefix: "{" + namespace + "}", client: client, clustered: true}
}

func (c *container) call(op, id string, args ...string) ([]string, error) {
	p := c.prefix
	var txnKey, txnPrefix string
	if c.clustered {
		// An empty prefix selects fields in a shared hash. The script never
		// needs to construct a key for another writer in Cluster mode.
		txnKey = p + ":txns"
	} else {
		txnPrefix = p + ":txn:"
		txnKey = txnPrefix + id
	}
	keys := []string{p + ":clock", p + ":ongoing", p + ":previous", p + ":exclusive", txnKey}
	argv := []any{"EVAL", script, len(keys)}
	for _, key := range keys {
		argv = append(argv, key)
	}
	argv = append(argv, op, id, txnPrefix)
	for _, arg := range args {
		argv = append(argv, arg)
	}

	ctx := context.Background()
	cmd := &evalCmd{redis.NewCmd(ctx, argv...)}
	if err := c.client.Process(ctx, cmd); err != nil {
		return nil, err
	}
	return cmd.StringSlice()
}

func timestamp(s string) (uint64, error) {
	t, err := strconv.ParseUint(s, 10, 53)
	if err != nil || t == 0 {
		return 0, fmt.Errorf("invalid Redis OCC timestamp %q", s)
	}
	return t, nil
}

func (c *container) Begin(id string, exclusive bool) (uint64, error) {
	mode := "shared"
	if exclusive {
		mode = "exclusive"
	}
	for {
		reply, err := c.call("begin", id, mode)
		if err != nil {
			return 0, err
		}
		if len(reply) != 1 {
			return 0, fmt.Errorf("unexpected Redis begin reply: %q", reply)
		}
		if reply[0] != "wait" {
			return timestamp(reply[0])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Encode arbitrary target bytes as base64 strings for Lua set membership.
func encodeTargets(targets core.Set) (string, error) {
	targetBytes := make([][]byte, 0, targets.Size())
	for target := range targets.All() {
		targetBytes = append(targetBytes, []byte(target))
	}
	encoded, err := json.Marshal(targetBytes)
	return string(encoded), err
}

func (c *container) Register(id string, reads, writes core.Set) (uint64, bool, error) {
	readSet, err := encodeTargets(reads)
	if err != nil {
		return 0, false, err
	}
	writeSet, err := encodeTargets(writes)
	if err != nil {
		return 0, false, err
	}
	reply, err := c.call("register", id, readSet, writeSet)
	if err != nil {
		return 0, false, err
	}
	if len(reply) != 2 || (reply[1] != "pass" && reply[1] != "conflict") {
		return 0, false, fmt.Errorf("unexpected Redis register reply: %q", reply)
	}
	t, err := timestamp(reply[0])
	return t, reply[1] == "pass", err
}

func (c *container) Finish(id string) (uint64, error) {
	reply, err := c.call("finish", id)
	if err != nil {
		return 0, err
	}
	if len(reply) != 1 {
		return 0, fmt.Errorf("unexpected Redis finish reply: %q", reply)
	}
	return timestamp(reply[0])
}

func (c *container) Discard(id string) error {
	reply, err := c.call("discard", id)
	if err != nil {
		return err
	}
	if len(reply) != 1 || reply[0] != "ok" {
		return fmt.Errorf("unexpected Redis discard reply: %q", reply)
	}
	return nil
}
