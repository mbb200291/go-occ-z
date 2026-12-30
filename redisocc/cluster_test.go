package redisocc

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	imp "github.com/mbb200291/go-occ-z/internal"
	"github.com/mbb200291/go-occ-z/occ"
)

func TestClusterArguments(t *testing.T) {
	client := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{"localhost:7000"}})
	defer client.Close()
	for _, namespace := range []string{"", "{vm}", "vm}", "vm{"} {
		if m, err := NewClusterManager(&testAdapter{}, namespace, client); m != nil || !errors.Is(err, occ.ErrIniManager) {
			t.Fatalf("accepted namespace %q: %v, %v", namespace, m, err)
		}
	}
	if m, err := NewClusterManager(&testAdapter{}, "vm", nil); m != nil || !errors.Is(err, occ.ErrIniManager) {
		t.Fatalf("accepted nil client: %v, %v", m, err)
	}
}

func TestClusterEvalKeys(t *testing.T) {
	want := []string{"{occ:vm}:clock", "{occ:vm}:ongoing", "{occ:vm}:previous", "{occ:vm}:exclusive", "{occ:vm}:txns"}
	c := newClusterContainer("occ:vm", processFunc(func(_ context.Context, cmd redis.Cmder) error {
		args := cmd.Args()
		match := slices.EqualFunc(args[3:8], want, func(a any, b string) bool { return a == b })
		if !cmd.NoRetry() || args[2] != len(want) || !match || args[10] != "" {
			t.Fatalf("unexpected EVAL keys or retry policy: %v", args[2:])
		}
		cmd.(*evalCmd).SetVal([]any{"ok"})
		return nil
	}))
	for _, id := range []string{"first", "second"} {
		if err := c.Discard(id); err != nil {
			t.Fatal(err)
		}
	}
}

// Create only disposable nodes on loopback. Never run slot migration against a
// caller's cluster. Reserve separate client and cluster bus ports for each node.
func startCluster(t *testing.T, bin string) ([]string, []*redis.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	var addrs []string
	var nodes []*redis.Client
	for range 3 {
		var ports []string
		var listeners []net.Listener
		for range 2 {
			l, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			listeners = append(listeners, l)
			_, port, _ := net.SplitHostPort(l.Addr().String())
			ports = append(ports, port)
		}
		addr := listeners[0].Addr().String()
		cmd := exec.Command(filepath.Join(bin, "redis-server"), "--bind", "127.0.0.1",
			"--port", ports[0], "--cluster-port", ports[1], "--cluster-enabled", "yes",
			"--cluster-announce-ip", "127.0.0.1", "--cluster-announce-bus-port", ports[1],
			"--dir", t.TempDir(), "--save", "", "--appendonly", "no")
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
		for _, l := range listeners {
			l.Close()
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
		node := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
		t.Cleanup(func() { node.Close() })
		for node.Ping(ctx).Err() != nil {
			if ctx.Err() != nil {
				t.Fatalf("starting %s: %v", addr, ctx.Err())
			}
			time.Sleep(20 * time.Millisecond)
		}
		addrs = append(addrs, addr)
		nodes = append(nodes, node)
	}
	args := append([]string{"--cluster", "create"}, addrs...)
	args = append(args, "--cluster-replicas", "0", "--cluster-yes")
	if out, err := exec.CommandContext(ctx, filepath.Join(bin, "redis-cli"), args...).CombinedOutput(); err != nil {
		t.Fatalf("creating cluster: %v: %s", err, out)
	}
	for _, node := range nodes {
		for {
			info, err := node.ClusterInfo(ctx).Result()
			if err == nil && strings.Contains(info, "cluster_state:ok") && strings.Contains(info, "cluster_slots_ok:16384") {
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("cluster unavailable: %v: %s", err, info)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	return addrs, nodes
}

func TestRedisCluster(t *testing.T) {
	bin := os.Getenv("OCC_REDIS_CLUSTER_BIN")
	if bin == "" {
		t.Skip("set OCC_REDIS_CLUSTER_BIN to run with three Redis primaries")
	}
	addrs, nodes := startCluster(t, bin)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	client := redis.NewClusterClient(&redis.ClusterOptions{Addrs: addrs})
	defer client.Close()
	t.Run("shared history", func(t *testing.T) { testSharedHistory(t, ctx, "", addrs[0]) })
	t.Run("shared hash and namespace isolation", func(t *testing.T) {
		c := newClusterContainer("occ:vm", client)
		other := newClusterContainer("occ:order", client)
		for _, store := range []*container{c, other} {
			if stamp, err := store.Begin("writer", false); err != nil || stamp != 1 {
				t.Fatal(stamp, err)
			}
			if _, ok, err := store.Register("writer", imp.Set{}, imp.Set{"x": true}); err != nil || !ok {
				t.Fatal(ok, err)
			}
		}
		if err := other.Discard("writer"); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Begin("reader", false); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Begin("blind", false); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := c.Register("blind", imp.Set{}, imp.Set{"x": true}); err != nil || ok {
			t.Fatalf("active writer: pass=%t err=%v", ok, err)
		}
		if err := c.Discard("blind"); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Finish("writer"); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := c.Register("reader", imp.Set{"x": true}, imp.Set{}); err != nil || ok {
			t.Fatalf("overlapping reader: pass=%t err=%v", ok, err)
		}
		if err := c.Discard("reader"); err != nil {
			t.Fatal(err)
		}
		if n, err := client.HLen(ctx, "{occ:vm}:txns").Result(); err != nil || n != 4 {
			t.Fatalf("expected only the writer's four fields: %d, %v", n, err)
		}
		if _, err := c.Begin("next", false); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := c.Register("next", imp.Set{"x": true}, imp.Set{}); err != nil || !ok {
			t.Fatal(ok, err)
		}
		if _, err := c.Finish("next"); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"{occ:vm}:txns", "{occ:vm}:previous", "{occ:vm}:ongoing", "{occ:order}:txns"} {
			if n, err := client.Exists(ctx, key).Result(); err != nil || n != 0 {
				t.Fatalf("%s not purged: %d, %v", key, n, err)
			}
		}
	})
	t.Run("concurrent increments", func(t *testing.T) {
		testConcurrentIncrements(t, ctx, "", "OCC_TEST_CLUSTER_ADDR="+addrs[0])
	})
	t.Run("RunExclusive", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x")
		if err := os.WriteFile(path, []byte("0"), 0600); err != nil {
			t.Fatal(err)
		}
		w := startWorker(t, ctx, "", path, "exclusive", "OCC_TEST_CLUSTER_ADDR="+addrs[1])
		c := newClusterContainer("exclusive", client)
		reply, err := c.call("begin", "other", "shared")
		if err != nil || len(reply) != 1 || reply[0] != "wait" {
			t.Fatal(reply, err)
		}
		w.release(t)
		if got := w.wait(t); got != 1 {
			t.Fatal(got)
		}
		if n, err := client.Exists(ctx, "{exclusive}:exclusive", "{exclusive}:ongoing").Result(); err != nil || n != 0 {
			t.Fatal(n, err)
		}
	})
	t.Run("lost finish reply", func(t *testing.T) { testClusterLostReply(t, addrs) })
	t.Run("ASK and MOVED", func(t *testing.T) { testClusterRedirects(t, ctx, client, nodes) })
}

// Inject a retryable transport error at the node boundary after Redis applied
// Finish. The outer ClusterClient must not send the EVAL a second time.
type dropFinish struct{ calls atomic.Int32 }

func (*dropFinish) DialHook(next redis.DialHook) redis.DialHook { return next }
func (*dropFinish) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *dropFinish) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "eval" && cmd.Args()[8] == "finish" {
			h.calls.Add(1)
			if err := next(ctx, cmd); err != nil {
				return err
			}
			return io.EOF
		}
		return next(ctx, cmd)
	}
}

func testClusterLostReply(t *testing.T, addrs []string) {
	t.Chdir(t.TempDir())
	h := &dropFinish{}
	client := redis.NewClusterClient(&redis.ClusterOptions{Addrs: addrs, NewClient: func(opt *redis.Options) *redis.Client {
		node := redis.NewClient(opt)
		node.AddHook(h)
		return node
	}})
	defer client.Close()
	a := &testAdapter{}
	m, err := NewClusterManager(a, "lost", client)
	if err != nil {
		t.Fatal(err)
	}
	defer m.(*imp.Manager).Lock.Close()
	cmds := []occ.Command{stageWrite{}}
	if _, err := m.Run(cmds); !errors.Is(err, ErrFinish) || !errors.Is(err, io.EOF) {
		t.Fatalf("lost Finish: %v", err)
	}
	if _, err := m.RunExclusive(cmds); !errors.Is(err, occ.ErrRecoveryRequired) {
		t.Fatalf("manager did not stop: %v", err)
	}
	if h.calls.Load() != 1 || a.writes != 1 {
		t.Fatalf("finish calls=%d storage writes=%d", h.calls.Load(), a.writes)
	}
}

func testClusterRedirects(t *testing.T, ctx context.Context, client *redis.ClusterClient, nodes []*redis.Client) {
	const key = "{redirect}:clock"
	slot, err := nodes[0].Do(ctx, "CLUSTER", "KEYSLOT", key).Int()
	if err != nil {
		t.Fatal(err)
	}
	src, err := client.MasterForKey(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	dst := nodes[0]
	if src.Options().Addr == dst.Options().Addr {
		dst = nodes[1]
	}
	// Start with a stale slot map so Begin must follow MOVED.
	wrong := dst.Options().Addr
	stale := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: []string{wrong},
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{{Start: 0, End: 16383, Nodes: []redis.ClusterNode{{Addr: wrong}}}}, nil
		},
	})
	defer stale.Close()
	if stamp, err := newClusterContainer("redirect", stale).Begin("writer", true); err != nil || stamp != 1 {
		t.Fatal("MOVED", stamp, err)
	}
	c := newClusterContainer("redirect", client)
	if _, ok, err := c.Register("writer", imp.Set{}, imp.Set{"x": true}); err != nil || !ok {
		t.Fatal(ok, err)
	}

	// The exclusive writer has all five keys. Move them together, leaving the
	// slot in transit so the source returns ASK and the destination needs ASKING.
	do := func(node *redis.Client, args ...any) string {
		t.Helper()
		v, err := node.Do(ctx, args...).Text()
		if err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return v
	}
	srcID, dstID := do(src, "CLUSTER", "MYID"), do(dst, "CLUSTER", "MYID")
	do(dst, "CLUSTER", "SETSLOT", slot, "IMPORTING", srcID)
	do(src, "CLUSTER", "SETSLOT", slot, "MIGRATING", dstID)
	host, port, err := net.SplitHostPort(wrong)
	if err != nil {
		t.Fatal(err)
	}
	do(src, "MIGRATE", host, port, "", 0, 5000, "KEYS", key, "{redirect}:ongoing",
		"{redirect}:previous", "{redirect}:exclusive", "{redirect}:txns")
	if err := src.Get(ctx, key).Err(); err == nil || !strings.HasPrefix(err.Error(), "ASK ") {
		t.Fatalf("expected ASK from source, got %v", err)
	}
	if stamp, err := c.Finish("writer"); err != nil || stamp != 3 {
		t.Fatal("ASK", stamp, err)
	}
}
