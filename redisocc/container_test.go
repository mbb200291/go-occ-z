package redisocc

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	imp "github.com/mbb200291/go-occ-z/internal"
	"github.com/mbb200291/go-occ-z/internal/core"
	"github.com/mbb200291/go-occ-z/occ"
)

// Set OCC_REDIS_BIN to a directory containing redis-server.
// The test starts a private Redis with a Unix socket and no network listener.
func TestAcrossProcesses(t *testing.T) {
	bin := os.Getenv("OCC_REDIS_BIN")
	if bin == "" {
		t.Skip("set OCC_REDIS_BIN to run with a real Redis server")
	}
	dir, err := os.MkdirTemp("/tmp", "occ-r-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "redis.sock")
	server := exec.Command(filepath.Join(bin, "redis-server"), "--port", "0", "--unixsocket", socket, "--save", "", "--appendonly", "no", "--dir", dir)
	var log bytes.Buffer
	server.Stdout, server.Stderr = &log, &log
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Process.Kill(); server.Wait() })
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	client := testRedisClient(t, socket)
	for {
		if client.Ping(ctx).Err() == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("redis-server did not become ready")
		}
		time.Sleep(20 * time.Millisecond)
	}

	t.Run("shared history", func(t *testing.T) { testSharedHistory(t, ctx, socket, "") })
	t.Run("release", func(t *testing.T) {
		testRelease(t, ctx, socket, client)
	})

	t.Run("Lua matches ValidatePair", func(t *testing.T) {
		for _, phase := range []string{"before", "overlap", "active"} {
			for _, read := range []bool{false, true} {
				for _, write := range []bool{false, true} {
					prefix := fmt.Sprintf("%s-r%t-w%t", phase, read, write)
					c := newContainer(prefix, client)
					const key = "x\xff"
					a := &namedAttempt{OccTransaction: &imp.OccTransaction{}, id: "a", writes: imp.Set{key: false}}
					b := &namedAttempt{OccTransaction: &imp.OccTransaction{}, id: "b", reads: imp.Set{"x\xfe": true}, writes: imp.NewSet()}
					if read {
						b.reads.Add(key, false)
					}
					if write {
						b.writes.Add(key, true)
					}
					a.SetWriteTime(math.MaxInt64)
					b.SetWriteTime(math.MaxInt64)
					coord := coordinator{store: c}
					if err := coord.Begin(a, false); err != nil {
						t.Fatal(err)
					}
					if err := coord.Validate(a); err != nil {
						t.Fatal(err)
					}
					if phase == "before" {
						if err := coord.Finish(a); err != nil {
							t.Fatal(err)
						}
					}
					if err := coord.Begin(b, false); err != nil {
						t.Fatal(err)
					}
					if phase == "overlap" {
						if err := coord.Finish(a); err != nil {
							t.Fatal(err)
						}
					}
					var want error
					if !core.ValidatePair(a, b) {
						want = core.ErrConflict
					}
					if got := coord.Validate(b); got != want {
						t.Fatalf("%s: got %v, want %v", prefix, got, want)
					}
					published, err := client.SIsMember(ctx, prefix+":previous", "b").Result()
					if err != nil || published != (want == nil && write) {
						t.Fatalf("%s: published=%t err=%v", prefix, published, err)
					}
					if published {
						stamp, err := client.HGet(ctx, prefix+":txn:b", "validateTime").Uint64()
						if err != nil || stamp != b.GetValidateTime() {
							t.Fatal(prefix, stamp, err)
						}
					}
					retained, err := client.SIsMember(ctx, prefix+":previous", "a").Result()
					if err != nil || retained != (phase != "before") {
						t.Fatalf("%s: retained=%t err=%v", prefix, retained, err)
					}
				}
			}
		}
	})

	t.Run("concurrent increments", func(t *testing.T) {
		testConcurrentIncrements(t, ctx, socket)
	})

	for _, mode := range []string{"fallback", "exclusive"} {
		t.Run(mode, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "x")
			if err := os.WriteFile(data, []byte("0"), 0600); err != nil {
				t.Fatal(err)
			}
			c := newContainer(mode, client)
			if _, err := c.Begin("blocker", false); err != nil {
				t.Fatal(err)
			}
			if _, pass, err := c.Register("blocker", imp.Set{}, imp.Set{"x": true}); err != nil || !pass {
				t.Fatalf("blocker: pass=%t err=%v", pass, err)
			}

			w := launchWorker(t, ctx, socket, data, mode)
			if mode == "fallback" {
				w.expectRead(t)
				w.release(t) // first attempt conflicts; MaxRetries is zero
			}
			for {
				value, err := client.Get(ctx, mode+":exclusive").Result()
				if err != nil && err != redis.Nil {
					t.Fatal(err)
				}
				if value != "" {
					break
				}
				time.Sleep(time.Millisecond)
			}
			if _, err := c.Finish("blocker"); err != nil {
				t.Fatal(err)
			}
			w.expectRead(t) // admitted exclusively, command now holds the gate
			// Observe an actual blocked admission reply from another client.
			waiting := make(chan struct{}, 1)
			other := testRedisClient(t, socket)
			next := newContainer(mode, processFunc(func(ctx context.Context, cmd redis.Cmder) error {
				if err := other.Process(ctx, cmd); err != nil {
					return err
				}
				reply, err := cmd.(*evalCmd).StringSlice()
				if err == nil && len(reply) == 1 && reply[0] == "wait" {
					select {
					case waiting <- struct{}{}:
					default:
					}
				}
				return err
			}))
			done := make(chan error, 1)
			go func() { _, err := next.Begin("next", false); done <- err }()
			select {
			case <-waiting:
			case err := <-done:
				t.Fatalf("admitted during exclusive: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			w.release(t)
			want := 1
			if mode == "fallback" {
				want = 2
			}
			if got := w.wait(t); got != want {
				t.Fatalf("attempts=%d want %d", got, want)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if err := next.Discard("next"); err != nil {
				t.Fatal(err)
			}
		})
	}

	t.Run("writer dies after storage mutation", func(t *testing.T) {
		data := filepath.Join(t.TempDir(), "x")
		if err := os.WriteFile(data, []byte("0"), 0600); err != nil {
			t.Fatal(err)
		}
		writer := startWorker(t, ctx, socket, data, "crash")
		writer.release(t)
		var exit *exec.ExitError
		if err := writer.cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != 73 {
			t.Fatalf("unexpected exit: %v, %s", err, writer.stderr)
		}
		journals, err := filepath.Glob(filepath.Join(writer.cmd.Dir, ".occ", "*.jsonl"))
		if err != nil || len(journals) != 1 {
			t.Fatalf("backup: %v, %v", journals, err)
		}
		current, err := os.ReadFile(data)
		if err != nil || string(current) != "1" {
			t.Fatalf("expected a partial write, got %q, %v", current, err)
		}
		coord := newContainer("crash", client)
		// Check a single optimistic attempt here. An exclusive fallback must
		// wait for the interrupted writer until an operator resolves it.
		for _, key := range []string{"x", "unrelated"} {
			r, err := coord.Begin(key, false)
			if err != nil {
				t.Fatal(err)
			}
			v, pass, err := coord.Register(key, imp.Set{key: true}, imp.Set{})
			if err != nil || v <= r || pass != (key != "x") {
				t.Fatal(key, v, pass, err)
			}
			if err := coord.Discard(key); err != nil {
				t.Fatal(err)
			}
		}
	})
}

func testRedisClient(t *testing.T, socket string) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Network: "unix", Addr: socket})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

type worker struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
	stderr *bytes.Buffer
}

func testConcurrentIncrements(t *testing.T, ctx context.Context, socket string, extra ...string) {
	data := filepath.Join(t.TempDir(), "x")
	if err := os.WriteFile(data, []byte("0"), 0600); err != nil {
		t.Fatal(err)
	}
	// Both processes stop immediately after reading zero, before either validates.
	first := startWorker(t, ctx, socket, data, "increment", extra...)
	second := startWorker(t, ctx, socket, data, "increment", extra...)
	first.release(t)
	attempts := first.wait(t)
	second.release(t)
	attempts += second.wait(t)
	final, err := os.ReadFile(data)
	if err != nil || string(final) != "2" || attempts != 3 {
		t.Fatalf("value %q, attempts %d, err %v", final, attempts, err)
	}
	t.Logf("two processes read 0; final value %s, total attempts %d", final, attempts)
}

func startWorker(t *testing.T, ctx context.Context, socket, data, mode string, extra ...string) *worker {
	t.Helper()
	w := launchWorker(t, ctx, socket, data, mode, extra...)
	w.expectRead(t)
	return w
}

func launchWorker(t *testing.T, ctx context.Context, socket, data, mode string, extra ...string) *worker {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRedisWorker$")
	cmd.Dir = t.TempDir() // independent journal per service, shared target file
	cmd.Env = append(os.Environ(), "OCC_TEST_SOCKET="+socket, "OCC_TEST_FILE="+data, "OCC_TEST_MODE="+mode)
	cmd.Env = append(cmd.Env, extra...)
	stderr := new(bytes.Buffer)
	cmd.Stderr = stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stdin.Close()
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	})
	return &worker{cmd, stdin, bufio.NewReader(stdout), stderr}
}

func (w *worker) expectRead(t *testing.T) {
	t.Helper()
	if line, err := w.stdout.ReadString('\n'); err != nil || line != "read=0\n" {
		t.Fatalf("expected initial read, got %q, %v", line, err)
	}
}

func (w *worker) release(t *testing.T) {
	t.Helper()
	if _, err := w.stdin.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
}

func (w *worker) wait(t *testing.T) int {
	t.Helper()
	out, err := io.ReadAll(w.stdout)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.cmd.Wait(); err != nil {
		t.Fatalf("worker failed: %v: %s%s", err, out, w.stderr)
	}
	var attempts int
	if _, err := fmt.Sscanf(string(out), "attempts=%d", &attempts); err != nil {
		t.Fatalf("worker output %q: %v", out, err)
	}
	return attempts
}

type counterFile struct {
	path  string
	crash bool
}

func (f counterFile) Read(key string) (any, bool, error) {
	data, err := os.ReadFile(f.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	return string(data), err == nil, err
}
func (f counterFile) Write(key string, value any) error {
	err := os.WriteFile(f.path, []byte(value.(string)), 0600)
	if err == nil && f.crash {
		os.Exit(73)
	}
	return err
}
func (f counterFile) Delete(key string) error {
	err := os.Remove(f.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
func (counterFile) Serialize(v any) ([]byte, error)      { return []byte(v.(string)), nil }
func (counterFile) UnSerialize(data []byte) (any, error) { return string(data), nil }

type command func(occ.Context) (any, error)

func (c command) Execute(ctx occ.Context) (any, error) { return c(ctx) }

func TestRedisWorker(t *testing.T) {
	socket := os.Getenv("OCC_TEST_SOCKET")
	addr := os.Getenv("OCC_TEST_CLUSTER_ADDR")
	if socket == "" && addr == "" {
		t.Skip("subprocess helper")
	}
	mode := os.Getenv("OCC_TEST_MODE")
	adapter := counterFile{os.Getenv("OCC_TEST_FILE"), mode == "crash"}
	if action := os.Getenv("OCC_TEST_ACTION"); action != "" {
		runReader(t, adapter, mode, testRedisClient(t, socket), action)
		return
	}
	attempts := 0
	cmds := []occ.Command{command(func(ctx occ.Context) (any, error) {
		attempts++
		value, exists, err := ctx.ReadData("x")
		if err != nil || !exists {
			return nil, fmt.Errorf("read counter: exists=%t, err=%v", exists, err)
		}
		if attempts == 1 || mode == "fallback" {
			fmt.Printf("read=%s\n", value)
			if _, err := io.ReadFull(os.Stdin, make([]byte, 1)); err != nil {
				return nil, err
			}
		}
		n, err := strconv.Atoi(value.(string))
		if err != nil {
			return nil, err
		}
		return nil, ctx.SetData("x", strconv.Itoa(n+1))
	})}
	options := occ.RetryOptions{MaxRetries: 20, BaseDelay: time.Millisecond, MaxDelay: 20 * time.Millisecond}
	if mode == "fallback" {
		options.MaxRetries = 0
	}
	var mgr occ.Manager
	var err error
	cfg := occ.Config{Retry: &options}
	if mode == "history" {
		cfg.History = archiveDir(os.Getenv("OCC_TEST_HISTORY"))
	}
	if addr != "" {
		client := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{addr}})
		defer client.Close()
		mgr, err = NewClusterManager(adapter, mode, client, cfg)
	} else {
		mgr, err = NewManager(adapter, mode, testRedisClient(t, socket), cfg)
	}
	if err != nil {
		t.Fatal(err)
	}
	if mode == "history" {
		runHistoryWorker(t, mgr)
		return
	}
	if mode == "exclusive" {
		_, err = mgr.RunExclusive(cmds)
	} else {
		_, err = mgr.Run(cmds)
	}
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("attempts=%d\n", attempts)
}
