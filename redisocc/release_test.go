package redisocc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"

	imp "github.com/mbb200291/go-occ-z/internal"
	"github.com/mbb200291/go-occ-z/occ"
)

// The child pauses after the first read. Its parent changes or restores x
// before letting validation proceed.
func runReader(t *testing.T, adapter counterFile, prefix string, client *redis.Client, action string) {
	m, err := NewManager(adapter, prefix, client)
	if err != nil {
		t.Fatal(err)
	}
	attempts := 0
	out, err := m.Run([]occ.Command{command(func(c occ.Context) (any, error) {
		attempts++
		v, exists, err := c.ReadData("x")
		if err != nil {
			return nil, err
		}
		if attempts == 1 {
			fmt.Printf("observed=%v\n", v)
			if _, err := io.ReadFull(os.Stdin, make([]byte, 1)); err != nil {
				return nil, err
			}
		}
		if (action == "create" && !exists) || (action == "update" && exists) {
			return v, c.SetData("x", "child")
		}
		return v, nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("attempts=%d result=%v\n", attempts, out[0])
}

type failAfterWrite struct {
	counterFile
	after func()
}

func (a *failAfterWrite) Write(key string, v any) error {
	if err := a.counterFile.Write(key, v); err != nil {
		return err
	}
	if a.after != nil {
		a.after()
		a.after = nil // allow rollback
		return errors.New("injected write failure")
	}
	return nil
}

func releaseManager(t *testing.T, a occ.TargetAdapter, prefix string, client redisClient) *imp.Manager {
	t.Helper()
	t.Chdir(t.TempDir())
	m, err := imp.NewManager(a, &coordinator{store: newContainer(prefix, client)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Lock.Close() })
	return m
}

func testRelease(t *testing.T, ctx context.Context, socket string, client *redis.Client) {
	for _, tc := range []struct {
		name, action, initial, observed, final string
		rollback                               bool
	}{
		{"concurrent-create", "create", "", "<nil>", "parent", false},
		{"delete-during-update", "update", "old", "old", "<nil>", false},
		{"dirty-read", "read", "old", "parent", "old", true},
		{"rolled-back-create", "read", "", "parent", "<nil>", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "x")
			a := &failAfterWrite{counterFile: counterFile{path: path}}
			if tc.initial != "" {
				if err := a.Write("x", tc.initial); err != nil {
					t.Fatal(err)
				}
			}
			m := releaseManager(t, a, tc.name, client)
			var child *worker
			pauseReader := func() {
				child = launchWorker(t, ctx, socket, path, tc.name, "OCC_TEST_ACTION="+tc.action)
				line, err := child.stdout.ReadString('\n')
				if err != nil || line != "observed="+tc.observed+"\n" {
					t.Fatalf("first read %q: %v", line, err)
				}
			}
			if tc.rollback {
				a.after = pauseReader
			} else {
				pauseReader()
			}
			_, err := m.Run([]occ.Command{command(func(c occ.Context) (any, error) {
				_, exists, err := c.ReadData("x")
				if err != nil {
					return nil, err
				}
				if tc.action == "update" {
					return nil, c.DeleteData("x")
				}
				if tc.action == "create" && exists {
					return nil, errors.New("already exists")
				}
				return nil, c.SetData("x", "parent")
			})})
			if tc.rollback && !errors.Is(err, occ.ErrCommit) || !tc.rollback && err != nil {
				t.Fatal(err)
			}
			child.release(t)
			line, err := child.stdout.ReadString('\n')
			if err != nil || line != "attempts=2 result="+tc.final+"\n" {
				t.Fatalf("child %q: %v", line, err)
			}
			if err := child.cmd.Wait(); err != nil {
				t.Fatal(err, child.stderr)
			}
			v, _, err := a.Read("x")
			if err != nil || fmt.Sprint(v) != tc.final {
				t.Fatalf("disk=%v err=%v", v, err)
			}
		})
	}
	t.Run("finish", func(t *testing.T) { testFinishFailure(t, ctx, socket, client) })
	t.Run("purge", func(t *testing.T) { testPurge(t, ctx, client) })
	t.Run("contention", func(t *testing.T) { testContention(t, ctx, client) })
}

func testFinishFailure(t *testing.T, ctx context.Context, socket string, inspector *redis.Client) {
	for _, applied := range []bool{false, true} {
		prefix := fmt.Sprintf("finish-applied-%t", applied)
		t.Run(prefix, func(t *testing.T) {
			client := testRedisClient(t, socket)
			var id string
			lost := errors.New("dropped finish reply")
			conn := processFunc(func(ctx context.Context, cmd redis.Cmder) error {
				if cmd.Args()[8] != "finish" {
					return client.Process(ctx, cmd)
				}
				id = cmd.Args()[9].(string)
				if !applied {
					if err := client.Close(); err != nil {
						return err
					}
					return client.Process(ctx, cmd)
				}
				if err := client.Process(ctx, cmd); err != nil {
					return err
				}
				return lost
			})
			a := counterFile{path: filepath.Join(t.TempDir(), "x")}
			m := releaseManager(t, a, prefix, conn)
			calls := 0
			cmds := []occ.Command{command(func(c occ.Context) (any, error) { calls++; return 1, c.SetData("x", "1") })}
			out, err := m.RunExclusive(cmds)
			if !errors.Is(err, ErrFinish) || out != nil || id == "" || (applied && !errors.Is(err, lost)) {
				t.Fatalf("out=%v err=%v", out, err)
			}
			v, _, err := a.Read("x")
			if err != nil || v != "1" {
				t.Fatalf("disk=%v err=%v", v, err)
			}
			if backups, err := filepath.Glob(".occ/*.jsonl"); err != nil || len(backups) != 0 {
				t.Fatal(backups, err)
			}
			finished, err := inspector.HExists(ctx, prefix+":txn:"+id, "writeTime").Result()
			if err != nil || finished != applied {
				t.Fatal(finished, err)
			}
			gate, err := inspector.Exists(ctx, prefix+":exclusive", prefix+":ongoing").Result()
			if err != nil || (applied && gate != 0) || (!applied && gate != 2) {
				t.Fatal(gate, err)
			}
			for _, run := range []func([]occ.Command) ([]any, error){m.Run, m.RunExclusive} {
				if _, err := run(cmds); !errors.Is(err, occ.ErrRecoveryRequired) {
					t.Fatal(err)
				}
			}
			if calls != 1 {
				t.Fatalf("executed %d times", calls)
			}
		})
	}
}

func testPurge(t *testing.T, ctx context.Context, client *redis.Client) {
	c := newContainer("purge", client)
	if _, err := c.Begin("reader", false); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "c"} {
		if _, err := c.Begin(id, false); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := c.Register(id, imp.Set{}, imp.Set{id: true}); err != nil || !ok {
			t.Fatal(id, err)
		}
		if _, err := c.Finish(id); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := client.SCard(ctx, "purge:previous").Result(); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	if _, ok, err := c.Register("reader", imp.Set{"b": true}, imp.Set{}); err != nil || ok {
		t.Fatal(ok, err)
	}
	if err := c.Discard("reader"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Begin("next", false); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := c.Register("next", imp.Set{}, imp.Set{}); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, err := c.Finish("next"); err != nil {
		t.Fatal(err)
	}
	if n, err := client.Exists(ctx, "purge:previous", "purge:txn:a", "purge:txn:b", "purge:txn:c", "purge:ongoing").Result(); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

type atomicCounter struct{ atomic.Int64 }

func (a *atomicCounter) Read(string) (any, bool, error)  { return a.Load(), true, nil }
func (a *atomicCounter) Write(_ string, v any) error     { a.Store(v.(int64)); return nil }
func (a *atomicCounter) Delete(string) error             { return errors.New("unexpected delete") }
func (a *atomicCounter) Serialize(v any) ([]byte, error) { return fmt.Append(nil, v), nil }
func (a *atomicCounter) UnSerialize(v []byte) (any, error) {
	var n int64
	_, err := fmt.Sscan(string(v), &n)
	return n, err
}

func testContention(t *testing.T, ctx context.Context, client *redis.Client) {
	const count = 64
	a := &atomicCounter{}
	m := releaseManager(t, a, "stress", client)
	m.RetryOptions.MaxRetries = 3
	start := make(chan struct{})
	done := make(chan error, count)
	for range count {
		go func() {
			<-start
			_, err := m.Run([]occ.Command{command(func(c occ.Context) (any, error) {
				v, _, err := c.ReadData("x")
				if err != nil {
					return nil, err
				}
				return nil, c.SetData("x", v.(int64)+1)
			})})
			done <- err
		}()
	}
	close(start)
	for range count {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	if a.Load() != count {
		t.Fatal(a.Load())
	}
	if n, err := client.Exists(ctx, "stress:ongoing", "stress:exclusive").Result(); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}
