package redisocc

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/redis/go-redis/v9"

	imp "github.com/mbb200291/go-occ-z/internal"
	"github.com/mbb200291/go-occ-z/internal/core"
)

type processFunc func(context.Context, redis.Cmder) error

func (f processFunc) Process(ctx context.Context, cmd redis.Cmder) error {
	return f(ctx, cmd)
}

func mockRedis(reply func(op, id string) (string, error)) redisClient {
	return processFunc(func(_ context.Context, cmd redis.Cmder) error {
		args := cmd.Args()
		if !cmd.NoRetry() || args[0] != "EVAL" || args[1] != script || args[2] != 5 {
			return errors.New("expected non-retryable EVAL with five keys")
		}
		// EVAL script numkeys key1 ... key5 op id ...
		value, err := reply(args[8].(string), args[9].(string))
		if err == nil {
			result := []any{value}
			if args[8] == "register" {
				result = append(result, "pass")
			}
			cmd.(*evalCmd).SetVal(result)
		}
		return err
	})
}

type stageWrite struct{}

func (stageWrite) Execute(ctx core.Context) (any, error) {
	return 1, ctx.SetData("x", 1)
}

type testAdapter struct {
	core.TargetAdapter
	writes int
}

func (*testAdapter) Read(string) (any, bool, error) { return nil, false, nil }
func (a *testAdapter) Write(string, any) error      { a.writes++; return nil }

func TestLostReply(t *testing.T) {
	for _, phase := range []string{"begin", "register", "finish"} {
		t.Run(phase, func(t *testing.T) {
			t.Chdir(t.TempDir())
			lost := errors.New("lost reply")
			var calls []string
			store := newContainer("test", mockRedis(func(op, id string) (string, error) {
				calls = append(calls, op)
				if op == phase {
					return "", lost
				}
				switch op {
				case "begin":
					return "1", nil
				case "register":
					return "2", nil
				case "discard":
					return "ok", nil
				default:
					t.Fatalf("unexpected operation %s", op)
					return "", nil
				}
			}))
			a := &testAdapter{}
			cmds := []core.Command{stageWrite{}}
			ctx := imp.NewOccContext(a)
			txn, err := imp.NewOccTransaction(cmds, ctx)
			if err != nil {
				t.Fatal(err)
			}
			out, _, err := core.Process(txn, ctx, a, nil, cmds, &coordinator{store: store}, false)
			if !errors.Is(err, lost) || out != nil {
				t.Fatalf("out=%v err=%v", out, err)
			}
			want := []string{"begin", "discard"}
			writes := 0
			switch phase {
			case "register":
				want = []string{"begin", "register", "discard"}
			case "finish":
				want = []string{"begin", "register", "finish"}
				writes = 1
			}
			if !slices.Equal(calls, want) || a.writes != writes {
				t.Fatalf("calls=%v writes=%d", calls, a.writes)
			}
		})
	}
}

// Both attempts share one coordinator. A failed validation must discard only its own ID.
func TestSharedCoordinator(t *testing.T) {
	rejected := errors.New("register failed")
	discarded := make(chan string, 2)
	c := &coordinator{store: newContainer("test", mockRedis(func(op, id string) (string, error) {
		switch op {
		case "begin":
			return "1", nil
		case "register":
			if id == "failed" {
				return "", rejected
			}
			return "3", nil
		case "finish":
			return "4", nil
		case "discard":
			discarded <- id
			return "ok", nil
		}
		return "", errors.New("unexpected operation")
	}))}
	for _, id := range []string{"success", "failed"} {
		t.Run(id, func(t *testing.T) {
			t.Parallel()
			ctx := imp.NewOccContext(nil)
			txn := &namedAttempt{OccTransaction: &imp.OccTransaction{}, id: id}
			_, _, err := core.Process(txn, ctx, nil, nil, nil, c, false)
			if id == "failed" && !errors.Is(err, rejected) || id == "success" && err != nil {
				t.Fatalf("%s: %v", id, err)
			}
		})
	}
	t.Cleanup(func() {
		if len(discarded) != 1 || <-discarded != "failed" {
			t.Error("expected only the rejected attempt to be discarded")
		}
	})
}

type namedAttempt struct {
	*imp.OccTransaction
	id            string
	reads, writes imp.Set
}

func (a *namedAttempt) GetID() string         { return a.id }
func (a *namedAttempt) GetWriteSet() core.Set { return a.writes }
func (a *namedAttempt) GetReadSet() core.Set  { return a.reads }

func TestNilRedisClient(t *testing.T) {
	var client *redis.Client
	if mgr, err := NewManager(&testAdapter{}, "test", client); err == nil || mgr != nil {
		t.Fatalf("nil client accepted: %v, %v", mgr, err)
	}
}
