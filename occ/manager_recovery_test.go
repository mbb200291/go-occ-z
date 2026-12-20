package occ

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"
)

type recoveryTestCommand func(Context) (any, error)

func (c recoveryTestCommand) Execute(ctx Context) (any, error) {
	return c(ctx)
}

func uncaughtPanic(run func()) (value any) {
	defer func() { value = recover() }()
	run()
	return nil
}

func TestManagerRejectsTransactionsAfterStoragePanic(t *testing.T) {
	for _, cause := range []error{ErrCommitUncertain, ErrRollback, errors.New("command panic")} {
		t.Run(cause.Error(), func(t *testing.T) {
			t.Chdir(t.TempDir())
			mgr, err := NewManager(struct{ TargetAdapter }{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = mgr.manager.Lock.Close() })
			failure := fmt.Errorf("wrapped failure: %w", cause)
			cmd := recoveryTestCommand(func(Context) (any, error) { panic(failure) })
			got := uncaughtPanic(func() { _, _ = mgr.Run([]Command{cmd}) })
			if got != failure {
				t.Fatalf("panic = %v, want %v", got, failure)
			}
			var want error
			if cause == ErrCommitUncertain || cause == ErrRollback {
				want = ErrRecoveryRequired
			}
			next := recoveryTestCommand(func(Context) (any, error) { return nil, nil })
			for _, run := range []func([]Command) ([]any, error){mgr.Run, mgr.RunExclusive} {
				if _, err := run([]Command{next}); !errors.Is(err, want) {
					t.Fatalf("next transaction error = %v, want %v", err, want)
				}
			}
		})
	}
}

type panicOnWrite struct {
	*memoryAdapter
	panicAt int
	cause   any
}

func (a panicOnWrite) Write(k string, v any) error {
	err := a.memoryAdapter.Write(k, v)
	if a.writes == a.panicAt {
		panic(a.cause)
	}
	return err
}

func TestManagerStopsAfterAdapterPanic(t *testing.T) {
	for _, phase := range []string{"commit", "rollback"} {
		t.Run(phase, func(t *testing.T) {
			mgr, a := testManager(t)
			panicAt := 1
			if phase == "rollback" {
				a.failOnce = true
				panicAt = 2
			}
			var cause any = "storage panic"
			if phase == "rollback" {
				cause = errors.New("restore panic")
			}
			mgr.manager.Adapter = panicOnWrite{a, panicAt, cause}
			got := uncaughtPanic(func() { _, _ = mgr.Run([]Command{increment("x")}) })
			failure, ok := got.(*StoragePanicError)
			if !ok || failure.Phase != phase || failure.Value != cause {
				t.Fatalf("panic = %v", got)
			}
			if original, ok := cause.(error); ok && !errors.Is(failure, original) {
				t.Fatal("lost original error")
			}
			backups, err := filepath.Glob(".occ/*.jsonl")
			if err != nil || len(backups) != 1 {
				t.Fatalf("backups = %v, err = %v", backups, err)
			}
			for _, run := range []func([]Command) ([]any, error){mgr.Run, mgr.RunExclusive} {
				if _, err := run([]Command{readValue("y")}); !errors.Is(err, ErrRecoveryRequired) {
					t.Errorf("unrelated read returned %v, want ErrRecoveryRequired", err)
				}
			}
		})
	}
}
