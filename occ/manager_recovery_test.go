package occ

import (
	"errors"
	"fmt"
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
			t.Cleanup(func() { _ = mgr.lock.Close() })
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
