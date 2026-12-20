package occ

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"
)

type runResult struct {
	outcomes []any
	err      error
}

func awaitReleaseTest[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatal("timed out waiting for transaction")
		var zero T
		return zero
	}
}

func waitForRelease(ctx context.Context, release <-chan struct{}) error {
	select {
	case <-release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type writeHookAdapter struct {
	*memoryAdapter
	write func(string, any) error
}

func (a writeHookAdapter) Write(key string, value any) error {
	return a.write(key, value)
}

func TestConcurrentCreateTracksMissingRead(t *testing.T) {
	mgr, adapter := testManager(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)

	readMissing, created := make(chan struct{}), make(chan struct{})
	done := make(chan runResult, 1)
	attempts := 0
	stalled := commandFunc(func(c Context) (any, error) {
		attempts++
		value, exists, err := c.ReadData("new")
		if err != nil {
			return nil, err
		}
		if attempts == 1 {
			if exists || value != nil {
				return nil, fmt.Errorf("first read = %v, %t, want absent", value, exists)
			}
			close(readMissing)
			if err := waitForRelease(ctx, created); err != nil {
				return nil, err
			}
			value, exists, err = c.ReadData("new")
			if err != nil || exists || value != nil {
				return nil, fmt.Errorf("repeat read in same attempt = %v, %t, %v, want absent", value, exists, err)
			}
		}
		if exists {
			return value, nil
		}
		return 2, c.SetData("new", 2)
	})
	wg.Go(func() {
		out, err := mgr.Run([]Command{stalled})
		done <- runResult{out, err}
	})
	awaitReleaseTest(t, ctx, readMissing)

	creator := commandFunc(func(c Context) (any, error) {
		_, exists, err := c.ReadData("new")
		if err != nil || exists {
			return nil, fmt.Errorf("creator expected an absent target, exists=%t, err=%v", exists, err)
		}
		return nil, c.SetData("new", 1)
	})
	if _, err := mgr.Run([]Command{creator}); err != nil {
		t.Fatal(err)
	}
	close(created)
	result := awaitReleaseTest(t, ctx, done)
	got, exists, err := adapter.Read("new")
	if result.err != nil || !reflect.DeepEqual(result.outcomes, []any{1}) ||
		attempts != 2 || adapter.writes != 1 || err != nil || !exists || got != 1 {
		t.Fatalf("outcomes=%v, run error=%v, attempts=%d, writes=%d, target=(%v,%t,%v)",
			result.outcomes, result.err, attempts, adapter.writes, got, exists, err)
	}
}

func TestDirtyReadDoesNotEscapeRolledBackWrite(t *testing.T) {
	mgr, adapter := testManager(t)
	mgr.manager.RetryOptions.MaxRetries = 1
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)

	dirtyWrite, rollback := make(chan struct{}), make(chan struct{})
	retrying, rolledBack := make(chan struct{}), make(chan struct{})
	injected := errors.New("injected write failure after mutation")
	mgr.manager.Adapter = writeHookAdapter{memoryAdapter: adapter, write: func(key string, value any) error {
		if err := adapter.Write(key, value); err != nil {
			return err
		}
		if key == "x" && value == 1 {
			close(dirtyWrite)
			if err := waitForRelease(ctx, rollback); err != nil {
				return err
			}
			return injected
		}
		return nil
	}}

	writerDone := make(chan runResult, 1)
	wg.Go(func() {
		out, err := mgr.Run([]Command{increment("x")})
		writerDone <- runResult{out, err}
	})
	awaitReleaseTest(t, ctx, dirtyWrite)

	var observed []any
	reader := commandFunc(func(c Context) (any, error) {
		if len(observed) == 1 {
			close(retrying)
			// This attempt registered its ReadTime before rollback finished.
			// It can still conflict even though the actual read waits here.
			if err := waitForRelease(ctx, rolledBack); err != nil {
				return nil, err
			}
		}
		value, exists, err := c.ReadData("x")
		if err != nil || !exists {
			return nil, fmt.Errorf("reader expected x to exist, exists=%t, err=%v", exists, err)
		}
		observed = append(observed, value)
		return value, nil
	})
	readerDone := make(chan runResult, 1)
	wg.Go(func() {
		out, err := mgr.Run([]Command{reader})
		readerDone <- runResult{out, err}
	})
	select {
	case <-retrying:
	case result := <-readerDone:
		t.Fatalf("reader finished before rollback: outcomes=%v, err=%v", result.outcomes, result.err)
	case <-ctx.Done():
		t.Fatal("reader did not retry while the dirty write was visible")
	}
	close(rollback)
	writer := awaitReleaseTest(t, ctx, writerDone)
	if writer.outcomes != nil || !errors.Is(writer.err, ErrCommit) || !errors.Is(writer.err, injected) {
		t.Fatalf("writer outcomes=%v, err=%v", writer.outcomes, writer.err)
	}
	close(rolledBack)
	result := awaitReleaseTest(t, ctx, readerDone)
	if result.err != nil || len(observed) < 2 || observed[0] != 1 ||
		!reflect.DeepEqual(result.outcomes, []any{0}) {
		t.Fatalf("observed=%v, outcomes=%v, err=%v", observed, result.outcomes, result.err)
	}
	for _, value := range observed[1:] {
		if value != 0 {
			t.Fatalf("retry read %v after rollback, want 0", value)
		}
	}
}

func requireDirectorySyncFault(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Windows skips backup directory sync")
	}
	// Unlink needs write and search permission. Opening the directory for
	// sync also needs read permission. Probe before using this fault.
	if err := os.Chmod(".occ", 0300); err != nil {
		t.Fatal(err)
	}
	dir, probeErr := os.Open(".occ")
	if err := os.Chmod(".occ", 0700); err != nil {
		t.Fatal(err)
	}
	if probeErr == nil {
		_ = dir.Close()
		t.Skip("process can open an unreadable directory")
	}
	if !errors.Is(probeErr, os.ErrPermission) {
		t.Fatal(probeErr)
	}
	t.Cleanup(func() {
		if err := os.Chmod(".occ", 0700); err != nil {
			t.Error(err)
		}
	})
}

func TestCommitUncertainAfterBackupRemoval(t *testing.T) {
	mgr, adapter := testManager(t)
	requireDirectorySyncFault(t)
	mgr.manager.Adapter = writeHookAdapter{memoryAdapter: adapter, write: func(key string, value any) error {
		if err := adapter.Write(key, value); err != nil {
			return err
		}
		return os.Chmod(".occ", 0300)
	}}
	got := uncaughtPanic(func() { _, _ = mgr.Run([]Command{increment("x")}) })
	err, ok := got.(error)
	if !ok || !errors.Is(err, ErrCommitUncertain) || !errors.Is(err, os.ErrPermission) ||
		!errors.Is(err, ErrCommit) || errors.Is(err, ErrRollback) {
		t.Fatalf("panic = %v, want ErrCommitUncertain with permission error", got)
	}
	if err := os.Chmod(".occ", 0700); err != nil {
		t.Fatal(err)
	}
	backups, err := filepath.Glob(".occ/*.jsonl")
	if err != nil || len(backups) != 0 {
		t.Fatalf("expected removed backup, got %v, %v", backups, err)
	}
	value, exists, err := adapter.Read("x")
	if err != nil || !exists || value != 1 || adapter.writes != 1 {
		t.Fatalf("unexpected rollback: x=(%v,%t,%v), writes=%d", value, exists, err, adapter.writes)
	}
	for _, run := range []func([]Command) ([]any, error){mgr.Run, mgr.RunExclusive} {
		if _, err := run([]Command{increment("x")}); !errors.Is(err, ErrRecoveryRequired) {
			t.Fatalf("next transaction: got %v, want ErrRecoveryRequired", err)
		}
	}
}

func TestUpdateOnlyRetriesAfterConcurrentChange(t *testing.T) {
	for _, change := range []string{"delete", "storage panic"} {
		t.Run(change, func(t *testing.T) {
			mgr, adapter := testManager(t)
			mgr.manager.RetryOptions.MaxRetries = 1
			if change == "storage panic" {
				mgr.manager.Adapter = panicOnWrite{adapter, 1, "injected panic"}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			var wg sync.WaitGroup
			t.Cleanup(wg.Wait)
			read, resume := make(chan struct{}), make(chan struct{})
			done := make(chan runResult, 1)
			var seen []bool
			update := commandFunc(func(c Context) (any, error) {
				_, exists, err := c.ReadData("x")
				if err != nil {
					return nil, err
				}
				seen = append(seen, exists)
				if len(seen) == 1 {
					close(read)
					if err := waitForRelease(ctx, resume); err != nil {
						return nil, err
					}
				}
				if !exists {
					return false, nil
				}
				return true, c.SetData("x", 42)
			})
			wg.Go(func() { out, err := mgr.Run([]Command{update}); done <- runResult{out, err} })
			awaitReleaseTest(t, ctx, read)
			if change == "delete" {
				_, err := mgr.Run([]Command{commandFunc(func(c Context) (any, error) { return nil, c.DeleteData("x") })})
				if err != nil {
					t.Fatal(err)
				}
			} else {
				got := uncaughtPanic(func() { _, _ = mgr.Run([]Command{increment("x")}) })
				failure, ok := got.(*StoragePanicError)
				if !ok || failure.Phase != "commit" || failure.Value != "injected panic" {
					t.Fatalf("unexpected panic: %v", got)
				}
			}
			close(resume)
			r := awaitReleaseTest(t, ctx, done)
			if change == "delete" {
				_, exists, err := adapter.Read("x")
				if err != nil || exists || adapter.writes != 0 || r.err != nil || !reflect.DeepEqual(r.outcomes, []any{false}) || !reflect.DeepEqual(seen, []bool{true, false}) {
					t.Fatalf("reads=%v outcomes=%v runErr=%v exists=%t writes=%d readErr=%v", seen, r.outcomes, r.err, exists, adapter.writes, err)
				}
			} else if !errors.Is(r.err, ErrRecoveryRequired) || r.outcomes != nil || !reflect.DeepEqual(seen, []bool{true}) || adapter.writes != 1 {
				t.Fatalf("reads=%v outcomes=%v err=%v writes=%d", seen, r.outcomes, r.err, adapter.writes)
			}
		})
	}
}

type failSecondBackup struct {
	*memoryAdapter
	reads   int
	changes int
	cause   error
}

func (a *failSecondBackup) Read(key string) (any, bool, error) {
	a.reads++
	if a.reads == 2 {
		if err := os.Chmod(".occ", 0300); err != nil {
			return nil, false, err
		}
		return nil, false, a.cause
	}
	return a.memoryAdapter.Read(key)
}
func (a *failSecondBackup) Write(key string, value any) error {
	a.changes++
	return a.memoryAdapter.Write(key, value)
}
func (a *failSecondBackup) Delete(key string) error {
	a.changes++
	return a.memoryAdapter.Delete(key)
}

func TestIncompleteBackupCleanupSyncFailure(t *testing.T) {
	mgr, adapter := testManager(t)
	requireDirectorySyncFault(t)
	fault := &failSecondBackup{memoryAdapter: adapter, cause: errors.New("backup read failed")}
	mgr.manager.Adapter = fault
	cmd := commandFunc(func(c Context) (any, error) {
		if err := c.SetData("x", 1); err != nil {
			return nil, err
		}
		return nil, c.SetData("y", 2)
	})
	got := uncaughtPanic(func() { _, _ = mgr.Run([]Command{cmd}) })
	err, ok := got.(error)
	if !ok || !errors.Is(err, ErrBackupCleanup) || !errors.Is(err, ErrCommit) || !errors.Is(err, fault.cause) || !errors.Is(err, os.ErrPermission) || errors.Is(err, ErrCommitUncertain) || errors.Is(err, ErrRollback) {
		t.Fatalf("unexpected panic: %v", got)
	}
	if fault.changes != 0 {
		t.Fatalf("unexpected adapter mutations: %d", fault.changes)
	}
	if _, err := mgr.Run([]Command{cmd}); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("next Run returned %v", err)
	}
}
