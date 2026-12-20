package occ

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

const interruptedExitCode = 73

// restartFileAdapter keeps targets on disk so a fresh process can recover them.
type restartFileAdapter struct{ exitAfter int }

func (*restartFileAdapter) Read(key string) (any, bool, error) {
	data, err := os.ReadFile(filepath.Join("targets", key))
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	return string(data), err == nil, err
}

func (a *restartFileAdapter) Write(key string, value any) error {
	f, err := os.OpenFile(filepath.Join("targets", key), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = f.WriteString(value.(string))
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return a.afterMutation()
}

func (a *restartFileAdapter) Delete(key string) error {
	if err := os.Remove(filepath.Join("targets", key)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return a.afterMutation()
}

func (a *restartFileAdapter) afterMutation() error {
	if runtime.GOOS != "windows" {
		dir, err := os.Open("targets")
		if err != nil {
			return err
		}
		if err := errors.Join(dir.Sync(), dir.Close()); err != nil {
			return err
		}
	}
	if a.exitAfter > 0 {
		a.exitAfter--
		if a.exitAfter == 0 {
			// Exit after the mutation reaches storage, without deferred cleanup.
			os.Exit(interruptedExitCode)
		}
	}
	return nil
}

func (*restartFileAdapter) Serialize(value any) ([]byte, error) {
	return []byte(value.(string)), nil
}

func (*restartFileAdapter) UnSerialize(data []byte) (any, error) {
	return string(data), nil
}

func TestFileAdapterRecoveryAcrossProcesses(t *testing.T) {
	if mode := os.Getenv("OCC_RESTART_TEST_MODE"); mode != "" {
		adapter := &restartFileAdapter{}
		switch mode {
		case "interrupted":
			adapter.exitAfter = 3
		case "recovery":
			adapter.exitAfter = 1
		}
		mgr, err := NewManager(adapter)
		if err != nil {
			t.Fatal(err)
		}
		if mode == "recovery" {
			t.Fatal("startup recovery returned before the injected exit")
		}
		_, err = mgr.Run([]Command{commandFunc(func(ctx Context) (any, error) {
			if err := ctx.SetData("created", "new"); err != nil {
				return nil, err
			}
			if err := ctx.SetData("updated", "new"); err != nil {
				return nil, err
			}
			return nil, ctx.DeleteData("deleted")
		})})
		if err != nil {
			t.Fatal(err)
		}
		return
	}

	for _, mode := range []string{"interrupted", "interrupted twice", "committed"} {
		t.Run(mode, func(t *testing.T) {
			t.Chdir(t.TempDir())
			if err := os.Mkdir("targets", 0700); err != nil {
				t.Fatal(err)
			}
			adapter := &restartFileAdapter{}
			for _, key := range []string{"updated", "deleted"} {
				if err := adapter.Write(key, "old"); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			runChild := func(childMode string) {
				t.Helper()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFileAdapterRecoveryAcrossProcesses$")
				cmd.Env = append(os.Environ(), "OCC_RESTART_TEST_MODE="+childMode)
				out, err := cmd.CombinedOutput()
				if childMode == "committed" {
					if err != nil {
						t.Fatalf("commit subprocess: %v\n%s", err, out)
					}
					return
				}
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ExitCode() != interruptedExitCode {
					t.Fatalf("%s subprocess: %v\n%s", childMode, err, out)
				}
			}
			if mode == "committed" {
				runChild("committed")
			} else {
				runChild("interrupted")
			}

			assertTarget := func(key string, want any, exists bool) {
				t.Helper()
				got, present, err := adapter.Read(key)
				if err != nil || present != exists || got != want {
					t.Fatalf("%s = (%v, %t, %v), want (%v, %t, nil)", key, got, present, err, want, exists)
				}
			}
			assertTarget("created", "new", true)
			assertTarget("updated", "new", true)
			assertTarget("deleted", nil, false)

			backups, err := filepath.Glob(".occ/*.jsonl")
			if err != nil || (mode != "committed" && len(backups) != 1) || (mode == "committed" && len(backups) != 0) {
				t.Fatalf("unexpected backups before startup: %v, %v", backups, err)
			}
			if mode == "interrupted twice" {
				runChild("recovery")
				restored := 0
				for key, original := range map[string]any{"created": nil, "updated": "old", "deleted": "old"} {
					value, exists, err := adapter.Read(key)
					if err != nil {
						t.Fatal(err)
					}
					if value == original && exists == (original != nil) {
						restored++
					}
				}
				if restored != 1 {
					t.Fatalf("first recovery restored %d targets, want 1", restored)
				}
				if _, err := os.Stat(backups[0]); err != nil {
					t.Fatalf("backup after interrupted recovery: %v", err)
				}
			}
			mgr, err := NewManager(adapter)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := mgr.manager.Lock.Close(); err != nil {
					t.Error(err)
				}
			})
			if mode != "committed" {
				assertTarget("created", nil, false)
				assertTarget("updated", "old", true)
				assertTarget("deleted", "old", true)
			} else {
				assertTarget("created", "new", true)
				assertTarget("updated", "new", true)
				assertTarget("deleted", nil, false)
			}
			backups, err = filepath.Glob(".occ/*.jsonl")
			if err != nil || len(backups) != 0 {
				t.Fatalf("backups remain after startup: %v, %v", backups, err)
			}
		})
	}
}
