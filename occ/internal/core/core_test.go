package core

import (
	"errors"
	"fmt"
	"iter"
	"math"
	"os"
	"os/exec"
	"testing"
	"time"
)

type testSet map[string]bool

func (s testSet) Contains(k string) bool { _, ok := s[k]; return ok }
func (s testSet) Size() int              { return len(s) }
func (s testSet) All() iter.Seq2[string, bool] {
	return func(yield func(string, bool) bool) {
		for k := range s {
			if !yield(k, s[k]) {
				return
			}
		}
	}
}
func (s testSet) IsDisjoint(o Set) bool {
	for k := range s {
		if o.Contains(k) {
			return false
		}
	}
	return true
}

type testTxn struct {
	id            string
	r, v, w       uint64
	reads, writes testSet
	data          map[string]any
}

func (t *testTxn) GetID() string            { return t.id }
func (t *testTxn) GetReadTime() uint64      { return t.r }
func (t *testTxn) GetValidateTime() uint64  { return t.v }
func (t *testTxn) GetWriteTime() uint64     { return t.w }
func (t *testTxn) SetReadTime(v uint64)     { t.r = v }
func (t *testTxn) SetValidateTime(v uint64) { t.v = v }
func (t *testTxn) SetWriteTime(v uint64)    { t.w = v }
func (t *testTxn) GetReadSet() Set          { return t.reads }
func (t *testTxn) GetWriteSet() Set         { return t.writes }
func (t *testTxn) GetData(k string) any     { return t.data[k] }

func TestValidationRules(t *testing.T) {
	for _, tc := range []struct {
		name        string
		finish      uint64
		read, write string
		want        bool
	}{
		{"completed before read", 9, "x", "x", true},
		{"overlapping read", 15, "x", "y", false},
		{"completed blind write", 15, "y", "x", true},
		{"inflight write/write", math.MaxInt64, "y", "x", false},
		{"inflight disjoint", math.MaxInt64, "y", "z", true},
		{"equal read timestamp is overlap", 10, "x", "y", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prev := &testTxn{w: tc.finish, writes: testSet{"x": true}}
			cur := &testTxn{r: 10, w: math.MaxInt64, reads: testSet{tc.read: true}, writes: testSet{tc.write: true}}
			if got := validatePair(prev, cur); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}
func TestRetryOnlyBareConflict(t *testing.T) {
	sentinel := errors.New("storage")
	for _, tc := range []struct {
		name  string
		err   error
		calls int
	}{
		{"success", nil, 1}, {"conflict", ErrConflict, 3}, {"wrapped conflict", fmt.Errorf("command: %w", ErrConflict), 1}, {"storage", sentinel, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := 0
			err := RetryProcess(RetryOptions{MaxRetries: 2, BaseDelay: time.Nanosecond, MaxDelay: time.Nanosecond}, func() error { n++; return tc.err })
			if n != tc.calls || err != tc.err {
				t.Fatalf("calls=%d err=%v", n, err)
			}
		})
	}
}
func TestRetryJitterBounds(t *testing.T) {
	for _, d := range []time.Duration{1, 3, time.Millisecond, time.Second} {
		if got := retryWait(d, false); got != d {
			t.Fatal(got)
		}
		for range 100 {
			got := retryWait(d, true)
			if got < d-d/2 || got > d {
				t.Fatalf("delay=%v wait=%v", d, got)
			}
		}
	}
}

type testAdapter struct {
	values    map[string]string
	failWrite bool
	writes    int
}

func (a *testAdapter) Read(k string) (any, bool, error) {
	v, ok := a.values[k]
	if !ok {
		return nil, false, nil
	}
	return v, true, nil
}
func (a *testAdapter) Write(k string, v any) error {
	a.writes++
	if a.failWrite {
		return errors.New("write failed")
	}
	a.values[k] = v.(string)
	return nil
}
func (a *testAdapter) Delete(k string) error             { delete(a.values, k); return nil }
func (a *testAdapter) Serialize(v any) ([]byte, error)   { return []byte(v.(string)), nil }
func (a *testAdapter) UnSerialize(b []byte) (any, error) { return string(b), nil }
func prepareBackup(t *testing.T, id, target, tail string) string {
	t.Helper()
	h := NewBackupFileHandler(id)
	if err := h.SaveBackup(BackupEntry{Target: target, Exist: true, Content: []byte("old")}); err != nil {
		t.Fatal(err)
	}
	if tail != "" {
		f, err := os.OpenFile(h.path(), os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.WriteString(tail)
		if err := errors.Join(err, f.Close()); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.Sync(); err != nil {
		t.Fatal(err)
	}
	return h.path()
}

func TestRecoveryBackupStates(t *testing.T) {
	for _, tail := range []string{"", `{"TargetBytes":`} {
		t.Run(fmt.Sprintf("tail length %d", len(tail)), func(t *testing.T) {
			t.Chdir(t.TempDir())
			target := "path with spaces/電影\n"
			path := prepareBackup(t, "txn", target, tail)
			a := &testAdapter{values: map[string]string{target: "new"}}
			if err := Recovery(a); err != nil {
				t.Fatal(err)
			}
			if a.values[target] != "old" {
				t.Fatal(a.values)
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("backup not cleaned: %v", err)
			}
			if err := Recovery(a); err != nil || a.writes != 1 {
				t.Fatalf("recovery replayed removed backup: %v, writes=%d", err, a.writes)
			}
		})
	}
}

func TestRecoveryCanResumeAfterFailure(t *testing.T) {
	t.Chdir(t.TempDir())
	path := prepareBackup(t, "txn", "x", `{"TargetBytes":`)
	a := &testAdapter{values: map[string]string{"x": "new"}, failWrite: true}
	if err := Recovery(a); err == nil {
		t.Fatal("expected error")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("backup not retained: %v", err)
	}
	a.failWrite = false
	if err := Recovery(a); err != nil {
		t.Fatal(err)
	}
	if a.values["x"] != "old" {
		t.Fatal(a.values)
	}
}

func TestRecoveryRejectsCorruptCompleteRecord(t *testing.T) {
	t.Chdir(t.TempDir())
	path := prepareBackup(t, "txn", "x", "BROKEN\n")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	a := &testAdapter{values: map[string]string{"x": "new"}}
	if err := Recovery(a); err == nil {
		t.Fatal("expected error")
	}
	after, err := os.ReadFile(path)
	if err != nil || string(before) != string(after) || a.writes != 0 {
		t.Fatal("corrupt backup changed storage or backup", err)
	}
}

func TestRecoveryWithoutBackup(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.MkdirAll(".occ", 0700); err != nil {
		t.Fatal(err)
	}
	if err := Recovery(&testAdapter{}); err != nil {
		t.Fatal(err)
	}
}

func TestRecoveryAfterProcessExit(t *testing.T) {
	if os.Getenv("OCC_TEST_CRASH") == "1" {
		prepareBackup(t, "crashed", "x", `{"TargetBytes":`)
		os.Exit(17)
	}
	t.Chdir(t.TempDir())
	cmd := exec.Command(os.Args[0], "-test.run=^TestRecoveryAfterProcessExit$")
	cmd.Env = append(os.Environ(), "OCC_TEST_CRASH=1")
	b, e := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(e, &exit) || exit.ExitCode() != 17 {
		t.Fatalf("child %v %s", e, b)
	}
	a := &testAdapter{values: map[string]string{"x": "new"}}
	if e := Recovery(a); e != nil {
		t.Fatal(e)
	}
	if a.values["x"] != "old" {
		t.Fatal(a.values)
	}
}
