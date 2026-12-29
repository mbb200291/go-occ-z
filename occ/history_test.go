package occ

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

type archive struct {
	data  map[string][]byte
	calls []TransactionInfo
	fail  bool
}

func (s *archive) Write(info TransactionInfo, r io.Reader) error {
	s.calls = append(s.calls, info)
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if s.data == nil {
		s.data = map[string][]byte{}
	}
	if prev, ok := s.data[info.ID]; ok && !bytes.Equal(prev, b) {
		return errors.New("collision")
	}
	s.data[info.ID] = b
	if s.fail {
		return errors.New("lost storage reply")
	}
	return nil
}
func (s *archive) Read(id string) (io.ReadCloser, error) {
	b, ok := s.data[id]
	if !ok {
		return nil, os.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}
func (s *archive) Delete(id string) error { delete(s.data, id); return nil }

func openHistory(t *testing.T, a *memoryAdapter, s *archive) *occManager {
	t.Helper()
	m, err := NewManager(a, Config{History: s})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.manager.Lock.Close() })
	return m
}

func TestHistoryRestore(t *testing.T) {
	t.Chdir(t.TempDir())
	before := map[string]int{"b": 2, "c": 3}
	after := map[string]int{"a": 1, "b": 4}
	a := &memoryAdapter{values: maps.Clone(before)}
	s := &archive{}
	m := openHistory(t, a, s)
	r, err := m.RunWithResult([]Command{commandFunc(func(c Context) (any, error) {
		c.SetData("a", 1)
		c.SetData("b", 4)
		return nil, c.DeleteData("c")
	})})
	if err != nil || r.HistoryErr != nil || !maps.Equal(a.values, after) || len(s.data) != 1 {
		t.Fatal(r, err, a.values)
	}
	a.values["b"] = 5
	if _, err = m.RestoreBefore(r.TxnID); !errors.Is(err, ErrHistoryChanged) || a.values["a"] != 1 || len(a.values) != 2 {
		t.Fatal(err, a.values)
	}
	a.values["b"] = 4
	a.failAt = a.writes + 2
	if _, err = m.RestoreBefore(r.TxnID); !errors.Is(err, ErrCommit) || !maps.Equal(a.values, after) || len(s.data) != 1 {
		t.Fatal(err, a.values)
	}
	undo, err := m.RestoreBefore(r.TxnID)
	if err != nil || undo.TxnID == r.TxnID || !maps.Equal(a.values, before) {
		t.Fatal(undo, err, a.values)
	}
	if _, err = m.RestoreBefore(undo.TxnID); err != nil || !maps.Equal(a.values, after) {
		t.Fatal(err, a.values)
	}
}

func TestHistoryRestart(t *testing.T) {
	t.Chdir(t.TempDir())
	a := &memoryAdapter{values: map[string]int{"x": 1}}
	s := &archive{fail: true}
	m := openHistory(t, a, s)
	r, err := m.RunExclusiveWithResult([]Command{increment("x")})
	if err != nil || r.HistoryErr == nil || len(s.calls) != 1 {
		t.Fatal(r, err)
	}
	path := ".occ/" + r.TxnID + ".committed"
	if _, err = os.Stat(path); err != nil {
		t.Fatal(err)
	}
	if err = m.manager.Lock.Close(); err != nil {
		t.Fatal(err)
	}
	s.fail = false
	openHistory(t, a, s)
	if a.values["x"] != 2 || a.writes != 1 || len(s.calls) != 2 || s.calls[1].ID != r.TxnID || !slices.Equal(s.calls[1].ReadSet, []string{"x"}) || !slices.Equal(s.calls[1].WriteSet, []string{"x"}) {
		t.Fatal(a.values, s.calls)
	}
	if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

func TestHistoryRetryAndIntegrity(t *testing.T) {
	t.Chdir(t.TempDir())
	a := &memoryAdapter{values: map[string]int{"x": 1}}
	s := &archive{fail: true}
	m := openHistory(t, a, s)
	for _, cmd := range []Command{readValue("x"), commandFunc(func(c Context) (any, error) { return nil, c.DeleteData("missing") })} {
		if r, err := m.RunWithResult([]Command{cmd}); err != nil || r.HistoryRecorded || len(s.calls) != 0 {
			t.Fatal(r, err)
		}
	}
	r, err := m.RunWithResult([]Command{increment("x")})
	if err != nil || r.HistoryErr == nil || !slices.Equal(m.PendingHistory(), []string{r.TxnID}) {
		t.Fatal(r, err)
	}
	if err = m.RetryHistory(); err == nil {
		t.Fatal("expected lost reply")
	}
	s.fail = false
	if err = m.RetryHistory(); err != nil || len(m.PendingHistory()) != 0 || a.writes != 1 || len(s.calls) != 3 {
		t.Fatal(err, a.writes, s.calls)
	}
	b := s.data[r.TxnID]
	for _, bad := range [][]byte{b[:len(b)-1], append(bytes.Clone(b), '!'), bytes.Replace(b, []byte("MQ=="), []byte("Mg=="), 1)} {
		s.data[r.TxnID] = bad
		if _, err = m.RestoreBefore(r.TxnID); !errors.Is(err, ErrHistoryCorrupt) || a.writes != 1 {
			t.Fatal(err, a.writes)
		}
	}
}

func TestHistoryBeforeRenameRecovery(t *testing.T) {
	t.Chdir(t.TempDir())
	a := &memoryAdapter{values: map[string]int{"x": 1}}
	s := &archive{}
	m := openHistory(t, a, s)
	r, err := m.RunWithResult([]Command{increment("x")})
	if err != nil {
		t.Fatal(err)
	}
	if err = m.manager.Lock.Close(); err != nil {
		t.Fatal(err)
	}
	// Recreate the journal as it existed just before rename, footer included.
	if err = os.WriteFile(".occ/"+r.TxnID+".jsonl", s.data[r.TxnID], 0600); err != nil {
		t.Fatal(err)
	}
	openHistory(t, a, s)
	if a.values["x"] != 1 || len(s.calls) != 1 {
		t.Fatal(a.values, s.calls)
	}
}

type pauseRead struct {
	*memoryAdapter
	pause        atomic.Bool
	read, resume chan struct{}
}

func (a *pauseRead) Read(key string) (any, bool, error) {
	v, ok, err := a.memoryAdapter.Read(key)
	if a.pause.Swap(false) {
		close(a.read)
		<-a.resume
	}
	return v, ok, err
}

func TestHistoryRestoreRechecksAfterConflict(t *testing.T) {
	t.Chdir(t.TempDir())
	a := &pauseRead{memoryAdapter: &memoryAdapter{values: map[string]int{"x": 0}}, read: make(chan struct{}), resume: make(chan struct{})}
	s := &archive{}
	m, err := NewManager(a, Config{History: s})
	if err != nil {
		t.Fatal(err)
	}
	defer m.manager.Lock.Close()
	r, err := m.RunWithResult([]Command{increment("x")})
	if err != nil || r.HistoryErr != nil {
		t.Fatal(r, err)
	}
	a.pause.Store(true)
	done := make(chan error, 1)
	go func() { _, err := m.RestoreBefore(r.TxnID); done <- err }()
	select {
	case <-a.read:
	case err := <-done:
		t.Fatalf("unexpected early return: %v", err)
	case <-time.After(5 * time.Second):
		close(a.resume)
		t.Fatal("restore did not read")
	}
	_, err = m.Run([]Command{increment("x")})
	close(a.resume)
	restoreErr := <-done
	if err != nil || !errors.Is(restoreErr, ErrHistoryChanged) || a.values["x"] != 2 || len(s.calls) != 2 {
		t.Fatal(err, restoreErr, a.values, s.calls)
	}
}

func TestHistoryPendingRequiresStore(t *testing.T) {
	t.Chdir(t.TempDir())
	a := &memoryAdapter{values: map[string]int{"x": 0}}
	s := &archive{fail: true}
	m := openHistory(t, a, s)
	r, err := m.RunWithResult([]Command{increment("x")})
	if err != nil || r.HistoryErr == nil {
		t.Fatal(r, err)
	}
	if err = m.manager.Lock.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = NewManager(a); !errors.Is(err, ErrIniManager) {
		t.Fatal(err)
	}
	if err = os.WriteFile(".occ/"+r.TxnID+".jsonl", s.data[r.TxnID], 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = NewManager(a, Config{History: s}); !errors.Is(err, ErrIniManager) || a.values["x"] != 1 {
		t.Fatal(err, a.values)
	}
}
