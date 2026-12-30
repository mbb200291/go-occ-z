package occ

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"os"
	"slices"

	"testing"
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
	if err != nil || !r.HistoryRecorded || !maps.Equal(a.values, after) || len(s.data) != 1 {
		t.Fatal(r, err, a.values)
	}
	a.values["b"] = 5
	// Restore explicitly overwrites later edits. Its own backup captures them.
	after["b"] = 5
	a.failAt = a.writes + 2
	if failed, err := m.RestoreBefore(r.TxnID); !errors.Is(err, ErrCommit) || !failed.HistoryRecorded || !maps.Equal(a.values, after) || len(s.data) != 2 {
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

func TestHistoryRequiredBeforeWrites(t *testing.T) {
	t.Chdir(t.TempDir())
	a := &memoryAdapter{values: map[string]int{"x": 1, "y": 3}}
	s := &archive{fail: true}
	m := openHistory(t, a, s)
	cmds := []Command{increment("x"), commandFunc(func(c Context) (any, error) { return nil, c.DeleteData("y") })}
	r, err := m.RunExclusiveWithResult(cmds)
	if !errors.Is(err, ErrCommit) || r.HistoryRecorded || a.writes != 0 || a.values["y"] != 3 || len(s.calls) != 1 {
		t.Fatal(err, r, a.values, s.calls)
	}
	if _, err = os.Stat(".occ/" + r.TxnID + ".jsonl"); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	info := s.calls[0]
	if info.ID != r.TxnID || !slices.Equal(info.ReadSet, []string{"x"}) || !slices.Equal(info.WriteSet, []string{"x", "y"}) {
		t.Fatal(info)
	}
	s.fail = false
	next, err := m.RunWithResult(cmds)
	if err != nil || !next.HistoryRecorded || len(s.data) != 2 || a.writes != 1 || next.TxnID == r.TxnID {
		t.Fatal(err, next, a.values)
	}
}

func TestHistoryRawJSONL(t *testing.T) {
	t.Chdir(t.TempDir())
	a := &memoryAdapter{values: map[string]int{"x": 1}}
	s := &archive{}
	m := openHistory(t, a, s)
	for _, cmd := range []Command{readValue("x"), commandFunc(func(c Context) (any, error) { return nil, c.DeleteData("missing") })} {
		if r, err := m.RunWithResult([]Command{cmd}); err != nil || r.HistoryRecorded || len(s.calls) != 0 {
			t.Fatal(r, err)
		}
	}
	r, err := m.RunWithResult([]Command{increment("x")})
	if err != nil {
		t.Fatal(err)
	}
	b := s.data[r.TxnID]
	if string(b) != "{\"TargetBytes\":\"eA==\",\"Exist\":true,\"Content\":\"MQ==\"}\n" {
		t.Fatalf("unexpected journal: %s", b)
	}
	for _, bad := range [][]byte{nil, b[:len(b)-1], append(bytes.Clone(b), '!'), append(bytes.Clone(b), b...)} {
		s.data[r.TxnID] = bad
		if _, err = m.RestoreBefore(r.TxnID); !errors.Is(err, ErrHistoryCorrupt) || a.writes != 1 {
			t.Fatal(err, a.writes)
		}
	}
}

type partialStore struct{ archive }

func (*partialStore) Write(TransactionInfo, io.Reader) error { return nil }

func TestHistoryIncompleteConsumption(t *testing.T) {
	t.Chdir(t.TempDir())
	a := &memoryAdapter{values: map[string]int{"x": 1}}
	m, err := NewManager(a, Config{History: &partialStore{}})
	if err != nil {
		t.Fatal(err)
	}
	defer m.manager.Lock.Close()
	_, err = m.Run([]Command{increment("x")})
	if !errors.Is(err, ErrCommit) || !errors.Is(err, io.ErrUnexpectedEOF) || a.writes != 0 {
		t.Fatal(err, a.writes)
	}
}
