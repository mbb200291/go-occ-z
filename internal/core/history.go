package core

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

var (
	ErrHistoryCorrupt  = errors.New("occ: invalid history")
	ErrHistoryDisabled = errors.New("occ: history disabled")
)

// TransactionInfo describes one attempt. The sets are sorted snapshots.
type TransactionInfo struct {
	ID                string
	ReadSet, WriteSet []string
}

// HistoryStore must synchronously persist the complete JSONL before returning
// nil from Write. An archived attempt can still fail. Calls can overlap.
type HistoryStore interface {
	Write(TransactionInfo, io.Reader) error
	Read(string) (io.ReadCloser, error)
	Delete(string) error
}

type HistoryTransaction struct {
	Transaction
	Store    HistoryStore
	Recorded bool
}

func targetNames(s Set) []string {
	keys := make([]string, 0, s.Size())
	for k := range s.All() {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// archive runs after backup sync, before the first target write or delete.
func (t *HistoryTransaction) archive(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info := TransactionInfo{ID: t.GetID(), ReadSet: targetNames(t.GetReadSet()), WriteSet: targetNames(t.GetWriteSet())}
	r := bufio.NewReader(f)
	if err = t.Store.Write(info, r); err != nil {
		return fmt.Errorf("save history %s: %w", info.ID, err)
	}
	if _, err = r.Peek(1); err != io.EOF {
		return fmt.Errorf("history %s: incomplete read: %w", info.ID, errors.Join(io.ErrUnexpectedEOF, err))
	}
	t.Recorded = true
	return nil
}

type restoreCommand struct {
	adapter TargetAdapter
	before  []BackupEntry
}

func LoadRestore(store HistoryStore, a TargetAdapter, id string) (Command, error) {
	if store == nil {
		return nil, ErrHistoryDisabled
	}
	if id == "" || strings.Trim(id, "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567") != "" {
		return nil, ErrHistoryCorrupt
	}
	src, err := store.Read(id)
	if err != nil {
		return nil, err
	}
	entries, err := readHistory(src)
	if err = errors.Join(err, src.Close()); err != nil {
		return nil, err
	}
	return &restoreCommand{a, entries}, nil
}

// Unlike crash recovery, a published journal must have complete lines.
// The store guarantees completeness across whole-record boundaries.
func readHistory(src io.Reader) ([]BackupEntry, error) {
	r := bufio.NewReader(src)
	var entries []BackupEntry
	seen := map[string]bool{}
	for {
		line, err := r.ReadBytes('\n')
		if err == io.EOF && len(line) == 0 && len(entries) > 0 {
			return entries, nil
		}
		if err != nil {
			return nil, errors.Join(ErrHistoryCorrupt, err)
		}
		e, err := decodeBackupEntry(line)
		if err != nil || seen[e.Target] {
			return nil, errors.Join(ErrHistoryCorrupt, err)
		}
		seen[e.Target] = true
		entries = append(entries, e)
	}
}

func (c *restoreCommand) Execute(ctx Context) (any, error) {
	for _, e := range c.before {
		if !e.Exist {
			if err := ctx.DeleteData(e.Target); err != nil {
				return nil, err
			}
			continue
		}
		v, err := c.adapter.UnSerialize(bytes.Clone(e.Content))
		if err != nil {
			return nil, err
		}
		if err = ctx.SetData(e.Target, v); err != nil {
			return nil, err
		}
	}
	return nil, nil
}
