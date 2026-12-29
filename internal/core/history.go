package core

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const committedSuffix = ".committed"

var (
	ErrHistoryCorrupt  = errors.New("occ: invalid history")
	ErrHistoryChanged  = errors.New("occ: target changed since commit")
	ErrHistoryDisabled = errors.New("occ: history disabled")
)

// TransactionInfo describes one attempt. The sets are sorted snapshots.
type TransactionInfo struct {
	ID                string
	ReadSet, WriteSet []string
}

// HistoryStore receives an opaque, complete journal. Write must consume it
// synchronously and publish durably and idempotently by ID. Read must return
// the original bytes. Implementations must support concurrent calls.
type HistoryStore interface {
	Write(TransactionInfo, io.Reader) error
	Read(string) (io.ReadCloser, error)
	Delete(string) error
}

// HistoryTransaction opts an attempt into retaining the local undo journal.
// Committed refers to storage, independently of the coordinator's Finish.
type HistoryTransaction struct {
	Transaction
	Committed bool
}

type historyMeta struct {
	ID string
	// Keep binary target names lossless, just like backupEntryRecord.
	Reads, Writes [][]byte
	After         [][]byte // nil means absent, otherwise SHA-256 of the serialized value
}

type footer struct {
	HistoryV1 []byte
	Sum       []byte
}

func targetNames(set Set) [][]byte {
	keys := make([][]byte, 0, set.Size())
	for k := range set.All() {
		keys = append(keys, []byte(k))
	}
	slices.SortFunc(keys, bytes.Compare)
	return keys
}

func fingerprint(a TargetAdapter, v any, exists bool) ([]byte, error) {
	if !exists {
		return nil, nil
	}
	b, err := a.Serialize(v)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(b)
	return sum[:], nil
}

func committedPath(id string) string { return filepath.Join(".occ", id+committedSuffix) }

// The only commit point is the same-directory rename. Until then even a
// complete footer is part of a rollback journal.
func (bfh *BackupFileHandler) seal(txn *HistoryTransaction, a TargetAdapter, changes []targetChange) error {
	meta := historyMeta{ID: txn.GetID(), Reads: targetNames(txn.GetReadSet()), Writes: targetNames(txn.GetWriteSet())}
	for _, c := range changes {
		value, exists, err := a.Read(c.target)
		if err != nil {
			return err
		}
		if exists != c.exists {
			return fmt.Errorf("unexpected presence after write: %q", c.target)
		}
		sum, err := fingerprint(a, value, exists)
		if err != nil {
			return err
		}
		meta.After = append(meta.After, sum)
	}
	data, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(bfh.path(), os.O_RDWR|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	h := sha256.New()
	if _, err = io.Copy(h, f); err == nil {
		h.Write(data)
		err = json.NewEncoder(f).Encode(footer{data, h.Sum(nil)})
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	dest := committedPath(meta.ID)
	if _, err = os.Lstat(dest); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("cannot reserve history %q: %v", meta.ID, err)
	}
	if err = os.Rename(bfh.path(), dest); err != nil {
		_, srcErr := os.Stat(bfh.path())
		_, dstErr := os.Lstat(dest)
		if srcErr != nil || !errors.Is(dstErr, os.ErrNotExist) {
			return errors.Join(ErrCommitUncertain, err, srcErr, dstErr)
		}
		return err
	}
	if err = SyncDir(".occ"); err != nil {
		return errors.Join(ErrCommitUncertain, err)
	}
	txn.Committed = true
	return nil
}

func isFooter(line []byte) bool { return bytes.HasPrefix(line, []byte(`{"HistoryV1":`)) }

// Decode the opaque archive before executing any command. Publication only
// needs metadata, so it can discard each Before record as it goes.
func readArchive(id string, src io.Reader, keep bool) (TransactionInfo, []BackupEntry, [][]byte, error) {
	r := bufio.NewReader(src)
	h := sha256.New()
	var entries []BackupEntry
	seen := map[string]bool{}
	var info TransactionInfo
	for {
		line, err := r.ReadBytes('\n')
		if err != nil {
			return info, nil, nil, errors.Join(ErrHistoryCorrupt, err)
		}
		if !isFooter(line) {
			entry, err := decodeBackupEntry(line)
			if err != nil || seen[entry.Target] {
				return info, nil, nil, ErrHistoryCorrupt
			}
			seen[entry.Target] = true
			if keep {
				entries = append(entries, entry)
			}
			h.Write(line)
			continue
		}
		var end footer
		var meta historyMeta
		if json.Unmarshal(line, &end) != nil || json.Unmarshal(end.HistoryV1, &meta) != nil {
			return info, nil, nil, ErrHistoryCorrupt
		}
		h.Write(end.HistoryV1)
		if _, err = r.Peek(1); err != io.EOF || !bytes.Equal(end.Sum, h.Sum(nil)) {
			return info, nil, nil, ErrHistoryCorrupt
		}
		if meta.ID != id || len(seen) == 0 || len(meta.After) != len(seen) {
			return info, nil, nil, ErrHistoryCorrupt
		}
		info.ID = id
		for _, k := range meta.Reads {
			info.ReadSet = append(info.ReadSet, string(k))
		}
		for _, k := range meta.Writes {
			info.WriteSet = append(info.WriteSet, string(k))
			delete(seen, string(k))
		}
		if len(seen) != 0 {
			return info, nil, nil, ErrHistoryCorrupt
		}
		for _, sum := range meta.After {
			if sum != nil && len(sum) != sha256.Size {
				return info, nil, nil, ErrHistoryCorrupt
			}
		}
		return info, entries, meta.After, nil
	}
}

// Publish is called only with IDs from this manager's committed transactions
// or from the startup scan, never with an arbitrary caller-supplied path.
func Publish(store HistoryStore, id string) (pending bool, err error) {
	path := committedPath(id)
	if err = writeArchive(store, id, path); err != nil {
		return true, err
	}
	if err = os.Remove(path); err != nil {
		return true, err
	}
	// After unlink there is nothing to retry in this process. A crash
	// before directory sync can cause an identical delivery on startup.
	return false, SyncDir(".occ")
}

func writeArchive(store HistoryStore, id, path string) (err error) {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, _, _, err := readArchive(id, f, false)
	if err != nil {
		return err
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return store.Write(info, f)
}

type restoreCommand struct {
	adapter TargetAdapter
	before  []BackupEntry
	after   [][]byte
}

func validHistoryID(id string) bool {
	return id != "" && strings.Trim(id, "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567") == ""
}

func LoadRestore(store HistoryStore, a TargetAdapter, id string) (Command, error) {
	if store == nil {
		return nil, ErrHistoryDisabled
	}
	if !validHistoryID(id) {
		return nil, ErrHistoryCorrupt
	}
	r, err := store.Read(id)
	if err != nil {
		return nil, err
	}
	_, entries, after, err := readArchive(id, r, true)
	if err = errors.Join(err, r.Close()); err != nil {
		return nil, err
	}
	return &restoreCommand{a, entries, after}, nil
}

func (c *restoreCommand) Execute(ctx Context) (any, error) {
	for i, e := range c.before {
		v, exists, err := ctx.ReadData(e.Target)
		if err != nil {
			return nil, err
		}
		sum, err := fingerprint(c.adapter, v, exists)
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(sum, c.after[i]) {
			return nil, fmt.Errorf("%w: %q", ErrHistoryChanged, e.Target)
		}
	}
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
