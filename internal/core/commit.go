package core

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

const backupSuffix = ".jsonl"

var ErrCommitUncertain = errors.New("occ: commit durability uncertain")

var ErrBackupCleanup = errors.New("occ: incomplete backup cleanup failed")

type StoragePanicError struct {
	Phase string
	Value any
}

func (e *StoragePanicError) Error() string {
	return fmt.Sprintf("occ: panic during %s: %v", e.Phase, e.Value)
}

func (e *StoragePanicError) Unwrap() error {
	err, _ := e.Value.(error)
	return err
}

func wrapStoragePanic(phase string) {
	if value := recover(); value != nil {
		panic(&StoragePanicError{Phase: phase, Value: value})
	}
}

type BackupFileHandler struct {
	txnId string
}

type BackupEntry struct {
	Exist   bool
	Content []byte
	Target  string
}

type backupEntryRecord struct {
	TargetBytes []byte
	Exist       bool
	Content     []byte
}

func NewBackupFileHandler(txnId string) *BackupFileHandler {
	return &BackupFileHandler{
		txnId: txnId,
	}
}

func (bfh *BackupFileHandler) path() string {
	return filepath.Join(".occ", bfh.txnId+backupSuffix)
}

// SaveBackup appends one record. Call Sync before changing its target.
// A handler is used by one transaction at a time.
func (bfh *BackupFileHandler) SaveBackup(entry BackupEntry) error {
	if err := os.MkdirAll(".occ", 0755); err != nil {
		return err
	}
	file, err := os.OpenFile(bfh.path(), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = json.NewEncoder(file).Encode(backupEntryRecord{
		TargetBytes: []byte(entry.Target),
		Exist:       entry.Exist,
		Content:     entry.Content,
	})
	return errors.Join(err, file.Close())
}

func syncBackupPath(path string, flag int) error {
	file, err := os.OpenFile(path, flag, 0)
	if err != nil {
		return err
	}
	err = file.Sync()
	return errors.Join(err, file.Close())
}

func SyncDir(path string) error {
	// Windows FlushFileBuffers requires write access, which ordinary
	// directory handles do not support.
	if runtime.GOOS == "windows" {
		return nil
	}
	return syncBackupPath(path, os.O_RDONLY)
}

func (bfh *BackupFileHandler) Sync() error {
	if err := syncBackupPath(bfh.path(), os.O_RDWR); err != nil {
		return fmt.Errorf("sync %q: %w", bfh.path(), err)
	}
	if err := SyncDir(".occ"); err != nil {
		return fmt.Errorf("sync .occ: %w", err)
	}
	return nil
}

var errBackupRemovalSync = errors.New("backup removed but directory sync failed")

func (bfh *BackupFileHandler) RemoveBackups() error {
	if err := os.Remove(bfh.path()); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if err := SyncDir(".occ"); err != nil {
		return fmt.Errorf("%w: %w", errBackupRemovalSync, err)
	}
	return nil
}

func (bfh *BackupFileHandler) LoadBackups() iter.Seq2[BackupEntry, error] {
	return func(yield func(BackupEntry, error) bool) {
		file, err := os.Open(bfh.path())
		if os.IsNotExist(err) {
			return
		}
		if err != nil {
			yield(BackupEntry{}, err)
			return
		}
		defer file.Close()
		reader := bufio.NewReader(file)
		for {
			line, err := reader.ReadBytes('\n')
			// An unfinished last record was never followed by a successful Sync.
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				yield(BackupEntry{}, err)
				return
			}
			if isFooter(line) {
				// A crash can leave a sealed but not yet renamed undo file.
				var end footer
				if _, tail := reader.Peek(1); tail != io.EOF || json.Unmarshal(line, &end) != nil || len(end.HistoryV1) == 0 || len(end.Sum) != 32 {
					yield(BackupEntry{}, ErrHistoryCorrupt)
				}
				return
			}
			entry, err := decodeBackupEntry(line)
			if err != nil {
				yield(BackupEntry{}, fmt.Errorf("decode backup entry: %w", err))
				return
			}
			if !yield(entry, nil) {
				return
			}
		}
	}
}

func decodeBackupEntry(line []byte) (BackupEntry, error) {
	var record struct {
		TargetBytes json.RawMessage
		Target      *string // Plain-text key in earlier JSONL files.
		Exist       *bool
		Content     json.RawMessage
	}
	if err := json.Unmarshal(line, &record); err != nil {
		return BackupEntry{}, err
	}
	if record.Exist == nil || record.Content == nil {
		return BackupEntry{}, errors.New("backup record requires Exist and Content")
	}
	entry := BackupEntry{Exist: *record.Exist}
	if record.TargetBytes != nil {
		if record.TargetBytes[0] != '"' {
			return BackupEntry{}, errors.New("TargetBytes must be a base64 string")
		}
		var target []byte
		if err := json.Unmarshal(record.TargetBytes, &target); err != nil {
			return BackupEntry{}, fmt.Errorf("invalid TargetBytes: %w", err)
		}
		entry.Target = string(target)
	} else if record.Target != nil {
		entry.Target = *record.Target
	} else {
		return BackupEntry{}, errors.New("backup record requires a target")
	}
	if err := json.Unmarshal(record.Content, &entry.Content); err != nil {
		return BackupEntry{}, fmt.Errorf("invalid Content: %w", err)
	}
	return entry, nil
}

type targetChange struct {
	target string
	exists bool
}

func (bfh *BackupFileHandler) prepareChanges(txn Transaction, adpt TargetAdapter) ([]targetChange, error) {
	var changes []targetChange
	for target, newExists := range txn.GetWriteSet().All() {
		original, oldExists, err := adpt.Read(target)
		if err != nil {
			return nil, err
		}
		if !oldExists && !newExists {
			continue
		}

		entry := BackupEntry{Target: target}
		if !oldExists { // CREATE
			entry.Exist = false
		} else { // UPDATE or DELETE
			entry.Exist = true
			entry.Content, err = adpt.Serialize(original)
			if err != nil {
				return nil, err
			}
		}
		if err := bfh.SaveBackup(entry); err != nil {
			return nil, err
		}
		changes = append(changes, targetChange{target, newExists})
	}
	if len(changes) > 0 {
		if err := bfh.Sync(); err != nil {
			return nil, fmt.Errorf("sync transaction backup: %w", err)
		}
	}
	return changes, nil
}

var errNeedsRollback = errors.New("commit failed after writes began")

// Commit persists all backups before applying the first change.
func Commit(txn Transaction, adpt TargetAdapter) error {
	defer wrapStoragePanic("commit")
	bfh := NewBackupFileHandler(txn.GetID())
	changes, err := bfh.prepareChanges(txn, adpt)
	if err != nil {
		// No target has changed. Discard the partial backup before accepting more work.
		if cleanupErr := bfh.RemoveBackups(); cleanupErr != nil {
			return errors.Join(err, fmt.Errorf("%w: %w", ErrBackupCleanup, cleanupErr))
		}
		return err
	}
	if len(changes) == 0 {
		return nil
	}
	for _, change := range changes {
		if change.exists {
			err = adpt.Write(change.target, txn.GetData(change.target))
		} else {
			err = adpt.Delete(change.target)
		}
		if err != nil {
			return fmt.Errorf("%w: %w", errNeedsRollback, err)
		}
	}
	if history, ok := txn.(*HistoryTransaction); ok {
		if err := bfh.seal(history, adpt, changes); err != nil {
			if errors.Is(err, ErrCommitUncertain) {
				return err
			}
			return errors.Join(errNeedsRollback, err)
		}
		return nil
	}
	if err := bfh.RemoveBackups(); err != nil {
		if errors.Is(err, errBackupRemovalSync) {
			return fmt.Errorf("%w: %w", ErrCommitUncertain, err)
		}
		return fmt.Errorf("%w: %w", errNeedsRollback, err)
	}
	return nil
}

// commitWithRollback restores the backup on a recoverable commit failure.
func commitWithRollback(txn Transaction, adpt TargetAdapter) error {
	err := Commit(txn, adpt)
	if err == nil {
		return nil
	}
	err = fmt.Errorf("%w : %w", ErrCommit, err)
	if !errors.Is(err, errNeedsRollback) {
		if errors.Is(err, ErrCommitUncertain) || errors.Is(err, ErrBackupCleanup) {
			panic(err)
		}
		return err
	}
	if rollbackErr := Withdraw(txn.GetID(), adpt); rollbackErr != nil {
		panic(errors.Join(ErrCommit, fmt.Errorf("%w: %w", ErrRollback, rollbackErr), err))
	}
	return err
}

// Withdraw restores targets from backup entries.
func Withdraw(txnId string, adpt TargetAdapter) error {
	defer wrapStoragePanic("rollback")
	bfh := NewBackupFileHandler(txnId)
	// Validate pass
	for _, err := range bfh.LoadBackups() {
		if err != nil {
			return err
		}
	}
	// Actual Restore Pass
	for backEntry, err := range bfh.LoadBackups() {
		if err != nil {
			return err
		}
		target := backEntry.Target
		if !backEntry.Exist { // Restore DELETE
			if err := adpt.Delete(target); err != nil {
				return fmt.Errorf("failed to revert created target %q: %w", target, err)
			}
			continue
		}
		ori, err := adpt.UnSerialize(backEntry.Content) // Restore UPDATE & CREATE
		if err != nil {
			return fmt.Errorf("failed to unserialize backup for %q: %w", target, err)
		}
		if err := adpt.Write(target, ori); err != nil {
			return fmt.Errorf("failed to revert target %q: %w", target, err)
		}
	}
	return bfh.RemoveBackups()
}

// TargetAdapter reads and changes targets. Read reports a missing target as
// (nil, false, nil). Write creates or replaces a target. Delete succeeds
// even if the target is already absent. Both operations must be idempotent
// because recovery may replay them after an interrupted rollback.
// For power-loss recovery, successful Write and Delete calls must persist
// their changes, including any directory entries they create or remove.
type TargetAdapter interface {
	Read(string) (any, bool, error)
	Write(string, any) error
	Delete(string) error
	Serialize(any) ([]byte, error)
	UnSerialize([]byte) (any, error)
}

// Recovery restores transactions whose backup files are still present.
func Recovery(adpt TargetAdapter) error {
	return RecoverDirectory(adpt, nil)
}

// RecoverDirectory keeps committed journals out of rollback. Collect them
// for publication only after startup recovery of all undo files succeeds.
func RecoverDirectory(adpt TargetAdapter, pending map[string]bool) error {
	entries, err := os.ReadDir(".occ")
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var errs []error
	for _, entry := range entries {
		if id, ok := strings.CutSuffix(entry.Name(), committedSuffix); ok {
			if pending == nil || !entry.Type().IsRegular() || !validHistoryID(id) {
				return fmt.Errorf("invalid committed journal or missing HistoryStore: %q", entry.Name())
			}
			if _, err := os.Lstat(NewBackupFileHandler(id).path()); !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("ambiguous journal state for %q", id)
			}
			pending[id] = true
		}
	}
	for _, entry := range entries {
		if entry.Name() == ".occ.lock" || strings.HasSuffix(entry.Name(), committedSuffix) {
			continue
		}
		txnId, ok := strings.CutSuffix(entry.Name(), backupSuffix)
		if !ok || txnId == "" || !entry.Type().IsRegular() {
			errs = append(errs, fmt.Errorf("unsupported entry in .occ: %q", entry.Name()))
			continue
		}
		if err := Withdraw(txnId, adpt); err != nil {
			errs = append(errs, fmt.Errorf("recover transaction %s: %w", txnId, err))
		}
	}
	return errors.Join(errs...)
}
