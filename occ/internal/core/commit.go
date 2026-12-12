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

func syncBackupDir(path string) error {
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
	// Persist both file contents and the directory entries that locate them.
	for _, path := range []string{".occ", "."} {
		if err := syncBackupDir(path); err != nil {
			return fmt.Errorf("sync %q: %w", path, err)
		}
	}
	return nil
}

func (bfh *BackupFileHandler) RemoveBackups() error {
	if err := os.Remove(bfh.path()); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if err := syncBackupDir(".occ"); err != nil {
		return fmt.Errorf("%w: sync backup deletion: %w", ErrCommitUncertain, err)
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

// Commit writes the transaction and returns failures without rolling back.
// The caller controls rollback and handles rollback failures.
func Commit(txn Transaction, adpt TargetAdapter) error {
	defer wrapStoragePanic("commit")
	bfh := NewBackupFileHandler(txn.GetID())

	for target, newExists := range txn.GetWriteSet().All() {
		// backup target
		ori, oldExists, err := adpt.Read(target)
		if err != nil {
			return err
		}
		if !oldExists && newExists { // CREATE
			if err := bfh.SaveBackup(BackupEntry{Target: target, Exist: false}); err != nil {
				return err
			}
		} else if oldExists { // UPDATE or DELETE
			oriB, err := adpt.Serialize(ori)
			if err != nil {
				return err
			}
			if err := bfh.SaveBackup(BackupEntry{Target: target, Exist: true, Content: oriB}); err != nil {
				return err
			}
		} else {
			continue // Attemp to remove a not exist target
		}

		if err = bfh.Sync(); err != nil {
			err = fmt.Errorf("sync transaction backup: %w", err) // TODO
			return err
		}

		// make change
		if newExists {
			if err := adpt.Write(target, txn.GetData(target)); err != nil {
				return err
			}
		} else {
			if err := adpt.Delete(target); err != nil {
				return err // if target not exist in source, skip it
			}
		}
	}

	// Removing the backup is the commit point.
	return bfh.RemoveBackups()
}

// commitWithRollback restores the backup on a recoverable commit failure.
func commitWithRollback(txn Transaction, adpt TargetAdapter) error {
	err := Commit(txn, adpt)
	if err == nil {
		return nil
	}
	err = fmt.Errorf("%w : %w", ErrCommit, err)
	if errors.Is(err, ErrCommitUncertain) {
		panic(err)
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
	entries, err := os.ReadDir(".occ")
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var errs []error
	for _, entry := range entries {
		if entry.Name() == ".occ.lock" {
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
