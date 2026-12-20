package occ

import (
	imp "github.com/mbb200291/go-occ-z/internal"
	"github.com/mbb200291/go-occ-z/internal/core"
)

// Context holds private transaction data. Use it only during Execute.
// Propagate read errors and stage changes through SetData and DeleteData.
type Context = core.Context

// Command may run again after a conflict. Keep side effects in Context.
// Shared command instances must be safe for concurrent execution.
type Command = core.Command

// TargetAdapter provides concurrent storage access and backup serialization.
// Read must return independent data. Write must preserve unrelated targets,
// support rollback, and copy mutable inputs if retained.
// Serialization must preserve values across restarts.
type TargetAdapter = core.TargetAdapter

// ErrConflict marks validation conflicts. Only a bare internal conflict is retried.
var ErrConflict = core.ErrConflict

// ErrCommit reports a failure while preparing or applying a commit.
// A storage panic can also wrap ErrCommit when the manager requires recovery.
var ErrCommit = core.ErrCommit

// ErrCommitUncertain identifies a panic after backup removal could not be synced.
// Stop processing transactions and recover on restart.
var ErrCommitUncertain = core.ErrCommitUncertain

// ErrBackupCleanup means an incomplete backup could not be durably removed.
// No target was changed. Restart with the same storage and working directory.
var ErrBackupCleanup = core.ErrBackupCleanup

// StoragePanicError preserves the original panic value and the storage phase.
type StoragePanicError = core.StoragePanicError

// ErrExecute wraps a command error; the transaction is not committed.
var ErrExecute = core.ErrExecute

// ErrRead wraps a storage read error returned through Context.
var ErrRead = core.ErrRead

// ErrRollback identifies rollback failure in a panic value. Stop using storage
// and recover it on restart; do not continue after recovering this panic.
var ErrRollback = core.ErrRollback

// ErrRecoveryRequired reports that the manager needs startup recovery before
// it can accept more transactions.
var ErrRecoveryRequired = imp.ErrRecoveryRequired

// ErrIniManager wraps configuration, lock, or startup recovery errors.
var ErrIniManager = imp.ErrIniManager

// ErrIniTxn reports an empty command list or a nil command.
var ErrIniTxn = imp.ErrIniTxn

// Manager coordinates transactions. Create it with NewManager and share it across goroutines.
type Manager interface {
	// Run returns successful outcomes in command order. Failed attempts are discarded.
	// Conflicts retry, then fall back to an exclusive attempt.
	Run([]Command) ([]any, error)
	// RunExclusive waits for active Run calls and executes one attempt exclusively.
	RunExclusive([]Command) ([]any, error)
}

// ErrDirectoryInUse means another manager or process owns this .occ directory.
var ErrDirectoryInUse = imp.ErrDirectoryInUse

type occManager struct {
	manager *imp.Manager
}

// NewManager requires a non-nil adapter
// Must not pass typed-nil adapter
// Omitted settings use defaults
// It recovers pending transactions and holds the working directory's .occ lock
// until process exit. Keep the working directory and storage association unchanged.
func NewManager(adpt TargetAdapter, configs ...Config) (*occManager, error) {
	manager, err := imp.NewManager(adpt, newMemoryCoordinator(), configs...)
	if err != nil {
		return nil, err
	}
	return &occManager{manager: manager}, nil
}

func (mgr *occManager) Run(cmds []Command) ([]any, error) {
	return mgr.manager.Run(cmds)
}

func (mgr *occManager) RunExclusive(cmds []Command) ([]any, error) {
	return mgr.manager.RunExclusive(cmds)
}

// RetryOptions controls conflict retries and exponential backoff.
// Defaults: 32 retries, 1ms base, 100ms maximum, jitter disabled.
type RetryOptions = core.RetryOptions

// Config contains optional manager settings
type Config = imp.Config
