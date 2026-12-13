package occ

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gofrs/flock"

	imp "github.com/mbb200291/go-occ-z/occ/internal"
	"github.com/mbb200291/go-occ-z/occ/internal/core"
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
var ErrRecoveryRequired = errors.New("occ: restart required for recovery")

// ErrIniManager wraps configuration, lock, or startup recovery errors.
var ErrIniManager = errors.New("occ: create occ manager failed")

// ErrIniTxn reports an empty command list or a nil command.
var ErrIniTxn = errors.New("occ: init transaction failed")

// Manager coordinates transactions. Create it with NewManager and share it across goroutines.
type Manager interface {
	// Run returns successful outcomes in command order. Failed attempts are discarded.
	// Conflicts retry, then fall back to an exclusive attempt.
	Run([]Command) ([]any, error)
	// RunExclusive waits for active Run calls and executes one attempt exclusively.
	RunExclusive([]Command) ([]any, error)
}

type occManager struct {
	recoveryRequired atomic.Bool
	runMu            sync.RWMutex
	lock             *flock.Flock
	retryOptions     RetryOptions
	prevTxn          core.TransactionContainer
	ongoingTxn       core.TransactionContainer
	adpt             core.TargetAdapter
}

// NewManager requires a non-nil adapter
// Must not pass typed-nil adapter
// Omitted settings use defaults
// It recovers pending transactions and holds the working directory's .occ lock
// until process exit. Keep the working directory and storage association unchanged.
func NewManager(adpt TargetAdapter, configs ...Config) (mgr *occManager, err error) {
	if adpt == nil {
		err := fmt.Errorf("%w : nil adaptor", ErrIniManager)
		return nil, err

	}
	options, err := resolveConfig(configs)
	if err != nil {
		return nil, err
	}
	lock, err := acquireLock()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrIniManager, err)
	}
	defer func() {
		if mgr == nil {
			err = errors.Join(err, lock.Close())
		}
	}()
	// Persist the .occ entry in the working directory before recovery starts.
	if err := core.SyncDir("."); err != nil {
		return nil, fmt.Errorf("%w: sync working directory: %w", ErrIniManager, err)
	}
	manager := occManager{
		lock:         lock,
		retryOptions: options,
		prevTxn:      imp.NewTransactionContainer(imp.NewSkipMap(), func(txn core.Transaction) uint64 { return txn.GetValidateTime() }),
		ongoingTxn:   imp.NewTransactionContainer(imp.NewSkipMap(), func(txn core.Transaction) uint64 { return txn.GetReadTime() }),
		adpt:         adpt,
	}
	if err := manager.recovery(); err != nil {
		return nil, fmt.Errorf("%w: recovery: %w", ErrIniManager, err)
	}
	processLock = lock
	return &manager, nil
}

func (mgr *occManager) Run(cmds []Command) ([]any, error) {
	outcomes, err := func() ([]any, error) {
		mgr.runMu.RLock()
		defer mgr.runMu.RUnlock()
		return mgr.run(cmds)
	}()
	// retry execution under exclusive lock to rescue starving transaction
	if err == ErrConflict {
		return mgr.RunExclusive(cmds)
	}
	return outcomes, err
}

// RunExclusive waits for active Run calls and excludes other transactions.
func (mgr *occManager) RunExclusive(cmds []Command) ([]any, error) {
	mgr.runMu.Lock()
	defer mgr.runMu.Unlock()
	return mgr.runOnce(cmds)
}

func (mgr *occManager) run(cmds []Command) ([]any, error) {
	var outcomes []any
	err := core.RetryProcess(mgr.retryOptions, func() error {
		var err error
		outcomes, err = mgr.runOnce(cmds)
		return err
	})
	return outcomes, err
}

func (mgr *occManager) runOnce(cmds []Command) ([]any, error) {
	if mgr.recoveryRequired.Load() {
		return nil, ErrRecoveryRequired
	}
	defer func() {
		if value := recover(); value != nil {
			var storagePanic *StoragePanicError
			if err, ok := value.(error); ok &&
				(errors.Is(err, ErrCommitUncertain) || errors.Is(err, ErrBackupCleanup) || errors.Is(err, ErrRollback) || errors.As(err, &storagePanic)) {
				mgr.recoveryRequired.Store(true)
			}
			panic(value)
		}
	}()
	ctx := imp.NewOccContext(mgr.adpt)
	txn, err := imp.NewOccTransaction(cmds, ctx)
	var outcomes []any
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrIniTxn, err)
	}
	if outcomes, err = core.Process(txn, ctx, mgr.adpt, cmds, mgr.prevTxn, mgr.ongoingTxn); err != nil {
		return nil, err
	}
	return outcomes, nil
}

func (mgr *occManager) recovery() error {
	return core.Recovery(mgr.adpt)
}

// RetryOptions controls conflict retries and exponential backoff.
// Defaults: 32 retries, 1ms base, 100ms maximum, jitter disabled.
type RetryOptions = core.RetryOptions

// Config contains optional manager settings
type Config struct {
	// Retry replaces all retry defaults when non-nil. Numeric fields must be valid.
	Retry *RetryOptions
}

func resolveConfig(configs []Config) (RetryOptions, error) {
	options := RetryOptions{
		MaxRetries: 32, BaseDelay: time.Millisecond, MaxDelay: 100 * time.Millisecond}
	if len(configs) > 1 {
		return options, fmt.Errorf("%w: expected at most one Config", ErrIniManager)
	}
	if len(configs) == 1 && configs[0].Retry != nil {
		options = *configs[0].Retry
	}
	if options.MaxRetries < 0 || options.BaseDelay <= 0 || options.MaxDelay < options.BaseDelay {
		return options, fmt.Errorf("%w: retry requires MaxRetries >= 0 and 0 < BaseDelay <= MaxDelay", ErrIniManager)
	}
	return options, nil
}
