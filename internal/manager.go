package internal

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/gofrs/flock"
	"github.com/mbb200291/go-occ-z/internal/core"
)

var ErrRecoveryRequired = errors.New("occ: restart required for recovery")
var ErrIniManager = errors.New("occ: create occ manager failed")
var ErrIniTxn = errors.New("occ: init transaction failed")

type Manager struct {
	recoveryRequired atomic.Bool
	RunMu            sync.RWMutex
	Lock             *flock.Flock
	RetryOptions     core.RetryOptions
	coordinator      core.Coordinator
	Adapter          core.TargetAdapter
	history          core.HistoryStore
	pendingMu        sync.Mutex
	pending          map[string]bool // true when available, false during a retry
}

func NewManager(adpt core.TargetAdapter, coord core.Coordinator, configs ...Config) (mgr *Manager, err error) {
	if adpt == nil {
		return nil, fmt.Errorf("%w: nil adapter", ErrIniManager)
	}
	if coord == nil {
		return nil, fmt.Errorf("%w: nil coordinator", ErrIniManager)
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
	manager := Manager{
		Lock:         lock,
		RetryOptions: options,
		coordinator:  coord,
		Adapter:      adpt,
	}
	if len(configs) > 0 && configs[0].History != nil {
		manager.history = configs[0].History
		manager.pending = make(map[string]bool)
	}
	if err := core.RecoverDirectory(manager.Adapter, manager.pending); err != nil {
		return nil, fmt.Errorf("%w: recovery: %w", ErrIniManager, err)
	}
	// An unavailable archive must not replay a committed transaction.
	// Failed publications remain visible via PendingHistory.
	for id := range manager.pending {
		if pending, _ := core.Publish(manager.history, id); !pending {
			delete(manager.pending, id)
		}
	}
	processLock = lock
	return &manager, nil
}

func (mgr *Manager) Run(cmds []core.Command) ([]any, error) {
	r, err := mgr.RunWithResult(cmds)
	return r.Outcomes, err
}

func (mgr *Manager) RunExclusive(cmds []core.Command) ([]any, error) {
	r, err := mgr.RunExclusiveWithResult(cmds)
	return r.Outcomes, err
}

func (mgr *Manager) RunWithResult(cmds []core.Command) (Result, error) {
	result, err := func() (Result, error) {
		mgr.RunMu.RLock()
		defer mgr.RunMu.RUnlock()
		var r Result
		err := core.RetryProcess(mgr.RetryOptions, func() error {
			var err error
			r, err = mgr.runOnce(cmds, false)
			return err
		})
		return r, err
	}()
	if err == core.ErrConflict {
		return mgr.RunExclusiveWithResult(cmds)
	}
	return mgr.publish(result), err
}

func (mgr *Manager) RunExclusiveWithResult(cmds []core.Command) (Result, error) {
	result, err := func() (Result, error) {
		mgr.RunMu.Lock()
		defer mgr.RunMu.Unlock()
		return mgr.runOnce(cmds, true)
	}()
	return mgr.publish(result), err
}

func (mgr *Manager) runOnce(cmds []core.Command, exclusive bool) (Result, error) {
	if mgr.recoveryRequired.Load() {
		return Result{}, ErrRecoveryRequired
	}
	defer func() {
		if value := recover(); value != nil {
			var storagePanic *core.StoragePanicError
			if err, ok := value.(error); ok &&
				(errors.Is(err, core.ErrCommitUncertain) || errors.Is(err, core.ErrBackupCleanup) || errors.Is(err, core.ErrRollback) || errors.As(err, &storagePanic)) {
				mgr.recoveryRequired.Store(true)
			}
			panic(value)
		}
	}()
	ctx := NewOccContext(mgr.Adapter)
	txn, err := NewOccTransaction(cmds, ctx)
	if err != nil {
		return Result{}, fmt.Errorf("%w: %w", ErrIniTxn, err)
	}
	var attempt core.Transaction = txn
	var journal *core.HistoryTransaction
	if mgr.history != nil {
		journal = &core.HistoryTransaction{Transaction: txn}
		attempt = journal
	}
	outcomes, err := core.Process(attempt, ctx, mgr.Adapter, cmds, mgr.coordinator, exclusive)
	return Result{TxnID: txn.GetID(), Outcomes: outcomes, HistoryRecorded: journal != nil && journal.Committed}, err
}
