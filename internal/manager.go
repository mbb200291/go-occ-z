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
	if err := manager.recovery(); err != nil {
		return nil, fmt.Errorf("%w: recovery: %w", ErrIniManager, err)
	}
	processLock = lock
	return &manager, nil
}

func (mgr *Manager) Run(cmds []core.Command) ([]any, error) {
	outcomes, err := func() ([]any, error) {
		mgr.RunMu.RLock()
		defer mgr.RunMu.RUnlock()
		return mgr.run(cmds)
	}()
	// retry execution under exclusive lock to rescue starving transaction
	if err == core.ErrConflict {
		return mgr.RunExclusive(cmds)
	}
	return outcomes, err
}

// RunExclusive waits for active Run calls and excludes other transactions.
func (mgr *Manager) RunExclusive(cmds []core.Command) ([]any, error) {
	mgr.RunMu.Lock()
	defer mgr.RunMu.Unlock()
	return mgr.runOnce(cmds, true)
}

func (mgr *Manager) run(cmds []core.Command) ([]any, error) {
	var outcomes []any
	err := core.RetryProcess(mgr.RetryOptions, func() error {
		var err error
		outcomes, err = mgr.runOnce(cmds, false)
		return err
	})
	return outcomes, err
}

func (mgr *Manager) runOnce(cmds []core.Command, exclusive bool) ([]any, error) {
	if mgr.recoveryRequired.Load() {
		return nil, ErrRecoveryRequired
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
		return nil, fmt.Errorf("%w: %w", ErrIniTxn, err)
	}
	return core.Process(txn, ctx, mgr.Adapter, cmds, mgr.coordinator, exclusive)
}

func (mgr *Manager) recovery() error {
	return core.Recovery(mgr.Adapter)
}
