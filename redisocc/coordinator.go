package redisocc

import (
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/mbb200291/go-occ-z/internal/core"
	"github.com/mbb200291/go-occ-z/occ"
)

// ErrFinish means Redis completion could not be confirmed after storage processing.
// Reconcile the transaction before resubmission.
var ErrFinish = errors.New("redisocc: finish unconfirmed")

type coordinator struct {
	recoveryRequired atomic.Bool
	store            *container
}

func (c *coordinator) Begin(txn core.Transaction, exclusive bool) error {
	if c.recoveryRequired.Load() {
		return occ.ErrRecoveryRequired
	}
	id := txn.GetID()
	t, err := c.store.Begin(id, exclusive)
	if err != nil {
		return fmt.Errorf("begin %s: %w", id, errors.Join(err, c.store.Discard(id)))
	}
	txn.SetReadTime(t)
	return nil
}

func (c *coordinator) Validate(txn core.Transaction) error {
	t, pass, err := c.store.Register(txn.GetID(), txn.GetReadSet(), txn.GetWriteSet())
	if err != nil {
		return fmt.Errorf("register %s: %w", txn.GetID(), err)
	}
	txn.SetValidateTime(t)
	if !pass {
		return core.ErrConflict
	}
	return nil
}

func (c *coordinator) Finish(txn core.Transaction) error {
	t, err := c.store.Finish(txn.GetID())
	if err != nil {
		c.recoveryRequired.Store(true)
		return fmt.Errorf("%w for transaction %s: %w", ErrFinish, txn.GetID(), err)
	}
	txn.SetWriteTime(t)
	return nil
}

func (c *coordinator) Leave(txn core.Transaction, validated bool) error {
	// Finish releases admission. On storage panic or lost Finish reply,
	// preserve the writer and any exclusive reservation for reconciliation.
	if validated {
		return nil
	}
	if err := c.store.Discard(txn.GetID()); err != nil {
		return fmt.Errorf("discard %s: %w", txn.GetID(), err)
	}
	return nil
}
