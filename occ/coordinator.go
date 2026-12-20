package occ

import (
	"math"
	"sync"
	"sync/atomic"

	"github.com/mbb200291/go-occ-z/internal/core"
)

type memoryCoordinator struct {
	timestamp  atomic.Uint64
	muR, muV   sync.Mutex
	ongoingTxn core.TransactionContainer
	prevTxn    core.TransactionContainer
}

func newMemoryCoordinator() *memoryCoordinator {
	return &memoryCoordinator{
		ongoingTxn: newTransactionContainer(newSkipMap(), core.Transaction.GetReadTime),
		prevTxn:    newTransactionContainer(newSkipMap(), core.Transaction.GetValidateTime),
	}
}

// The manager already enforces exclusive admission with RunMu.
func (c *memoryCoordinator) Begin(txn core.Transaction, _ bool) error {
	c.muR.Lock()
	defer c.muR.Unlock()
	txn.SetReadTime(c.timestamp.Add(1))
	c.ongoingTxn.Add(txn)
	return nil
}

func (c *memoryCoordinator) Validate(txn core.Transaction) error {
	c.muV.Lock()
	txn.SetValidateTime(c.timestamp.Add(1))
	c.prevTxn.Add(txn)
	c.muV.Unlock()

	minReadTime := uint64(math.MaxInt64)
	if oldest, ok := c.ongoingTxn.GetMin(); ok {
		minReadTime = oldest.GetReadTime()
	}
	if !core.Validate(txn, c.prevTxn, minReadTime) {
		c.prevTxn.Remove(txn)
		return core.ErrConflict
	}
	return nil
}

func (c *memoryCoordinator) Finish(txn core.Transaction) error {
	txn.SetWriteTime(c.timestamp.Add(1))
	return nil
}

func (c *memoryCoordinator) Leave(txn core.Transaction, _ bool) error {
	c.ongoingTxn.Remove(txn)
	return nil
}
