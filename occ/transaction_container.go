package occ

import "github.com/mbb200291/go-occ-z/internal/core"

type orderedMap interface {
	Add(uint64, core.Transaction)
	Remove(uint64)
	IterTill(uint64, func(key uint64, value core.Transaction) bool)
	GetMin() (core.Transaction, bool)
}

type transactionContainer struct {
	om          orderedMap
	keySelector func(core.Transaction) uint64
}

func (tc transactionContainer) Add(txn core.Transaction) {
	tc.om.Add(tc.keySelector(txn), txn)
}

func (tc transactionContainer) GetMin() (core.Transaction, bool) {
	txn, exist := tc.om.GetMin()
	if !exist {
		return nil, false
	}
	return txn, true
}

func (tc transactionContainer) Remove(txn core.Transaction) {
	tc.om.Remove(tc.keySelector(txn))
}

func (tc transactionContainer) IterTill(
	timeStamp uint64,
	callback func(key uint64, value core.Transaction) bool) { // assumpt the ordered map can feed each item into cb. cb can early stop iteration by return false
	tc.om.IterTill(timeStamp, callback)
}

func newTransactionContainer(om orderedMap, keySelector func(core.Transaction) uint64) core.TransactionContainer {
	return &transactionContainer{
		om:          om,
		keySelector: keySelector,
	}
}
