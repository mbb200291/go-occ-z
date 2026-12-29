package occ

import (
	imp "github.com/mbb200291/go-occ-z/internal"
	"github.com/mbb200291/go-occ-z/internal/core"
)

// HistoryStore archives immutable, opaque transaction journals. Write must
// complete durably before returning nil and tolerate identical redelivery.
// The implementation owns routing, retention and lookup by transaction ID.
type HistoryStore = core.HistoryStore

// TransactionInfo contains a transaction ID and its sorted target sets.
type TransactionInfo = core.TransactionInfo

// Result describes the last attempt. An ID alone does not imply success.
type Result = imp.Result

var (
	ErrHistoryCorrupt  = core.ErrHistoryCorrupt
	ErrHistoryChanged  = core.ErrHistoryChanged
	ErrHistoryDisabled = core.ErrHistoryDisabled
)

// HistoryManager extends Manager without changing existing implementations.
// Both redisocc constructors also return managers implementing this interface.
type HistoryManager interface {
	Manager
	RunWithResult([]Command) (Result, error)
	RunExclusiveWithResult([]Command) (Result, error)
	RestoreBefore(txnID string) (Result, error)
	PendingHistory() []string
	RetryHistory() error
}

var _ HistoryManager = (*occManager)(nil)

func (m *occManager) RunWithResult(cmds []Command) (Result, error) {
	return m.manager.RunWithResult(cmds)
}
func (m *occManager) RunExclusiveWithResult(cmds []Command) (Result, error) {
	return m.manager.RunExclusiveWithResult(cmds)
}
func (m *occManager) RestoreBefore(id string) (Result, error) { return m.manager.RestoreBefore(id) }
func (m *occManager) PendingHistory() []string                { return m.manager.PendingHistory() }
func (m *occManager) RetryHistory() error                     { return m.manager.RetryHistory() }
