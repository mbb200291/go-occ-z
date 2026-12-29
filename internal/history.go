package internal

import (
	"errors"
	"fmt"
	"slices"

	"github.com/mbb200291/go-occ-z/internal/core"
)

type Result struct {
	TxnID    string
	Outcomes []any
	// HistoryRecorded means a local storage commit produced a journal.
	// Check HistoryErr separately for publication or cleanup errors.
	HistoryRecorded bool
	HistoryErr      error
}

func (m *Manager) publish(r Result) Result {
	if r.HistoryRecorded {
		pending, err := core.Publish(m.history, r.TxnID)
		r.HistoryErr = err
		if pending {
			m.pendingMu.Lock()
			m.pending[r.TxnID] = true
			m.pendingMu.Unlock()
		}
	}
	return r
}

func (m *Manager) PendingHistory() []string {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	ids := make([]string, 0, len(m.pending))
	for id := range m.pending {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (m *Manager) RetryHistory() error {
	var errs []error
	for _, id := range m.PendingHistory() {
		m.pendingMu.Lock()
		available := m.pending[id]
		if available {
			m.pending[id] = false
		}
		m.pendingMu.Unlock()
		if !available {
			continue
		}
		pending, err := core.Publish(m.history, id)
		m.pendingMu.Lock()
		if pending {
			m.pending[id] = true
		} else {
			delete(m.pending, id)
		}
		m.pendingMu.Unlock()
		if err != nil {
			errs = append(errs, fmt.Errorf("publish %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

func (m *Manager) RestoreBefore(id string) (Result, error) {
	cmd, err := core.LoadRestore(m.history, m.Adapter, id)
	if err != nil {
		return Result{}, err
	}
	return m.RunWithResult([]core.Command{cmd})
}
