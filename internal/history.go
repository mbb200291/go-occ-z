package internal

import "github.com/mbb200291/go-occ-z/internal/core"

type Result struct {
	TxnID    string
	Outcomes []any
	// HistoryRecorded means Write acknowledged the before image.
	// Always check the transaction error before recording a successful ID.
	HistoryRecorded bool
}

func (m *Manager) RestoreBefore(id string) (Result, error) {
	cmd, err := core.LoadRestore(m.history, m.Adapter, id)
	if err != nil {
		return Result{}, err
	}
	return m.RunWithResult([]core.Command{cmd})
}
