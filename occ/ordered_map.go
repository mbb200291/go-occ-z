package occ

import (
	"github.com/mbb200291/go-occ-z/internal/core"
	"github.com/zhangyunhao116/skipmap"
)

type skipMap struct {
	m *skipmap.Uint64Map[core.Transaction]
}

func newSkipMap() *skipMap {
	return &skipMap{
		m: skipmap.NewUint64[core.Transaction](),
	}
}

func (s *skipMap) Add(key uint64, value core.Transaction) {
	s.m.Store(key, value)
}

func (s *skipMap) Remove(key uint64) {
	s.m.Delete(key)
}

func (s *skipMap) IterTill(
	end uint64,
	fn func(key uint64, value core.Transaction) bool,
) {
	s.m.Range(func(key uint64, value core.Transaction) bool {
		if key > end {
			return false
		}
		if ok := fn(key, value); !ok {
			return false
		}
		return true
	})
}

func (s *skipMap) GetMin() (core.Transaction, bool) {
	var min core.Transaction
	var ok bool

	s.m.Range(func(_ uint64, value core.Transaction) bool {
		min = value
		ok = true
		return false
	})

	return min, ok
}

var _ orderedMap = (*skipMap)(nil)
