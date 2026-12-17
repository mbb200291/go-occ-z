package occ

import (
	"reflect"
	"testing"

	imp "github.com/mbb200291/go-occ-z/internal"
	"github.com/mbb200291/go-occ-z/internal/core"
)

func TestTransactionContainer(t *testing.T) {
	c := newTransactionContainer(newSkipMap(), func(t core.Transaction) uint64 { return t.GetValidateTime() })
	if _, ok := c.GetMin(); ok {
		t.Fatal("nonempty")
	}
	txns := make([]*imp.OccTransaction, 3)
	for i := range txns {
		txns[i] = &imp.OccTransaction{}
		txns[i].SetValidateTime(uint64(i + 1))
		c.Add(txns[i])
	}
	var keys []uint64
	c.IterTill(2, func(k uint64, _ core.Transaction) bool { keys = append(keys, k); return true })
	if !reflect.DeepEqual(keys, []uint64{1, 2}) {
		t.Fatal(keys)
	}
	visits := 0
	c.IterTill(3, func(uint64, core.Transaction) bool { visits++; return false })
	if visits != 1 {
		t.Fatal(visits)
	}
	c.Remove(txns[0])
	v, ok := c.GetMin()
	if !ok || v != txns[1] {
		t.Fatal(v, ok)
	}
}
