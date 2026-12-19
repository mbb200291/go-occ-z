package occ

import (
	"testing"

	imp "github.com/mbb200291/go-occ-z/internal"
	"github.com/mbb200291/go-occ-z/internal/core"
)

func TestCoordinatorOverlappingWrites(t *testing.T) {
	c := newMemoryCoordinator()
	begin := func() core.Transaction {
		t.Helper()
		ctx := imp.NewOccContext(nil)
		cmd := commandFunc(func(Context) (any, error) { return nil, nil })
		txn, err := imp.NewOccTransaction([]Command{cmd}, ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Begin(txn, false); err != nil {
			t.Fatal(err)
		}
		if err := ctx.SetData("x", 1); err != nil {
			t.Fatal(err)
		}
		return txn
	}

	a, b := begin(), begin()
	if err := c.Validate(a); err != nil {
		t.Fatal(err)
	}
	if err := c.Validate(b); err != ErrConflict {
		t.Fatalf("overlapping writer got %v, want ErrConflict", err)
	}
	c.Leave(b, false)
	c.Finish(a)
	c.Leave(a, true)
	if !(a.GetReadTime() < b.GetReadTime() && b.GetReadTime() < a.GetValidateTime() &&
		a.GetValidateTime() < b.GetValidateTime() && b.GetValidateTime() < a.GetWriteTime()) {
		t.Fatal("read, validation and write timestamps must share one clock")
	}
	if _, ok := c.ongoingTxn.GetMin(); ok {
		t.Fatal("finished attempts still registered")
	}

	// A later writer must see neither an unfinished A nor a rejected B.
	next := begin()
	if err := c.Validate(next); err != nil {
		t.Fatal(err)
	}
	if oldest, ok := c.prevTxn.GetMin(); !ok || oldest != next {
		t.Fatal("stale validation history")
	}
	c.Finish(next)
	c.Leave(next, true)
}
